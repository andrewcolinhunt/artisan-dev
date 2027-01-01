"""Outer pairing over ordered selections without merging equal artifact content."""

from __future__ import annotations

import logging
from collections import deque
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass

import polars as pl

from artisan.execution.inputs.common_ancestor_matching import match_by_common_ancestor
from artisan.execution.inputs.grouping import (
    names_in_every_role,
    validate_stem_match_uniqueness,
)
from artisan.execution.inputs.lineage_matching import match_by_ancestry
from artisan.execution.inputs.partitioning import partition_local_inputs
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.composites.input_contracts import split_shared_inputs
from artisan.schemas.composites.plan import InvocationPolicy
from artisan.schemas.enums import GroupByStrategy
from artisan.schemas.provenance.occurrence import OccurrenceAddress
from artisan.schemas.provenance.projection import AcceptedOccurrence
from artisan.utils.filename import strip_extensions

logger = logging.getLogger(__name__)

type SelectionKey = AcceptedOccurrence | OccurrenceAddress


@dataclass(frozen=True)
class InputSelection:
    """One supplied position; an unmanaged artifact has no inferred producer."""

    artifact: Artifact
    key: SelectionKey

    @property
    def producer(self) -> AcceptedOccurrence | None:
        return None if isinstance(self.key, OccurrenceAddress) else self.key

    def accepted_producer(
        self,
        *,
        strategy: GroupByStrategy = GroupByStrategy.ANCESTOR_DESCENDANT,
    ) -> AcceptedOccurrence:
        """Require qualified provenance for ancestry pairing."""
        producer = self.producer
        if producer is None:
            msg = (
                f"{strategy.name} grouping requires accepted producer scope "
                "for every input"
            )
            raise ValueError(msg)
        return producer


@dataclass(frozen=True)
class LineageSnapshot:
    """Verified producer aliases and ancestry used only for outer pairing."""

    canonical: Mapping[AcceptedOccurrence, AcceptedOccurrence]
    parents: Mapping[AcceptedOccurrence, tuple[AcceptedOccurrence, ...]]


def partition_occurrence_inputs(
    inputs: Mapping[str, Sequence[InputSelection]],
    policy: InvocationPolicy,
    *,
    lineage: LineageSnapshot | None = None,
) -> Iterator[dict[str, tuple[InputSelection, ...]]]:
    """Pair once at the boundary and reuse local scientific partition semantics.

    Raises:
        ValueError: If the streams cannot be paired as the policy asks. NAME,
            ANCESTOR_DESCENDANT, and COMMON_ANCESTOR must find at least one
            match among nonempty streams.
    """
    paired, shared = split_shared_inputs(inputs, policy.shared_input_roles)
    if shared:
        if not any(paired.values()):
            return
        policy = policy.model_copy(update={"shared_input_roles": ()})
        for partition in partition_occurrence_inputs(paired, policy, lineage=lineage):
            yield {
                role: shared[role] if role in shared else partition[role]
                for role in inputs
            }
        return
    if not inputs or not any(inputs.values()) or policy.independent_input_streams:
        yield from partition_local_inputs(inputs, policy)
        return
    if policy.group_by == GroupByStrategy.NAME:
        if len(inputs) > 1:
            inputs = _by_name(inputs)
        policy = policy.model_copy(update={"group_by": GroupByStrategy.ZIP})
    elif policy.group_by == GroupByStrategy.ANCESTOR_DESCENDANT:
        if len(inputs) > 1:
            if lineage is None:
                msg = (
                    "ANCESTOR_DESCENDANT grouping requires verified accepted "
                    "occurrence ancestry"
                )
                raise ValueError(msg)
            inputs = _by_ancestor_descendant(inputs, lineage)
        policy = policy.model_copy(update={"group_by": GroupByStrategy.ZIP})
    elif policy.group_by == GroupByStrategy.COMMON_ANCESTOR:
        if len(inputs) > 1:
            if lineage is None:
                msg = (
                    "COMMON_ANCESTOR grouping requires verified accepted "
                    "occurrence ancestry"
                )
                raise ValueError(msg)
            inputs = _by_common_ancestor(inputs, lineage)
        policy = policy.model_copy(update={"group_by": GroupByStrategy.ZIP})
    yield from partition_local_inputs(inputs, policy)


def _by_name(
    inputs: Mapping[str, Sequence[InputSelection]],
) -> dict[str, tuple[InputSelection, ...]]:
    names = {}
    for role, selections in inputs.items():
        named = []
        for item in selections:
            name = getattr(item.artifact, "original_name", None)
            if name is not None:
                if not isinstance(name, str):
                    msg = "NAME grouping requires string original names"
                    raise ValueError(msg)
                named.append((strip_extensions(name, strip_all=True), item))
        validate_stem_match_uniqueness(role, [name for name, _ in named])
        names[role] = dict(named)
    common = names_in_every_role(names) if all(inputs.values()) else []
    return {
        role: tuple(items[name] for name in common) for role, items in names.items()
    }


def _strict_ancestors(
    nodes: set[AcceptedOccurrence],
    parents: Mapping[AcceptedOccurrence, tuple[AcceptedOccurrence, ...]],
) -> set[AcceptedOccurrence]:
    """Return all ancestors reachable at depth >= 1 from ``nodes``."""
    ancestors: set[AcceptedOccurrence] = set()
    pending = deque(parent for node in nodes for parent in parents.get(node, ()))
    while pending:
        parent = pending.popleft()
        if parent in ancestors:
            continue
        ancestors.add(parent)
        pending.extend(parents.get(parent, ()))
    return ancestors


def _format_occurrence(node: AcceptedOccurrence) -> str:
    """Format an accepted occurrence concisely for error messages and warnings."""
    return f"unit {node.unit_id[:8]} ({node.address.role}[{node.address.index}])"


def _resolve_lineage_roles(
    inputs: Mapping[str, Sequence[InputSelection]],
    snapshot: LineageSnapshot,
) -> tuple[str, str]:
    role_a, role_b = tuple(inputs)
    nodes_a = {snapshot.canonical[item.accepted_producer()] for item in inputs[role_a]}
    nodes_b = {snapshot.canonical[item.accepted_producer()] for item in inputs[role_b]}
    b_descends_from_a = bool(_strict_ancestors(nodes_b, snapshot.parents) & nodes_a)
    a_descends_from_b = bool(_strict_ancestors(nodes_a, snapshot.parents) & nodes_b)
    if b_descends_from_a and not a_descends_from_b:
        return role_a, role_b
    if a_descends_from_b and not b_descends_from_a:
        return role_b, role_a
    if a_descends_from_b and b_descends_from_a:
        msg = (
            f"ANCESTOR_DESCENDANT grouping: roles {role_a!r} and {role_b!r} have "
            "bidirectional ancestry and cannot be ordered. For same-round "
            "iterative refinement loops, use GroupByStrategy.ZIP."
        )
        raise RuntimeError(msg)
    return role_a, role_b


def _by_ancestor_descendant(
    inputs: Mapping[str, Sequence[InputSelection]], snapshot: LineageSnapshot
) -> dict[str, tuple[InputSelection, ...]]:
    if len(inputs) != 2:
        roles = ", ".join(repr(role) for role in inputs)
        msg = (
            f"ANCESTOR_DESCENDANT grouping requires exactly two input roles "
            f"(got {len(inputs)}: {roles}). For 3+ parallel branches sharing a "
            "common ancestor, use GroupByStrategy.COMMON_ANCESTOR."
        )
        raise ValueError(msg)
    if any(item.producer is None for items in inputs.values() for item in items):
        msg = (
            "ANCESTOR_DESCENDANT grouping requires accepted producer scope "
            "for every input"
        )
        raise ValueError(msg)
    if any(not items for items in inputs.values()):
        return dict.fromkeys(inputs, ())
    target, candidate = _resolve_lineage_roles(inputs, snapshot)
    targets = [snapshot.canonical[item.accepted_producer()] for item in inputs[target]]
    candidates = [
        snapshot.canonical[item.accepted_producer()] for item in inputs[candidate]
    ]
    encode = {item: item.model_dump_json() for item in snapshot.parents}
    edges = pl.DataFrame(
        [
            (encode[parent], encode[child])
            for child, parents in snapshot.parents.items()
            for parent in parents
        ],
        schema={"source_artifact_id": pl.String, "target_artifact_id": pl.String},
        orient="row",
    )
    matches = match_by_ancestry(
        {encode[item] for item in targets},
        {candidate: [encode[item] for item in candidates]},
        edges,
    )
    paired: dict[str, list[InputSelection]] = {role: [] for role in inputs}
    for selected, producer in zip(inputs[target], targets, strict=True):
        found = set(matches.get(encode[producer], {}).get(candidate, ()))
        for other, ancestor in zip(inputs[candidate], candidates, strict=True):
            if encode[ancestor] in found:
                paired[target].append(selected)
                paired[candidate].append(other)
    if not paired[target]:
        first, second = (f"{len(items)} {role!r}" for role, items in inputs.items())
        shared_ancestors = _strict_ancestors(
            set(targets), snapshot.parents
        ) & _strict_ancestors(set(candidates), snapshot.parents)
        if shared_ancestors:
            msg = (
                f"ANCESTOR_DESCENDANT found no pairs between the {first} and {second} "
                "inputs, because neither role descends from the other. These streams "
                "share common ancestors as parallel branches — use "
                "group_by=GroupByStrategy.COMMON_ANCESTOR to pair them, or use ZIP "
                "or NAME if positions or names match."
            )
        else:
            msg = (
                f"ANCESTOR_DESCENDANT found no pairs between the {first} and {second} "
                "inputs, because no input of either role descends from an input of "
                "the other and they share no common ancestor. Run one operation on "
                "the other's output, or use ZIP, NAME, or CROSS_PRODUCT."
            )
        raise ValueError(msg)
    return {role: tuple(items) for role, items in paired.items()}


def _by_common_ancestor(
    inputs: Mapping[str, Sequence[InputSelection]], snapshot: LineageSnapshot
) -> dict[str, tuple[InputSelection, ...]]:
    if any(item.producer is None for items in inputs.values() for item in items):
        msg = (
            "COMMON_ANCESTOR grouping requires accepted producer scope for every input"
        )
        raise ValueError(msg)
    if any(not items for items in inputs.values()):
        return dict.fromkeys(inputs, ())
    canonical_streams = {
        role: tuple(
            snapshot.canonical[
                item.accepted_producer(strategy=GroupByStrategy.COMMON_ANCESTOR)
            ]
            for item in items
        )
        for role, items in inputs.items()
    }
    result = match_by_common_ancestor(
        canonical_streams,
        snapshot.parents,
        format_node=_format_occurrence,
    )
    if not result.tuples:
        roles_with_counts = ", ".join(
            f"{role!r} ({len(items)})" for role, items in inputs.items()
        )
        msg = (
            f"COMMON_ANCESTOR found no matching groups across roles "
            f"{roles_with_counts}. Ensure the streams descend from common "
            "ancestors, or use ZIP, NAME, or CROSS_PRODUCT."
        )
        raise ValueError(msg)
    for role, unmatched_positions in result.unmatched_by_role.items():
        if unmatched_positions:
            sample = [
                _format_occurrence(canonical_streams[role][pos])
                for pos in unmatched_positions[:5]
            ]
            logger.warning(
                "COMMON_ANCESTOR matching: %d item(s) in role '%s' had no "
                "matching partner in all roles; dropped (sample: %s)",
                len(unmatched_positions),
                role,
                sample,
            )
    return {
        role: tuple(inputs[role][tup[role_idx]] for tup in result.tuples)
        for role_idx, role in enumerate(inputs)
    }
