"""Curator operation that declares directed lineage edges between two streams.

DeclareLineage emits parent → child provenance edges without producing
new artifacts. Pairings are computed per a chosen strategy (ZIP, NAME,
CROSS_PRODUCT), and the children stream is passed through unchanged.
"""

from __future__ import annotations

from collections.abc import Mapping
from enum import StrEnum, auto
from typing import TYPE_CHECKING, ClassVar

import polars as pl
from pydantic import BaseModel, Field

from artisan.execution.inputs.grouping import (
    _match_by_name,
    _match_cross_product,
    _match_zip,
)
from artisan.execution.lineage.enrich import build_artifact_edges_from_store
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.schemas.artifact.types import ArtifactTypes
from artisan.schemas.enums import GroupByStrategy
from artisan.schemas.execution.curator_result import PassthroughResult
from artisan.schemas.provenance.source_target_pair import SourceTargetPair
from artisan.schemas.specs.input_spec import InputSpec
from artisan.schemas.specs.output_spec import OutputSpec

if TYPE_CHECKING:
    from artisan.storage.core.artifact_store import ArtifactStore


_SENTINEL_RUN_ID = "0" * 32

_SOURCE_ROLE = "parents"
_TARGET_ROLE = "children"


class DeclareLineage(OperationDefinition):
    """Declare directed lineage edges between two finalized artifact streams.

    Takes two input roles (``parents`` and ``children``) and a pairing
    strategy, computes ``(parent_id, child_id)`` pairs, and emits one
    provenance edge per pair. Both sides are already finalized; the
    children flow through unchanged (passthrough semantics) and the
    op's only effect is that later steps see the declared parents.

    Pairings via ``Params.pairing``:

    - ``GroupByStrategy.ZIP``: 1:1 positional; lengths must match. The step
      fails if recorded ancestry shows that a child belongs with another parent.
    - ``GroupByStrategy.NAME``: 1:1 by ``original_name`` stem. Fails when no
      stems match.
    - ``GroupByStrategy.CROSS_PRODUCT``: every parent x every child.

    If either stream is empty, no edges are declared.

    ``GroupByStrategy.ANCESTOR_DESCENDANT`` and
    ``GroupByStrategy.COMMON_ANCESTOR`` are not supported as pairing
    strategies — DeclareLineage *creates* lineage edges rather than pairing
    against existing ancestry.

    Each execution records all of its edges, even those that an earlier one
    already declared, because later steps read a child's parents from the
    execution that passed it on.

    Example:
        >>> pipeline.run(
        ...     definition=DeclareLineage,
        ...     inputs={"parents": designs, "children": anchored_msas},
        ...     params={"pairing": GroupByStrategy.ZIP},
        ...     name="link_anchored_msas_to_designs",
        ... )
    """

    name = "declare_lineage"
    description = (
        "Declare directed parent → child lineage edges between two "
        "artifact streams without producing new artifacts"
    )

    class InputRole(StrEnum):
        parents = auto()
        children = auto()

    inputs: ClassVar[dict[str, InputSpec]] = {
        InputRole.parents: InputSpec(
            artifact_type=ArtifactTypes.ANY,
            required=True,
            description="Source artifacts for the declared edges",
        ),
        InputRole.children: InputSpec(
            artifact_type=ArtifactTypes.ANY,
            required=True,
            description="Target artifacts for the declared edges (passthrough)",
        ),
    }

    class OutputRole(StrEnum):
        children = auto()

    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.children: OutputSpec(
            artifact_type=ArtifactTypes.ANY,
            required=False,
            description="Children stream passthrough (artifact IDs unchanged)",
        ),
    }

    hydrate_inputs: ClassVar[bool] = False
    independent_input_streams: ClassVar[bool] = True

    class Params(BaseModel):
        """DeclareLineage parameters."""

        pairing: GroupByStrategy = Field(
            description=(
                "Strategy for matching parents to children. Required; "
                "no default. ``ANCESTOR_DESCENDANT`` and ``COMMON_ANCESTOR`` "
                "are rejected at execute time."
            ),
        )

    params: Params

    def execute_curator(
        self,
        inputs: Mapping[str, pl.DataFrame],
        step_number: int,
        artifact_store: ArtifactStore,
    ) -> PassthroughResult:
        """Validate inputs, compute pairings, and emit edges.

        Args:
            inputs: Role names to DataFrames with an ``artifact_id``
                column. Must contain both ``parents`` and ``children``.
            step_number: This step's number (unused; kept for the
                curator-op signature).
            artifact_store: Store for type and name lookups.

        Returns:
            ``PassthroughResult`` routing ``children`` IDs unchanged, with
            one edge per pair in ``lineage_edges``, or ``None`` when an
            empty input leaves no pairs.

        Raises:
            ValueError: When a required input role is missing, the
                pairing strategy is unsupported or matches nothing, a
                parent or child ID is absent from ``artifact_index``,
                or a pairing would emit a self-loop.
        """
        parent_ids = _extract_ids(inputs, role=self.InputRole.parents)
        child_ids = _extract_ids(inputs, role=self.InputRole.children)

        self._validate_pairing_supported()
        _validate_sources_exist(parent_ids, child_ids, artifact_store)

        pairs = self._build_pairs(parent_ids, child_ids, artifact_store)
        _validate_no_self_loops(pairs)

        source_target_pairs = [
            SourceTargetPair(
                source=parent_id,
                target=child_id,
                source_role=_SOURCE_ROLE,
                target_role=_TARGET_ROLE,
            )
            for parent_id, child_id in pairs
        ]
        edges = build_artifact_edges_from_store(
            source_target_pairs=source_target_pairs,
            execution_run_id=_SENTINEL_RUN_ID,
            artifact_store=artifact_store,
        )

        return PassthroughResult(
            success=True,
            passthrough={self.OutputRole.children: child_ids},
            lineage_edges=edges if edges else None,
        )

    def _validate_pairing_supported(self) -> None:
        """Allow only ZIP, NAME, and CROSS_PRODUCT for declaring new edges."""
        allowed = (
            GroupByStrategy.ZIP,
            GroupByStrategy.NAME,
            GroupByStrategy.CROSS_PRODUCT,
        )
        if self.params.pairing in allowed:
            return
        if self.params.pairing == GroupByStrategy.ANCESTOR_DESCENDANT:
            msg = (
                "DeclareLineage does not support "
                "pairing=GroupByStrategy.ANCESTOR_DESCENDANT. The op's purpose "
                "is to create lineage edges; pairing against existing "
                "ancestor-descendant edges to declare new ones is circular. "
                "Use ZIP, NAME, or CROSS_PRODUCT."
            )
            raise ValueError(msg)
        if self.params.pairing == GroupByStrategy.COMMON_ANCESTOR:
            msg = (
                "DeclareLineage does not support "
                "pairing=GroupByStrategy.COMMON_ANCESTOR. Downstream steps can "
                "pair parallel branches directly with "
                "group_by=GroupByStrategy.COMMON_ANCESTOR without declaring "
                "synthetic edges. Use ZIP, NAME, or CROSS_PRODUCT when "
                "declaring new lineage edges."
            )
            raise ValueError(msg)
        msg = (
            f"DeclareLineage does not support pairing={self.params.pairing!r}. "
            "Use ZIP, NAME, or CROSS_PRODUCT."
        )
        raise ValueError(msg)

    def _build_pairs(
        self,
        parent_ids: list[str],
        child_ids: list[str],
        artifact_store: ArtifactStore,
    ) -> list[tuple[str, str]]:
        """Invoke the chosen pairing helper and return (parent, child) tuples."""
        matcher_inputs = {
            _SOURCE_ROLE: parent_ids,
            _TARGET_ROLE: child_ids,
        }
        match self.params.pairing:
            case GroupByStrategy.ZIP:
                matched = _match_zip(matcher_inputs)
            case GroupByStrategy.CROSS_PRODUCT:
                matched = _match_cross_product(matcher_inputs)
            case GroupByStrategy.NAME:
                matched = _match_by_name(matcher_inputs, artifact_store)
            case _:
                msg = f"Unreachable: unsupported pairing {self.params.pairing!r}"
                raise AssertionError(msg)
        return [(m[_SOURCE_ROLE], m[_TARGET_ROLE]) for m in matched]


def _extract_ids(inputs: Mapping[str, pl.DataFrame], *, role: str) -> list[str]:
    """Return the artifact_id column for the named input role."""
    if role not in inputs:
        msg = f"DeclareLineage requires '{role}' input role; got: {list(inputs)}"
        raise ValueError(msg)
    return inputs[role]["artifact_id"].to_list()


def _validate_sources_exist(
    parent_ids: list[str],
    child_ids: list[str],
    artifact_store: ArtifactStore,
) -> None:
    """Raise if any parent or child ID is missing from artifact_index."""
    all_ids = list({*parent_ids, *child_ids})
    if not all_ids:
        return
    type_map = artifact_store.provenance.load_type_map(all_ids)
    missing = sorted(aid for aid in all_ids if aid not in type_map)
    if missing:
        msg = (
            f"DeclareLineage: {len(missing)} input ID(s) not found in "
            f"artifact_index (sample: {missing[:3]}). This usually means "
            f"a typo or a reference to a different pipeline's store."
        )
        raise ValueError(msg)


def _validate_no_self_loops(pairs: list[tuple[str, str]]) -> None:
    """Raise if any (parent, child) pair would emit a self-edge."""
    loops = [(p, c) for p, c in pairs if p == c]
    if loops:
        msg = (
            f"DeclareLineage: pairing would emit {len(loops)} self-loop "
            f"edge(s) (source_artifact_id == target_artifact_id). Under the "
            f"directional matcher's depth-0 self-match rule, a self-loop "
            f"would make the candidate match itself — almost always a "
            f"pipeline-construction bug. First offender: {loops[0]!r}"
        )
        raise ValueError(msg)
