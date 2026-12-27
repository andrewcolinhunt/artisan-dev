"""Follow the outputs that a curator can use back through what made them."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from typing import TYPE_CHECKING

import polars as pl

from artisan.errors import StoreIntegrityError
from artisan.schemas.enums import TablePath
from artisan.schemas.provenance.projection import AcceptedOccurrence, AcceptedProducer
from artisan.storage.core.curator_membership import (
    ACCEPTED_STATUSES,
    current_states,
    metadata_read,
)
from artisan.storage.io.accepted_unit import unit_owner
from artisan.storage.io.curator_admission import read_curator_admission
from artisan.storage.io.curator_plan import CuratorCommitPlan

if TYPE_CHECKING:
    from artisan.storage.core.curator_view import CuratorView

type _Output = tuple[str, str]
"""Unit or curator step-run ID, and the occurrence key within it.

An artifact ID that was used without its producer has an empty owner.
"""


@dataclass(frozen=True)
class AcceptedLineage:
    """The outputs that a curator's run accepted or passed to it, and their ancestry.

    An output is an artifact as one execution made it. Executions that write equal
    content share an artifact but keep separate outputs, so following ``parents``
    never mixes what they recorded. An output that a step passed along keeps the
    ID of the original.

    Where an artifact was used by its ID alone, nothing says which output is
    meant. Its ``output_id`` is then the artifact ID, and it has the parents of
    every output that it may stand for.

    Attributes:
        outputs: ``[step_number, input_role, artifact_type, artifact_id,
            output_id]``. Accepted outputs of the run's steps have a null
            ``input_role``. The curator's own inputs have a null ``step_number``.
        parents: ``[output_id, recorded_by, parent_id, parent_artifact_id]`` for
            these outputs and all their ancestors. ``recorded_by`` equals
            ``output_id``, except where it names one of several possible outputs.
            Such a row has a null parent if that output has none.
    """

    outputs: pl.DataFrame
    parents: pl.DataFrame


OUTPUTS_SCHEMA: dict[str, type[pl.DataType]] = {
    "step_number": pl.Int32,
    "input_role": pl.String,
    "artifact_type": pl.String,
    "artifact_id": pl.String,
    "output_id": pl.String,
}
PARENTS_SCHEMA: dict[str, type[pl.DataType]] = {
    "output_id": pl.String,
    "recorded_by": pl.String,
    "parent_id": pl.String,
    "parent_artifact_id": pl.String,
}


def accepted_lineage(view: CuratorView, *, before_step: int) -> AcceptedLineage:
    """Read the ancestry of the run's steps before one step, and of its inputs."""
    from artisan.orchestration.engine.retained_artifact_query import (
        _accepted_source,
        _source_exports,
    )

    recorded = _RecordedOutputs(view)
    rows: list[tuple[int | None, str | None, str, str, str]] = []
    roots: list[_Output] = []

    def add(
        step_number: int | None, role: str | None, kind: str, output: _Output
    ) -> None:
        for original in recorded.originals(output):
            artifact_id = recorded.artifact_id(original)
            rows.append((step_number, role, kind, artifact_id, "".join(original)))
            roots.append(original)

    for state in current_states(view, view._pipeline_run_id):
        if state.status not in ACCEPTED_STATUSES or state.step_number >= before_step:
            continue
        source = _accepted_source(metadata_read(view), state)
        recorded.declare_lineage(
            [source.step_run_id]
            if isinstance(source, CuratorCommitPlan)
            else recorded.units[state.step_run_id]
        )
        for reference, _, item in _source_exports(metadata_read(view), state, source):
            (output,) = _supplied(item.artifact_id, (reference,))
            add(state.step_number, None, item.artifact_type, output)
    if view._owner is not None:
        for entry in view._owner.inputs:
            for output in _supplied(entry.artifact_id, entry.producers):
                add(None, entry.role, entry.artifact_type, output)
    return AcceptedLineage(
        outputs=pl.DataFrame(rows, schema=OUTPUTS_SCHEMA, orient="row").unique(),
        parents=recorded.ancestry(roots),
    )


def _supplied(
    artifact_id: str, producers: tuple[AcceptedProducer, ...]
) -> list[_Output]:
    return [
        (
            unit_owner(item.accepted_by)
            if isinstance(item, AcceptedOccurrence)
            else item.step_run_id,
            item.address.key,
        )
        for item in producers
    ] or [("", artifact_id)]


class _RecordedOutputs:
    """Read recorded parents and tell outputs from the slots that pass them along.

    Deliveries come from two table scans. Units and curators are added one at a
    time, when the ancestry reaches them. A unit that reused a delivery has the
    parents within it, but its own suppliers.
    """

    def __init__(self, view: CuratorView) -> None:
        self._view = view
        self._artifacts: dict[_Output, str] = {}
        self._sources: dict[_Output, list[_Output]] = {}
        self._parents: dict[_Output, list[_Output]] = {}
        self._made: dict[str, list[_Output]] | None = None
        read = metadata_read(view)
        self._units = {
            unit_owner(unit.assignment): unit
            for unit in (*read.computing_units.values(), *read.reused_units.values())
        }
        self.units: dict[str, list[str]] = defaultdict(list)
        for owner, unit in self._units.items():
            self.units[unit.assignment.step_run_id].append(owner)
        self._declared: dict[str, list[_Output]] = {}
        self._members: dict[str, list[tuple[str, str, _Output | None]]] = {}
        occurrences = view.scan("provenance/retained_occurrences").select(
            "delivery_id",
            "occurrence_key",
            "artifact_id",
            pl.col("input_position").is_not_null(),
            pl.when(pl.col("producer_kind") == "retained")
            .then(pl.format("{}:{}", "producer_step_run_id", "producer_unit_index"))
            .otherwise(pl.col("producer_owner_id"))
            .fill_null(""),
            pl.col("producer_occurrence_key").fill_null(pl.col("artifact_id")),
        )
        rows = occurrences.collect().iter_rows()
        for delivery, key, artifact_id, is_input, producer, producer_key in rows:
            supplier = (producer, producer_key) if is_input else None
            self._members.setdefault(delivery, []).append((key, artifact_id, supplier))
        self._edges: dict[str, list[tuple[str, str]]] = {}
        relations = (
            view.scan("provenance/retained_relations")
            .filter(pl.col("kind") == "parents")
            .select("delivery_id", "target_key", "source_key")
        )
        for delivery, child, parent in relations.collect().iter_rows():
            self._edges.setdefault(delivery, []).append((child, parent))

    def artifact_id(self, output: _Output) -> str:
        owner, key = output
        return self._artifacts[output] if owner else key

    def originals(self, output: _Output) -> list[_Output]:
        """Follow steps that passed an output along back to where it was made.

        Stops at a curator that declared parents for the output it passed along,
        because those belong to its copy.
        """
        found: dict[_Output, None] = {}
        pending = [output]
        while pending:
            current = pending.pop()
            owner, _ = current
            self._read(owner)
            if current in self._sources and current not in self._parents:
                pending.extend(self._sources[current])
            else:
                found[current] = None
        return list(found)

    def declare_lineage(self, owners: Iterable[str]) -> None:
        """Give the parents that a step declared for a copy to every earlier copy too."""
        for owner in owners:
            self._read(owner)
            for output in self._declared.get(owner, ()):
                parents = tuple(self._parents[output])
                pending = list(self._sources[output])
                done = set()
                while pending:
                    for copy in self.originals(pending.pop()):
                        if copy not in done:
                            done.add(copy)
                            self._parents.setdefault(copy, []).extend(parents)
                            pending.extend(self._sources.get(copy, ()))

    def ancestry(self, roots: list[_Output]) -> pl.DataFrame:
        """List the parents of these outputs and of all their ancestors."""
        rows = []
        pending = list(roots)
        done = set()
        while pending:
            output = pending.pop()
            if output in done:
                continue
            done.add(output)
            for recorded_by, parent in self._recorded_parents(output):
                pending.append(recorded_by)
                parent_id = parent_artifact_id = None
                if parent is not None:
                    pending.append(parent)
                    parent_id = "".join(parent)
                    parent_artifact_id = self.artifact_id(parent)
                rows.append(
                    (
                        "".join(output),
                        "".join(recorded_by),
                        parent_id,
                        parent_artifact_id,
                    )
                )
        return pl.DataFrame(rows, schema=PARENTS_SCHEMA, orient="row")

    def _recorded_parents(
        self, output: _Output
    ) -> Iterator[tuple[_Output, _Output | None]]:
        """List parents with the output that recorded them, for each possible one."""
        copies, parents = self._expand(output)
        for parent in parents:
            yield output, parent
        artifact_id = self.artifact_id(output)
        if ("", artifact_id) in copies:
            for maker in self._makers(artifact_id):
                _, parents = self._expand(maker)
                if not parents:
                    yield maker, None
                for parent in parents:
                    yield maker, parent

    def _expand(self, output: _Output) -> tuple[set[_Output], list[_Output]]:
        """Return an output's parents, and the equal ones it was copied from."""
        artifact_id = self.artifact_id(output)
        copies, pending = {output}, [output]
        parents: dict[_Output, None] = {}
        while pending:
            current = pending.pop()
            for source in (
                *self._parents.get(current, ()),
                *self._sources.get(current, ()),
            ):
                for original in self.originals(source):
                    if self.artifact_id(original) != artifact_id:
                        parents[original] = None
                    elif original not in copies:
                        copies.add(original)
                        pending.append(original)
        return copies, list(parents)

    def _makers(self, artifact_id: str) -> list[_Output]:
        """List every output that an artifact ID may stand for, except replays."""
        if self._made is None:
            read = metadata_read(self._view)
            diagnostic = set(self._view.diagnostic_curator_owners())
            excluded = set()
            for plan in read.control_plans():
                if isinstance(plan, CuratorCommitPlan):
                    if plan.logical_commit_id in diagnostic:
                        excluded.add(plan.step_run_id)
                    else:
                        self._read(plan.step_run_id)
            for owner, unit in self._units.items():
                if unit.receipt.delivery.attempt.replay_of_execution_run_id is None:
                    self._read(owner)
                else:
                    excluded.add(owner)
            self._made = {}
            for output, made in self._artifacts.items():
                if output not in self._sources and output[0] not in excluded:
                    self._made.setdefault(made, []).append(output)
        return self._made.get(artifact_id, [])

    def _read(self, owner: str) -> None:
        """Add the outputs of a unit or curator, unless that was done before."""
        if not owner or owner in self._declared:
            return
        children = (
            self._read_unit(owner)
            if owner in self._units
            else self._read_curator(owner)
        )
        self._declared[owner] = [
            output for output in dict.fromkeys(children) if output in self._sources
        ]

    def _read_unit(self, owner: str) -> list[_Output]:
        """Add the occurrences of a unit's result with what supplied its inputs.

        Returns:
            The ones that have parents.
        """
        unit = self._units[owner]
        delivery = unit.receipt.delivery.delivery_id
        for key, artifact_id, supplier in self._members.get(delivery, ()):
            self._artifacts[owner, key] = artifact_id
            if supplier is not None:
                self._sources[owner, key] = [supplier]
        if unit.admission != unit.computed_from:
            producers = metadata_read(self._view).input_producers(unit)
            for address, producer in producers.items():
                self._sources[owner, address.key] = _supplied(
                    self._artifacts[owner, address.key],
                    () if producer is None else (producer,),
                )
        edges = self._edges.get(delivery, ())
        for child, parent in edges:
            self._parents.setdefault((owner, child), []).append((owner, parent))
        return [(owner, child) for child, _ in edges]

    def _read_curator(self, step_run_id: str) -> list[_Output]:
        """Add a curator's outputs, telling the ones it made from its inputs.

        Returns:
            The ones that have parents.
        """
        plan = metadata_read(self._view).completed_control_plan(
            f"step_result:{step_run_id}"
        )
        if not isinstance(plan, CuratorCommitPlan):
            msg = "Accepted curator content has no original execution"
            raise StoreIntegrityError(msg)
        committer = self._view.committer
        admission = read_curator_admission(
            plan.admission, delta_root=committer.delta_root, fs=committer.fs
        )
        supplied: dict[str, list[_Output]] = {}
        for role in admission.inputs:
            for member in role.members:
                supplied.setdefault(member.artifact_id, []).extend(
                    _supplied(member.artifact_id, member.producers)
                )
        index = plan.table(TablePath.ARTIFACT_INDEX.value)
        created = {key[0] for key in index.row_keys} if index is not None else set()
        for item in plan.projection.occurrences:
            artifact_id = item.occurrence.artifact_id
            output = step_run_id, item.occurrence.address.key
            self._artifacts[output] = artifact_id
            if artifact_id in supplied or artifact_id not in created:
                self._sources[output] = supplied.get(artifact_id, [("", artifact_id)])
        for edge in plan.projection.lineage:
            self._parents.setdefault((step_run_id, edge.target.key), []).append(
                (step_run_id, edge.source.key)
            )
        return [(step_run_id, edge.target.key) for edge in plan.projection.lineage]
