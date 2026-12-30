"""Follow accepted outputs back through flat provenance/occurrences and edges."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from typing import TYPE_CHECKING

import polars as pl

from artisan.schemas.enums import TablePath
from artisan.schemas.provenance.projection import AcceptedOccurrence
from artisan.storage.core.accepted_membership import (
    ACCEPTED_STATUSES,
    current_states,
)
from artisan.storage.core.provenance_rows import to_local_occurrence_key

if TYPE_CHECKING:
    from artisan.storage.core.fixed_store_view import FixedStoreView

type _Output = tuple[str, str]
"""The unit_id, and the unit-local occurrence_key within it.

An artifact ID used without a producer has an empty owner ("").
"""


@dataclass(frozen=True)
class AcceptedLineage:
    """Outputs accepted in a curator's run (or supplied to it) and their ancestry."""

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


def accepted_lineage(view: FixedStoreView, *, before_step: int) -> AcceptedLineage:
    """Read the exact ancestry of the run's accepted steps before one step and its inputs."""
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
        unit_ids = recorded.units_by_step.get(state.step_run_id, ())
        recorded.declare_lineage(unit_ids)
        for uid in unit_ids:
            for key, _artifact_id, artifact_type in recorded.exports_by_unit.get(
                uid, ()
            ):
                add(state.step_number, None, artifact_type, (uid, key))

    if view._owner is not None:
        for entry in view._owner.inputs:
            for output in _supplied(entry.artifact_id, entry.producers):
                add(None, entry.role, entry.artifact_type, output)

    return AcceptedLineage(
        outputs=pl.DataFrame(rows, schema=OUTPUTS_SCHEMA, orient="row").unique(),
        parents=recorded.ancestry(roots),
    )


def _supplied(
    artifact_id: str, producers: tuple[AcceptedOccurrence, ...]
) -> list[_Output]:
    return [
        (
            item.unit_id,
            to_local_occurrence_key(item.address, item.accepted_by.assignment_id),
        )
        for item in producers
    ] or [("", artifact_id)]


class _RecordedOutputs:
    """Read flat provenance/occurrences and provenance/edges directly."""

    def __init__(self, view: FixedStoreView) -> None:
        self._artifacts: dict[_Output, str] = {}
        self._sources: dict[_Output, list[_Output]] = {}
        self._parents: dict[_Output, list[_Output]] = {}
        self._declared: dict[str, list[_Output]] = {}
        self._made: dict[str, list[_Output]] | None = None

        settled_df = (
            view.scan_raw(TablePath.UNITS)
            .filter(pl.col("status").is_in(["completed", "reused"]))
            .select("unit_id", "step_run_id", "replay_of_unit_id")
            .collect()
        )
        self.units_by_step: dict[str, list[str]] = defaultdict(list)
        self._replay_units: set[str] = set()
        settled_ids: set[str] = set()
        for uid, step_run_id, replay_of in settled_df.iter_rows():
            settled_ids.add(uid)
            self.units_by_step[step_run_id].append(uid)
            if replay_of is not None:
                self._replay_units.add(uid)

        self.exports_by_unit: dict[str, list[tuple[str, str, str]]] = defaultdict(list)
        self._members: dict[str, list[tuple[str, str, _Output | None]]] = defaultdict(
            list
        )
        if settled_ids:
            settled_lazy = pl.LazyFrame(
                {"unit_id": list(settled_ids)}, schema={"unit_id": pl.String}
            )
            occ_rows = (
                view.scan_raw(TablePath.PROVENANCE_OCCURRENCES)
                .join(settled_lazy, on="unit_id", how="semi")
                .select(
                    "unit_id",
                    "kind",
                    "occurrence_key",
                    "artifact_id",
                    "artifact_type",
                    "producer_unit_id",
                    "producer_occurrence_key",
                )
                .collect()
                .iter_rows()
            )
            for uid, kind, key, aid, atype, prod_uid, prod_key in occ_rows:
                if kind == "output":
                    self.exports_by_unit[uid].append((key, aid, atype))
                if kind in {"input", "context"}:
                    supplier = (
                        (prod_uid, prod_key) if prod_uid is not None else ("", aid)
                    )
                    self._members[uid].append((key, aid, supplier))
                else:
                    self._members[uid].append((key, aid, None))

            self._edges: dict[str, list[tuple[str, str]]] = defaultdict(list)
            edge_rows = (
                view.scan_raw(TablePath.PROVENANCE_EDGES)
                .filter(pl.col("relation") == "parent")
                .join(settled_lazy, on="unit_id", how="semi")
                .select("unit_id", "target_key", "source_key")
                .collect()
                .iter_rows()
            )
            for uid, child, parent in edge_rows:
                self._edges[uid].append((child, parent))
        else:
            self._edges = defaultdict(list)

    def artifact_id(self, output: _Output) -> str:
        owner, key = output
        return self._artifacts[output] if owner else key

    def originals(self, output: _Output) -> list[_Output]:
        """Follow passthrough copies back to where an output was made."""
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
        """Propagate parents declared by DeclareLineage to earlier passthrough copies."""
        for owner in owners:
            self._read(owner)
            for output in self._declared.get(owner, ()):
                parents = tuple(self._parents[output])
                pending = list(self._sources[output])
                done: set[_Output] = set()
                while pending:
                    for copy in self.originals(pending.pop()):
                        if copy not in done:
                            done.add(copy)
                            self._parents.setdefault(copy, []).extend(parents)
                            pending.extend(self._sources.get(copy, ()))

    def ancestry(self, roots: list[_Output]) -> pl.DataFrame:
        """List parents of ``roots`` and all their ancestors."""
        rows = []
        pending = list(roots)
        done: set[_Output] = set()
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
        if self._made is None:
            for uid in list(self._members):
                if uid not in self._replay_units:
                    self._read(uid)
            self._made = {}
            for output, made in self._artifacts.items():
                if output not in self._sources and output[0] not in self._replay_units:
                    self._made.setdefault(made, []).append(output)
        return self._made.get(artifact_id, [])

    def _read(self, owner: str) -> None:
        if not owner or owner in self._declared:
            return
        for key, aid, supplier in self._members.get(owner, ()):
            self._artifacts[owner, key] = aid
            if supplier is not None:
                self._sources[owner, key] = [supplier]
        edges = self._edges.get(owner, ())
        for child, parent in edges:
            self._parents.setdefault((owner, child), []).append((owner, parent))
        self._declared[owner] = [
            output
            for output in dict.fromkeys((owner, child) for child, _ in edges)
            if output in self._sources
        ]
