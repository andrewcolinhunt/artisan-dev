"""Read the recorded ancestry of accepted outputs in one pass over a store."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass

import polars as pl

from artisan.schemas.provenance.projection import (
    AcceptedCuratorOccurrence,
    AcceptedProducer,
)
from artisan.storage.io.accepted_unit import unit_owner
from artisan.storage.io.curator_plan import CuratorCommitPlan
from artisan.storage.io.retained_read import RetainedReadSnapshot

type Occurrence = tuple[str, str, str]
"""Producer kind, unit or curator step-run ID, and occurrence key."""


@dataclass(frozen=True)
class OccurrenceAncestry:
    """Direct parents of selected occurrences and of all their ancestors.

    ``selected`` maps each requested producer to its original occurrence, so an
    input that a step passed along counts as the output it came from.
    """

    selected: Mapping[AcceptedProducer, Occurrence]
    parents: Mapping[Occurrence, tuple[Occurrence, ...]]


def read_occurrence_ancestry(
    producers: Iterable[AcceptedProducer], read: RetainedReadSnapshot
) -> OccurrenceAncestry:
    """Follow recorded parents from accepted outputs back to their first sources.

    Reads each relation table once, however many outputs or earlier steps there
    are. Artifact content is neither read nor verified, so use the answer to
    compare outputs, not as proof that they are intact.
    """
    recorded = _RecordedRelations(read)
    selected = {
        producer: recorded.original(_occurrence(producer))
        for producer in dict.fromkeys(producers)
    }
    reached: dict[Occurrence, tuple[Occurrence, ...]] = {}
    pending = list(selected.values())
    while pending:
        occurrence = pending.pop()
        if occurrence in reached:
            continue
        reached[occurrence] = tuple(
            dict.fromkeys(
                recorded.original(parent) for parent in recorded.parents(occurrence)
            )
        )
        pending.extend(reached[occurrence])
    return OccurrenceAncestry(selected, reached)


def _occurrence(producer: AcceptedProducer) -> Occurrence:
    if isinstance(producer, AcceptedCuratorOccurrence):
        return "curator", producer.step_run_id, producer.address.key
    return "retained", unit_owner(producer.accepted_by), producer.address.key


class _RecordedRelations:
    """Read parents and suppliers of the units and curators that ancestry reaches.

    A unit that reused a result has the parents within it, but its own suppliers.
    """

    def __init__(self, read: RetainedReadSnapshot) -> None:
        self._read = read
        self._units = {
            unit_owner(unit.assignment): unit
            for unit in (*read.computing_units.values(), *read.reused_units.values())
        }
        self._parents: dict[tuple[str, str], list[str]] = defaultdict(list)
        for delivery, child, parent in (
            _scan(read, "relations")
            .filter(pl.col("kind") == "parents")
            .select("delivery_id", "target_key", "source_key")
            .collect()
            .iter_rows()
        ):
            self._parents[delivery, child].append(parent)
        self._suppliers: dict[Occurrence, Occurrence | None] = {}
        for delivery, key, kind, owner, step_run_id, unit_index, source in (
            _scan(read, "occurrences")
            .filter(pl.col("producer_kind").is_not_null())
            .select(
                "delivery_id",
                "occurrence_key",
                "producer_kind",
                "producer_owner_id",
                "producer_step_run_id",
                "producer_unit_index",
                "producer_occurrence_key",
            )
            .collect()
            .iter_rows()
        ):
            if delivery not in read.computing_units:
                continue
            supplier = f"{step_run_id}:{unit_index}" if kind == "retained" else owner
            unit = unit_owner(read.computing_units[delivery].assignment)
            self._suppliers["retained", unit, key] = (kind, supplier, source)
        self._curators: dict[str, dict[Occurrence, list[Occurrence]]] = {}

    def original(self, occurrence: Occurrence) -> Occurrence:
        """Follow an input back to the output that supplied it.

        Stops where a curator declared parents for what it passed on, because
        those belong to its copy.
        """
        while (supplier := self._supplier(occurrence)) and not self._recorded(
            occurrence
        ):
            occurrence = supplier
        return occurrence

    def parents(self, occurrence: Occurrence) -> list[Occurrence]:
        """Return an output's direct parents, and the original of a copy."""
        kind, owner, _ = occurrence
        if kind == "curator":
            if owner not in self._curators:
                self._curators[owner] = _curator_relations(owner, self._read)
            return self._curators[owner].get(occurrence, [])
        supplier = self._supplier(occurrence)
        return [*([supplier] if supplier else []), *self._recorded(occurrence)]

    def _recorded(self, occurrence: Occurrence) -> list[Occurrence]:
        kind, owner, key = occurrence
        delivery = self._units[owner].receipt.delivery.delivery_id
        return [(kind, owner, parent) for parent in self._parents[delivery, key]]

    def _supplier(self, occurrence: Occurrence) -> Occurrence | None:
        kind, owner, _ = occurrence
        if kind == "curator":
            return None
        unit = self._units[owner]
        if occurrence not in self._suppliers and unit.admission != unit.computed_from:
            for address, producer in self._read.input_producers(unit).items():
                self._suppliers[kind, owner, address.key] = (
                    None if producer is None else _occurrence(producer)
                )
        return self._suppliers.get(occurrence)


def _curator_relations(
    step_run_id: str, read: RetainedReadSnapshot
) -> dict[Occurrence, list[Occurrence]]:
    """Return a curator's parents: the outputs it selected and lineage it declared."""
    plan = read.completed_control_plan(f"step_result:{step_run_id}")
    assert isinstance(plan, CuratorCommitPlan)
    parents = {
        ("curator", step_run_id, member.occurrence.address.key): [
            _occurrence(source) for source in member.sources
        ]
        for member in plan.projection.occurrences
    }
    for edge in plan.projection.lineage:
        parents["curator", step_run_id, edge.target.key].append(
            ("curator", step_run_id, edge.source.key)
        )
    return parents


def _scan(read: RetainedReadSnapshot, name: str) -> pl.LazyFrame:
    return pl.scan_delta(read.snapshot(f"provenance/retained_{name}").delta)
