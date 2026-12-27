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
from artisan.storage.io.curator_plan import CuratorCommitPlan
from artisan.storage.io.retained_read import RetainedReadSnapshot

type Occurrence = tuple[str, str, str]
"""Producer kind, delivery or curator step-run ID, and occurrence key."""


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
    parents, originals = _delivery_relations(read)

    def original(occurrence: Occurrence) -> Occurrence:
        while occurrence in originals:
            occurrence = originals[occurrence]
        return occurrence

    selected = {
        producer: original(_occurrence(producer))
        for producer in dict.fromkeys(producers)
    }
    reached: dict[Occurrence, tuple[Occurrence, ...]] = {}
    curators: set[str] = set()
    pending = list(selected.values())
    while pending:
        occurrence = pending.pop()
        if occurrence in reached:
            continue
        kind, owner, _ = occurrence
        if kind == "curator" and owner not in curators:
            curators.add(owner)
            parents.update(_curator_relations(owner, read))
        reached[occurrence] = tuple(
            dict.fromkeys(original(parent) for parent in parents.get(occurrence, ()))
        )
        pending.extend(reached[occurrence])
    return OccurrenceAncestry(selected, reached)


def _occurrence(producer: AcceptedProducer) -> Occurrence:
    if isinstance(producer, AcceptedCuratorOccurrence):
        return "curator", producer.step_run_id, producer.address.key
    return "retained", producer.delivery_id, producer.address.key


def _delivery_relations(
    read: RetainedReadSnapshot,
) -> tuple[dict[Occurrence, list[Occurrence]], dict[Occurrence, Occurrence]]:
    """Return parents by child, and the supplied output behind each input slot."""
    edges = _scan(read, "relations").filter(pl.col("kind") == "parents")
    parents: dict[Occurrence, list[Occurrence]] = defaultdict(list)
    for delivery, child, parent in (
        edges.select("delivery_id", "target_key", "source_key").collect().iter_rows()
    ):
        parents["retained", delivery, child].append(("retained", delivery, parent))
    inputs = _scan(read, "occurrences").filter(pl.col("producer_kind").is_not_null())
    originals: dict[Occurrence, Occurrence] = {}
    for delivery, key, kind, owner, source in (
        inputs.select(
            "delivery_id",
            "occurrence_key",
            "producer_kind",
            "producer_owner_id",
            "producer_occurrence_key",
        )
        .collect()
        .iter_rows()
    ):
        originals["retained", delivery, key] = (kind, owner, source)
    return parents, originals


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
