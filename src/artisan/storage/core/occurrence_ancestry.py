"""Read recorded ancestry of accepted occurrences directly from flat provenance tables."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Iterable, Mapping
from dataclasses import dataclass

import polars as pl

from artisan.schemas.enums import TablePath
from artisan.schemas.provenance.projection import AcceptedOccurrence
from artisan.storage.core.provenance_rows import to_local_occurrence_key
from artisan.storage.io.retained_commit import RetainedCommitter

type Occurrence = tuple[str, str]
"""The unit_id, and the unit-local occurrence_key within it."""


@dataclass(frozen=True)
class OccurrenceAncestry:
    """Direct parents of selected occurrences and all their ancestors."""

    selected: Mapping[AcceptedOccurrence, Occurrence]
    parents: Mapping[Occurrence, tuple[Occurrence, ...]]


def read_occurrence_ancestry(
    producers: Iterable[AcceptedOccurrence], committer: RetainedCommitter
) -> OccurrenceAncestry:
    """Follow recorded parents from settled occurrences back to their first sources."""
    recorded = _RecordedRelations(committer)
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


def _occurrence(producer: AcceptedOccurrence) -> Occurrence:
    return (
        producer.unit_id,
        to_local_occurrence_key(producer.address, producer.accepted_by.assignment_id),
    )


class _RecordedRelations:
    """Read direct parents and input suppliers from flat provenance tables."""

    def __init__(self, committer: RetainedCommitter) -> None:
        settled = (
            committer.scan_table(TablePath.UNITS)
            .filter(pl.col("status").is_in(["completed", "reused"]))
            .select("unit_id")
        )
        self._parents: dict[Occurrence, list[Occurrence]] = defaultdict(list)
        edge_rows = (
            committer.scan_table(TablePath.PROVENANCE_EDGES)
            .filter(pl.col("relation") == "parent")
            .join(settled, on="unit_id", how="semi")
            .select("unit_id", "target_key", "source_key")
            .collect()
            .iter_rows()
        )
        for uid, child, parent in edge_rows:
            self._parents[uid, child].append((uid, parent))

        self._suppliers: dict[Occurrence, Occurrence] = {}
        occ_rows = (
            committer.scan_table(TablePath.PROVENANCE_OCCURRENCES)
            .filter(pl.col("producer_unit_id").is_not_null())
            .join(settled, on="unit_id", how="semi")
            .select(
                "unit_id",
                "occurrence_key",
                "producer_unit_id",
                "producer_occurrence_key",
            )
            .collect()
            .iter_rows()
        )
        for uid, key, prod_uid, prod_key in occ_rows:
            self._suppliers[uid, key] = (prod_uid, prod_key)

    def original(self, occurrence: Occurrence) -> Occurrence:
        """Follow passthrough copies back to the unit that produced or declared them."""
        while (supplier := self._suppliers.get(occurrence)) and not self._parents.get(
            occurrence
        ):
            occurrence = supplier
        return occurrence

    def parents(self, occurrence: Occurrence) -> list[Occurrence]:
        """Return direct parents plus any upstream supplier for a passthrough copy."""
        supplier = self._suppliers.get(occurrence)
        return [*([supplier] if supplier else []), *self._parents.get(occurrence, ())]
