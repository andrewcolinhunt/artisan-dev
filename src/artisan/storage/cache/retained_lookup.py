"""Unit-level cache lookup over orchestration/units."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass

import polars as pl

from artisan.schemas.enums import TablePath
from artisan.schemas.execution.assignment import AssignmentAttempt
from artisan.storage.io.retained_commit import RetainedCommitter


@dataclass(frozen=True)
class RetainedCacheHit:
    """One matched unit ready for copied-provenance reuse commit."""

    attempt: AssignmentAttempt
    source_unit_id: str
    output_roles: tuple[str, ...]


@dataclass(frozen=True)
class UnitLookup:
    """Unit-order cache hits and count of units whose matches searched the store."""

    hits: tuple[RetainedCacheHit, ...] = ()
    searched_store: int = 0


def lookup_units(
    attempts: Sequence[AssignmentAttempt],
    keys: Sequence[str | None],
    *,
    committer: RetainedCommitter,
    check_cancelled: Callable[[], None],
) -> UnitLookup:
    """Find cache hits in orchestration/units via one Polars filter."""
    wanted = {key for key in keys if key is not None}
    if not wanted:
        return UnitLookup()
    check_cancelled()
    rows = (
        committer.scan_table(TablePath.UNITS)
        .filter(
            (pl.col("status") == "completed")
            & pl.col("software_cacheable")
            & pl.col("replay_of_unit_id").is_null()
            & pl.col("match_key").is_in(sorted(wanted))
        )
        .sort("timestamp", "unit_id")
        .select("unit_id", "match_key", "read_beyond_inputs", "output_roles_json")
        .collect()
    )
    import json

    sources: dict[str, tuple[str, tuple[str, ...]]] = {}
    searched: set[str] = set()
    for uid, mkey, beyond, out_roles_json in rows.iter_rows():
        if mkey in sources:
            continue
        if beyond:
            searched.add(mkey)
            continue
        sources[mkey] = (uid, tuple(json.loads(out_roles_json)))

    hits = tuple(
        RetainedCacheHit(
            attempt=attempt,
            source_unit_id=sources[key][0],
            output_roles=sources[key][1],
        )
        for attempt, key in zip(attempts, keys, strict=True)
        if key is not None and key in sources
    )
    searched_only = searched - sources.keys()
    return UnitLookup(
        hits=hits,
        searched_store=sum(
            1 for key in keys if key is not None and key in searched_only
        ),
    )
