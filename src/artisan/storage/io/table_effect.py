"""Apply and verify exact table effects for validated logical plans."""

from __future__ import annotations

from collections.abc import Callable

import polars as pl

from artisan.errors import StoreIntegrityError
from artisan.schemas.enums import TablePath
from artisan.storage.core.committed_scan import (
    EffectKeys,
    scan_plan_keys,
    verify_snapshot_effect,
)
from artisan.storage.core.table_schemas import is_global_artifact_table
from artisan.storage.io.bounded_evidence import DiskTable
from artisan.storage.io.commit_contract import LogicalEffect, TableEffect
from artisan.storage.io.delta_files import (
    DeltaSnapshot,
    append_table_files,
    delete_owned_rows,
)


def apply_table_effect(
    plan: LogicalEffect,
    table: TableEffect,
    expected: DiskTable,
    controls: pl.DataFrame,
    *,
    read_snapshot: Callable[[str], DeltaSnapshot],
) -> int:
    """Write only missing eligible keys, then prove the complete owned effect.

    An interrupted commit can leave artifact rows that another commit has since
    written again and completed. This plan's identical copies are deleted, so an
    artifact keeps one eligible row in whichever order its commits finish.
    """
    snapshot = read_snapshot(table.table_path)
    schema = pl.Schema(snapshot.schema)
    selected = compare_effect_rows(plan, table, expected, controls, snapshot)
    missing = set(table.row_keys) - selected.satisfied
    written = 0
    if selected.superseded:
        delete_owned_rows(
            snapshot,
            plan.logical_commit_id,
            natural_key=table.natural_key,
            keys=selected.superseded,
        )
        snapshot = read_snapshot(table.table_path)
    if missing:
        frames = (
            _inject_owner(frame, table.table_path, plan.logical_commit_id).cast(schema)
            for frame in expected.iter_frames(keys=missing)
        )
        stats = list(table.natural_key)
        if "logical_commit_id" in schema:
            stats.append("logical_commit_id")
        written = append_table_files(
            snapshot, frames, step_number=plan.step_number, statistics_columns=stats
        )
        snapshot = read_snapshot(table.table_path)
    if missing or selected.superseded:
        verify_snapshot_effect(plan, table.table_path, snapshot, controls)
    return written


def compare_effect_rows(
    plan: LogicalEffect,
    table: TableEffect,
    expected: DiskTable,
    controls: pl.DataFrame,
    snapshot: DeltaSnapshot,
) -> EffectKeys:
    """Reject conflicting ownership and payloads before any row changes."""
    selected = scan_plan_keys(plan, table, snapshot, controls)
    for frame in snapshot.iter_frames(rows_by_file=selected.matched):
        for row in frame.iter_rows(named=True):
            key = tuple(row[name] for name in table.natural_key)
            if not expected.matches_row(
                key, row, comparable=is_global_artifact_table(table.table_path)
            ):
                msg = f"Natural key has conflicting values in {table.table_path}"
                raise StoreIntegrityError(msg)
    if not is_global_artifact_table(table.table_path) and (
        0 < len(selected.satisfied) < table.row_count
    ):
        msg = f"Only part of the planned effect exists in {table.table_path}"
        raise StoreIntegrityError(msg)
    if expected.canonical_key(plan.logical_commit_id) != table.table_plan_key:
        msg = f"Table plan key disagrees for {table.table_path}"
        raise StoreIntegrityError(msg)
    return selected


def _inject_owner(
    frame: pl.DataFrame, table_path: str, logical_commit_id: str
) -> pl.DataFrame:
    if table_path == TablePath.CACHE_REUSE.value:
        return frame
    return frame.with_columns(
        pl.lit(logical_commit_id).cast(pl.String).alias("logical_commit_id")
    )
