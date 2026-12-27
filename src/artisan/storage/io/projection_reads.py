"""Read the occurrences of selected creator commits once for one operation."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import TYPE_CHECKING

import polars as pl

from artisan.errors import StoreIntegrityError
from artisan.schemas.execution.curator_admission import CuratorReadSnapshot
from artisan.schemas.provenance.projection import BoundaryProjection
from artisan.storage.core.committed_scan import verify_plan_effect
from artisan.storage.core.projection_schemas import PROJECTION_TABLES
from artisan.storage.core.table_schemas import get_physical_schema_for_path
from artisan.storage.io.projection_encoding import decode_projection
from artisan.storage.io.retained_plan import RetainedCommitPlan

if TYPE_CHECKING:
    from artisan.storage.io.delta_files import DeltaSnapshot
    from artisan.storage.io.retained_commit import RetainedCommitter
    from artisan.storage.io.retained_read import RetainedReadSnapshot


def decode_commit_projection(
    plan: RetainedCommitPlan,
    owned_rows: Mapping[str, pl.DataFrame],
    controls: pl.DataFrame,
) -> BoundaryProjection:
    """Verify every row that one commit owns in each projection table and decode them."""
    tables = {}
    for table in PROJECTION_TABLES:
        rows = owned_rows[table.table_path]
        verify_plan_effect(plan, table.table_path, rows, controls)
        tables[table.name] = rows.drop("logical_commit_id")
    return decode_projection(tables, delivery=plan.receipt.delivery)


class ProjectionReads:
    """Occurrences of the named commits, reading each data file once per operation.

    Commits are named before any read, so memory holds only their rows. The table
    versions of different curator views share the files they have in common.
    """

    def __init__(
        self,
        plans: Iterable[RetainedCommitPlan],
        committer: RetainedCommitter,
        controls: pl.DataFrame,
        *,
        _read: RetainedReadSnapshot | None = None,
    ) -> None:
        self._owners = [plan.logical_commit_id for plan in plans]
        self._committer = committer
        self._controls = controls
        self._read = _read
        self.pinned_snapshots: dict[tuple[str, int], DeltaSnapshot] = {}
        self._active: dict[tuple[str, int], frozenset[str]] = {}
        self._seen: dict[str, set[str]] = {}
        self._rows: dict[tuple[str, str], list[tuple[str, pl.DataFrame]]] = {}

    def projection(
        self, plan: RetainedCommitPlan, view: CuratorReadSnapshot
    ) -> BoundaryProjection:
        """Decode one named commit from the table versions that a view captured."""
        rows = {
            table.table_path: self._owned_rows(
                plan.logical_commit_id, table.table_path, view
            )
            for table in PROJECTION_TABLES
        }
        return decode_commit_projection(plan, rows, self._controls)

    def _owned_rows(
        self, owner: str, table_path: str, view: CuratorReadSnapshot
    ) -> pl.DataFrame:
        captured = view.table(table_path)
        if captured is None:
            msg = "Curator source has no captured projection version"
            raise StoreIntegrityError(msg)
        key = table_path, captured.version
        if key not in self._active:
            snapshot = self._snapshot(table_path, captured.version)
            self._active[key] = frozenset(item.path for item in snapshot.files)
            self._read_new_files(table_path, snapshot)
        frames = [
            rows
            for path, rows in self._rows.get((table_path, owner), ())
            if path in self._active[key]
        ]
        if not frames:
            return pl.DataFrame(schema=get_physical_schema_for_path(table_path))
        return pl.concat(frames)

    def _snapshot(self, table_path: str, version: int) -> DeltaSnapshot:
        if self._read is not None:
            return self._read.snapshot(table_path, version=version)
        snapshot = self._committer._table_snapshot(table_path, version=version)
        self.pinned_snapshots[table_path, version] = snapshot
        return snapshot

    def _read_new_files(self, table_path: str, snapshot: DeltaSnapshot) -> None:
        seen = self._seen.setdefault(table_path, set())
        new = {item.path for item in snapshot.files} - seen
        for path, _, frame in snapshot.iter_files(new):
            named = frame.filter(pl.col("logical_commit_id").is_in(self._owners))
            for (owner,), rows in named.partition_by(
                "logical_commit_id", as_dict=True
            ).items():
                self._rows.setdefault((table_path, str(owner)), []).append((path, rows))
        seen |= new
