"""Read the occurrences of selected creator commits once for one operation."""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING

import polars as pl

from artisan.schemas.provenance.projection import BoundaryProjection
from artisan.storage.core.committed_scan import verify_plan_effect
from artisan.storage.core.projection_schemas import PROJECTION_TABLES
from artisan.storage.io.projection_encoding import decode_projection
from artisan.storage.io.retained_plan import RetainedCommitPlan

if TYPE_CHECKING:
    pass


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
