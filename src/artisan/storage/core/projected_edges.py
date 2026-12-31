"""Content-ID artifact and execution edge queries over flat provenance tables."""

from __future__ import annotations

from typing import TYPE_CHECKING

import polars as pl

from artisan.schemas.enums import TablePath

if TYPE_CHECKING:
    from artisan.storage.core.fixed_store_view import FixedStoreView

EXECUTION_EDGES_SCHEMA = {
    "execution_run_id": pl.String,
    "direction": pl.String,
    "role": pl.String,
    "artifact_id": pl.String,
}

ARTIFACT_EDGES_SCHEMA = {
    "execution_run_id": pl.String,
    "source_artifact_id": pl.String,
    "target_artifact_id": pl.String,
    "source_artifact_type": pl.String,
    "target_artifact_type": pl.String,
    "source_role": pl.String,
    "target_role": pl.String,
    "step_boundary": pl.Boolean,
}


def artifact_edges_from_view(view: FixedStoreView, *, direct: bool) -> pl.LazyFrame:
    """Return content-ID edges directly from provenance/edges for settled non-replay units."""
    settled = (
        view.scan_raw(TablePath.UNITS)
        .filter(
            pl.col("status").is_in(["completed", "reused"])
            & pl.col("replay_of_unit_id").is_null()
        )
        .select(
            "unit_id",
            pl.coalesce("reused_from_unit_id", "unit_id").alias("execution_run_id"),
        )
    )
    relation = "association" if direct else "parent"
    boundary_keys = (
        view.scan_raw(TablePath.PROVENANCE_OCCURRENCES)
        .filter(pl.col("kind").is_in(["input", "context"]))
        .select("unit_id", pl.col("occurrence_key").alias("source_key"))
        .unique()
        .with_columns(pl.lit(True).alias("step_boundary"))
    )
    return (
        view.scan_raw(TablePath.PROVENANCE_EDGES)
        .filter(
            (pl.col("relation") == relation)
            & (pl.col("source_artifact_id") != pl.col("target_artifact_id"))
        )
        .join(settled, on="unit_id", how="inner")
        .join(boundary_keys, on=["unit_id", "source_key"], how="left")
        .with_columns(pl.col("step_boundary").fill_null(False))
        .select(list(ARTIFACT_EDGES_SCHEMA))
        .unique()
    )


def execution_edges_from_view(view: FixedStoreView) -> pl.LazyFrame:
    """Return input/output content membership directly from provenance/occurrences."""
    settled = (
        view.scan_raw(TablePath.UNITS)
        .filter(
            pl.col("status").is_in(["completed", "reused"])
            & pl.col("replay_of_unit_id").is_null()
        )
        .select(
            "unit_id",
            pl.coalesce("reused_from_unit_id", "unit_id").alias("execution_run_id"),
        )
    )
    return (
        view.scan_raw(TablePath.PROVENANCE_OCCURRENCES)
        .filter(pl.col("kind").is_in(["input", "output"]))
        .join(settled, on="unit_id", how="inner")
        .select(
            "execution_run_id",
            pl.col("kind").alias("direction"),
            "role",
            "artifact_id",
        )
        .unique()
    )
