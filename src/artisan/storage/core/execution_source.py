"""Resolve an explicit execution_run_id (unit_id) from orchestration tables."""

from __future__ import annotations

import json
from dataclasses import dataclass

import polars as pl

from artisan.errors import StoreIntegrityError
from artisan.schemas.composites.plan import ExecutionRecipe
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.assignment import AssignmentIdentity
from artisan.schemas.orchestration.step_state import StepState
from artisan.schemas.provenance.projection import BoundaryProjection
from artisan.storage.core.provenance_rows import frames_to_projection
from artisan.storage.core.step_history import find_step_attempt
from artisan.storage.io.retained_commit import RetainedCommitter


@dataclass(frozen=True)
class UnitExecutionSource:
    """A completed or failed unit resolved directly from units + steps + provenance."""

    unit_id: str
    pipeline_run_id: str
    step_run_id: str
    step_number: int
    unit_index: int
    status: str  # "completed" | "failed"
    recipe: ExecutionRecipe
    software_digest: str
    software_cacheable: bool
    read_beyond_inputs: bool
    match_key: str | None
    replay_of_unit_id: str | None
    input_roles: tuple[str, ...]
    output_roles: tuple[str, ...]
    error: str | None
    duration_seconds: float | None
    step_state: StepState

    @property
    def assignment(self) -> AssignmentIdentity:
        return AssignmentIdentity(
            step_run_id=self.step_run_id, unit_index=self.unit_index
        )

    @property
    def is_failed(self) -> bool:
        return self.status == "failed"


def read_execution_source(
    committer: RetainedCommitter, execution_run_id: str
) -> UnitExecutionSource | None:
    """Resolve an execution_run_id (unit_id) from orchestration/units and steps.

    Only originally executed units (status in {"completed", "failed"} with
    reused_from_unit_id is None) are execution sources.
    """
    if not execution_run_id:
        msg = "Execution source selection requires an explicit execution ID"
        raise ValueError(msg)
    rows = (
        committer.scan_table(TablePath.UNITS)
        .filter(
            (pl.col("unit_id") == execution_run_id)
            & pl.col("status").is_in(["completed", "failed"])
            & pl.col("reused_from_unit_id").is_null()
        )
        .collect()
    )
    if rows.is_empty():
        return None
    if rows.height > 1:
        msg = "Execution ID matches multiple unit records"
        raise StoreIntegrityError(msg)
    row = rows.row(0, named=True)
    history = find_step_attempt(committer, row["step_run_id"])
    if history is None or not history.state.recipe_json:
        msg = f"Step attempt {row['step_run_id']} lacks a persisted ExecutionRecipe"
        raise StoreIntegrityError(msg)
    recipe = ExecutionRecipe.model_validate_json(history.state.recipe_json)
    return UnitExecutionSource(
        unit_id=row["unit_id"],
        pipeline_run_id=row["pipeline_run_id"],
        step_run_id=row["step_run_id"],
        step_number=int(row["step_number"]),
        unit_index=int(row["unit_index"]),
        status=row["status"],
        recipe=recipe,
        software_digest=row["software_digest"],
        software_cacheable=bool(row["software_cacheable"]),
        read_beyond_inputs=bool(row["read_beyond_inputs"]),
        match_key=row["match_key"],
        replay_of_unit_id=row["replay_of_unit_id"],
        input_roles=tuple(json.loads(row["input_roles_json"])),
        output_roles=tuple(json.loads(row["output_roles_json"])),
        error=row["error"],
        duration_seconds=row["duration_seconds"],
        step_state=history.state,
    )


def reconstruct_unit_input_boundary(
    committer: RetainedCommitter, source: UnitExecutionSource
) -> BoundaryProjection:
    """Reconstruct a unit's exact input BoundaryProjection from flat provenance tables."""
    occ_df = (
        committer.scan_table(TablePath.PROVENANCE_OCCURRENCES)
        .filter(
            (pl.col("unit_id") == source.unit_id)
            & pl.col("kind").is_in(["input", "context"])
        )
        .collect()
    )
    ctx_df = (
        committer.scan_table(TablePath.PROVENANCE_CONTEXT)
        .filter(pl.col("unit_id") == source.unit_id)
        .collect()
    )
    producer_ids = sorted(
        {uid for uid in occ_df["producer_unit_id"].to_list() if uid is not None}
    )
    producer_identities: dict[str, AssignmentIdentity] = {}
    if producer_ids:
        prod_rows = (
            committer.scan_table(TablePath.UNITS)
            .filter(pl.col("unit_id").is_in(producer_ids))
            .select("unit_id", "step_run_id", "unit_index")
            .collect()
        )
        for uid, srid, uidx in prod_rows.iter_rows():
            producer_identities[uid] = AssignmentIdentity(
                step_run_id=srid, unit_index=int(uidx)
            )
    empty_edges = pl.DataFrame(
        schema={
            "unit_id": pl.String,
            "step_run_id": pl.String,
            "relation": pl.String,
            "source_key": pl.String,
            "target_key": pl.String,
            "source_artifact_id": pl.String,
            "target_artifact_id": pl.String,
            "source_artifact_type": pl.String,
            "target_artifact_type": pl.String,
            "source_role": pl.String,
            "target_role": pl.String,
        }
    )
    return frames_to_projection(
        assignment_id=source.assignment.assignment_id,
        input_roles=source.input_roles,
        output_roles=(),
        edges_df=empty_edges,
        occurrences_df=occ_df,
        context_df=ctx_df,
        producer_identities=producer_identities,
    )
