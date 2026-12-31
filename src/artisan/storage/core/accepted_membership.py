"""Accepted step exports computed directly via flat Polars joins."""

from __future__ import annotations

from typing import TYPE_CHECKING

import polars as pl

from artisan.errors import StoreIntegrityError
from artisan.schemas.enums import TablePath
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.storage.core.step_history import (
    read_step_history,
    select_current_steps,
)

if TYPE_CHECKING:
    from artisan.schemas.orchestration.step_state import StepState
    from artisan.storage.core.fixed_store_view import FixedStoreView, ViewOwner


ACCEPTED_STEP_VIEW = "accepted_step_artifacts"
ACCEPTED_MEMBERSHIP_SCHEMA: dict[str, pl.DataType | type[pl.DataType]] = {
    "pipeline_run_id": pl.String,
    "step_number": pl.Int32,
    "step_name": pl.String,
    "step_run_id": pl.String,
    "role": pl.String,
    "artifact_type": pl.String,
    "artifact_id": pl.String,
    "origin_step_number": pl.Int32,
}
ACCEPTED_STATUSES = {StepStatus.SUCCEEDED, StepStatus.PARTIAL}
_SCHEMA: dict[str, pl.DataType | type[pl.DataType]] = {
    "pipeline_run_id": pl.String,
    "step_number": pl.Int32,
    "step_name": pl.String,
    "step_run_id": pl.String,
    "role": pl.String,
    "artifact_type": pl.String,
    "artifact_id": pl.String,
}


def owning_pipeline_run(view: FixedStoreView, owner: ViewOwner) -> str:
    """Resolve the owning pipeline_run_id (tracing replay chains back to source run)."""
    state = _own_state(view, owner.step_run_id)
    while state.replay_of_execution_run_id is not None:
        source_units = (
            view.scan_raw(TablePath.UNITS)
            .filter(pl.col("unit_id") == state.replay_of_execution_run_id)
            .select("step_run_id")
            .collect()
        )
        if source_units.is_empty():
            msg = "The replay has no captured source execution"
            raise StoreIntegrityError(msg)
        state = _own_state(view, str(source_units["step_run_id"][0]))
    return state.pipeline_run_id


def _own_state(view: FixedStoreView, step_run_id: str) -> StepState:
    for state in _step_states(view):
        if state.step_run_id == step_run_id:
            return state
    msg = "The step that owns this view is not in it"
    raise StoreIntegrityError(msg)


def current_states(
    view: FixedStoreView, pipeline_run_id: str | None
) -> list[StepState]:
    """Return current step attempts at each step number in ``pipeline_run_id``."""
    return select_current_steps(_step_states(view), pipeline_run_id)


def _step_states(view: FixedStoreView) -> list[StepState]:
    if view._step_states is None:
        _, states = read_step_history(view)
        view._step_states = states
    return view._step_states


def accepted_step_frame(
    view: FixedStoreView, *, pipeline_run_id: str | None = None
) -> pl.DataFrame:
    """List the run's current steps and each accepted step's exported artifacts."""
    run_id = view._pipeline_run_id if pipeline_run_id is None else pipeline_run_id
    states = current_states(view, run_id)
    if run_id is None and states:
        run_id = states[0].pipeline_run_id
    rows: list[
        tuple[
            str | None,
            int | None,
            str | None,
            str | None,
            str | None,
            str | None,
            str | None,
        ]
    ] = [(run_id, None, None, None, None, None, None)]
    accepted_by_step_id = {
        state.step_run_id: state
        for state in states
        if state.status in ACCEPTED_STATUSES
    }
    for state in states:
        rows.append(
            (
                run_id,
                state.step_number,
                state.step_name,
                state.step_run_id,
                None,
                None,
                None,
            )
        )
    if accepted_by_step_id:
        settled = (
            view.scan_raw(TablePath.UNITS)
            .filter(
                pl.col("step_run_id").is_in(list(accepted_by_step_id))
                & pl.col("status").is_in(["completed", "reused"])
            )
            .select("unit_id", "step_run_id")
        )
        exports = (
            view.scan_raw(TablePath.PROVENANCE_OCCURRENCES)
            .filter(pl.col("kind") == "output")
            .join(settled, on=["unit_id", "step_run_id"], how="semi")
            .select("step_run_id", "role", "artifact_type", "artifact_id")
            .unique()
            .collect()
        )
        for step_run_id, role, artifact_type, artifact_id in exports.iter_rows():
            st = accepted_by_step_id[step_run_id]
            rows.append(
                (
                    run_id,
                    st.step_number,
                    st.step_name,
                    step_run_id,
                    role,
                    artifact_type,
                    artifact_id,
                )
            )
    return pl.DataFrame(rows, schema=_SCHEMA, orient="row").unique()
