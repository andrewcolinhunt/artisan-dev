"""Decode step lifecycle rows from orchestration/steps."""

from __future__ import annotations

import json
from dataclasses import dataclass
from itertools import pairwise
from typing import TYPE_CHECKING, Any

import polars as pl

from artisan.errors import PersistenceIntegrityError, StoreIntegrityError
from artisan.schemas.enums import TablePath
from artisan.schemas.orchestration.step_lifecycle import (
    TERMINAL_STEP_STATUSES,
    CancellationStatus,
    StepDisposition,
    StepStatus,
    validate_cancellation_transition,
    validate_step_transition,
)
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage.core.table_schemas import STEPS_SCHEMA

if TYPE_CHECKING:
    from artisan.storage.core.fixed_store_view import FixedStoreView
    from artisan.storage.io.retained_commit import RetainedCommitter


@dataclass(frozen=True)
class StepAttemptHistory:
    """Validated current StepState and all its lifecycle rows."""

    rows: pl.DataFrame
    state: StepState


def read_step_history(
    source: RetainedCommitter | FixedStoreView,
) -> tuple[pl.DataFrame, list[StepState]]:
    """Read every step attempt from orchestration/steps."""
    rows = _scan_steps(source).collect()
    if rows.is_empty():
        return rows, []
    attempts = [
        decode_step_history(group.sort("state_sequence").to_dicts())
        for group in rows.partition_by("step_run_id", maintain_order=True)
    ]
    return rows, attempts


def find_step_attempt(
    source: RetainedCommitter | FixedStoreView, step_run_id: str
) -> StepAttemptHistory | None:
    """Read one exact step attempt, or return None if absent."""
    rows = (
        _scan_steps(source)
        .filter(pl.col("step_run_id") == step_run_id)
        .sort("state_sequence")
        .collect()
    )
    if rows.is_empty():
        return None
    return StepAttemptHistory(rows, decode_step_history(rows.to_dicts()))


def read_step_attempt(
    source: RetainedCommitter | FixedStoreView, step_run_id: str
) -> StepAttemptHistory:
    """Require one exact step attempt, raising PersistenceIntegrityError if missing."""
    attempt = find_step_attempt(source, step_run_id)
    if attempt is None:
        msg = f"Unknown step attempt {step_run_id}"
        raise PersistenceIntegrityError(msg)
    return attempt


def current_step_state(committer: RetainedCommitter, step_run_id: str) -> StepState:
    """Read the latest state for one step attempt."""
    return read_step_attempt(committer, step_run_id).state


def select_current_steps(
    states: list[StepState], pipeline_run_id: str | None = None
) -> list[StepState]:
    """Select the latest attempt at each step number for one run."""
    if not states:
        return []
    run_id = (
        pipeline_run_id
        or max(states, key=lambda state: state.timestamp).pipeline_run_id
    )
    run_states = [state for state in states if state.pipeline_run_id == run_id]
    return sorted(
        latest_steps_by_position(run_states), key=lambda state: state.step_number
    )


def select_named_step(
    current_steps: list[StepState], step_name: str, *, step_number: int | None = None
) -> StepState | None:
    """Select the highest matching step position for ``step_name``."""
    matches = (
        state
        for state in current_steps
        if state.step_name == step_name
        and (step_number is None or state.step_number == step_number)
    )
    return max(matches, key=lambda state: state.step_number, default=None)


def read_named_current_step(
    source: RetainedCommitter | FixedStoreView, pipeline_run_id: str, step_name: str
) -> StepState | None:
    """Read the highest matching current step position in ``pipeline_run_id``."""
    if not pipeline_run_id:
        msg = "Run inspection requires an explicit pipeline run"
        raise ValueError(msg)
    _, attempts = read_step_history(source)
    return select_named_step(select_current_steps(attempts, pipeline_run_id), step_name)


def latest_steps_by_position(states: list[StepState]) -> list[StepState]:
    """Select the latest attempt at each logical step number."""
    latest: dict[int, StepState] = {}
    for state in states:
        previous = latest.get(state.step_number)
        if previous is None or state.timestamp > previous.timestamp:
            latest[state.step_number] = state
    return list(latest.values())


def dynamic_output_roles(compute_options_json: str) -> bool:
    """Return whether the step declared runtime-defined output roles."""
    try:
        options = json.loads(compute_options_json)
    except ValueError:
        return False
    return bool(isinstance(options, dict) and options.get("dynamic_output_roles"))


def decode_step_state(row: dict[str, Any]) -> StepState:
    """Decode one orchestration/steps row into a StepState."""
    raw_metadata = row.get("metadata")
    metadata = (
        json.loads(raw_metadata)
        if isinstance(raw_metadata, str) and raw_metadata
        else {}
    )
    return StepState(
        pipeline_run_id=row["pipeline_run_id"],
        step_run_id=row["step_run_id"],
        step_number=int(row["step_number"]),
        step_name=row["step_name"],
        replay_of_execution_run_id=row.get("replay_of_execution_run_id"),
        step_spec_id=row.get("step_spec_id"),
        status=StepStatus(row["status"]),
        state_sequence=int(row["state_sequence"]),
        disposition=(
            None
            if row.get("disposition") is None
            else StepDisposition(row["disposition"])
        ),
        cancellation_status=(
            None
            if row.get("cancellation_status") is None
            else CancellationStatus(row["cancellation_status"])
        ),
        operation_class=row["operation_class"],
        recipe_json=row.get("recipe_json"),
        software_digest=row.get("software_digest"),
        params_json=row["params_json"],
        input_refs_json=row["input_refs_json"],
        compute_backend=row["compute_backend"],
        compute_options_json=row["compute_options_json"],
        total_units=(
            None if row.get("total_units") is None else int(row["total_units"])
        ),
        total_count=(
            None if row.get("total_count") is None else int(row["total_count"])
        ),
        succeeded_count=(
            None if row.get("succeeded_count") is None else int(row["succeeded_count"])
        ),
        reused_count=(
            None if row.get("reused_count") is None else int(row["reused_count"])
        ),
        failed_count=(
            None if row.get("failed_count") is None else int(row["failed_count"])
        ),
        timestamp=row["timestamp"],
        duration_seconds=row.get("duration_seconds"),
        error=row.get("error"),
        metadata=metadata,
        output_roles=frozenset(json.loads(row["output_roles_json"])),
        output_types=json.loads(row["output_types_json"]),
    )


def validate_nonterminal_row(row: dict[str, Any]) -> None:
    """Validate that a pending/running lifecycle row carries no terminal fields."""
    status = StepStatus(row["status"])
    if status in TERMINAL_STEP_STATUSES:
        msg = f"Expected nonterminal step status, got {status.value}"
        raise PersistenceIntegrityError(msg)
    if row.get("disposition") is not None:
        msg = "Nonterminal step row cannot record a terminal disposition"
        raise PersistenceIntegrityError(msg)


def validate_step_history(rows: list[dict[str, Any]]) -> None:
    """Validate monotonic state_sequence and legal lifecycle transitions."""
    if not rows:
        msg = "Step history cannot be empty"
        raise StoreIntegrityError(msg)
    ordered = sorted(rows, key=lambda item: int(item["state_sequence"]))
    sequences = [int(item["state_sequence"]) for item in ordered]
    if len(sequences) != len(set(sequences)):
        msg = "Step history repeats a state_sequence"
        raise StoreIntegrityError(msg)
    for prev, curr in pairwise(ordered):
        prev_status = StepStatus(prev["status"])
        curr_status = StepStatus(curr["status"])
        prev_cancel = (
            None
            if prev.get("cancellation_status") is None
            else CancellationStatus(prev["cancellation_status"])
        )
        curr_cancel = (
            None
            if curr.get("cancellation_status") is None
            else CancellationStatus(curr["cancellation_status"])
        )
        if prev_status == curr_status:
            if prev_cancel != curr_cancel:
                if curr_cancel is None:
                    msg = "Cancellation status cannot be cleared once recorded"
                    raise StoreIntegrityError(msg)
                try:
                    validate_cancellation_transition(prev_cancel, curr_cancel)
                except ValueError as exc:
                    raise StoreIntegrityError(str(exc)) from exc
        else:
            try:
                validate_step_transition(prev_status, curr_status)
            except ValueError as exc:
                raise StoreIntegrityError(str(exc)) from exc


def decode_step_history(rows: list[dict[str, Any]]) -> StepState:
    """Validate one attempt's rows and decode its latest StepState."""
    validate_step_history(rows)
    ordered = sorted(rows, key=lambda item: int(item["state_sequence"]))
    return decode_step_state(ordered[-1])


def _scan_steps(source: RetainedCommitter | FixedStoreView) -> pl.LazyFrame:
    from artisan.storage.core.fixed_store_view import FixedStoreView

    if isinstance(source, FixedStoreView):
        return source.scan_raw(TablePath.STEPS)
    return source.scan_table(TablePath.STEPS)


def empty_steps_df() -> pl.DataFrame:
    """Return an empty DataFrame with STEPS_SCHEMA."""
    return pl.DataFrame(schema=STEPS_SCHEMA)
