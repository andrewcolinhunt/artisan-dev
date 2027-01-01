"""Read current retained lifecycle and names without payload hydration or recovery."""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any

import polars as pl
from deltalake.exceptions import (
    DeltaProtocolError,
    SchemaMismatchError,
    TableNotFoundError,
)
from polars.datatypes import DataType, DataTypeClass

from artisan.errors import StoreIntegrityError
from artisan.execution.recording.dispatch_receipts import read_step_dispatch_receipts
from artisan.execution.recording.progress_diagnostics import (
    MAX_ACTIVE_PROGRESS_PER_STEP,
    read_step_progress,
)
from artisan.orchestration.engine.retained_artifact_query import (
    _references_for_states,
)
from artisan.orchestration.run_status import (
    RunStatus,
    RunStepStatus,
    _iso,
    _step_status,
)
from artisan.schemas.execution.progress import ActiveUnitProgress
from artisan.schemas.orchestration.step_lifecycle import StepDisposition, StepStatus
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage.core.fixed_store_view import FixedStoreView
from artisan.storage.core.step_history import (
    latest_steps_by_position,
    read_named_current_step,
    read_step_history,
    select_current_steps,
)
from artisan.storage.io.ownership_resolution import (
    is_valid_ownership_resolution,
    read_all_ownership_resolutions,
)
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.seal_adoption import summarize_step_units


def retained_run_status(
    committer: RetainedCommitter, pipeline_run_id: str
) -> RunStatus:
    """Return status, timing, unit progress, and artifact counts for one run."""
    _require_run(pipeline_run_id)
    view, lifecycle, attempts = _read_run_history(committer)
    states = select_current_steps(attempts, pipeline_run_id)
    if not states:
        return RunStatus(
            pipeline_run_id=pipeline_run_id,
            run_name=None,
            status=None,
            has_failures=False,
            step_count=0,
            started_at=None,
            ended_at=None,
            steps=[],
        )
    counts: dict[int, Counter[str]] = {}
    for reference in _references_for_states(
        view, states, pipeline_run_id=pipeline_run_id
    ):
        assert reference.current_step_number is not None
        counts.setdefault(reference.current_step_number, Counter())[
            reference.artifact_type
        ] += 1
    rollup = _summarize_runs(lifecycle, attempts).filter(
        pl.col("pipeline_run_id") == pipeline_run_id
    )
    row = rollup.row(0, named=True)
    steps = build_retained_step_statuses(committer, lifecycle, states, counts)
    return RunStatus(
        pipeline_run_id=pipeline_run_id,
        run_name=row["run_name"],
        status=row["status"],
        has_failures=bool(row["has_failures"]),
        step_count=int(row["step_count"]),
        started_at=_iso(row["started_at"]),
        ended_at=_iso(row["ended_at"]),
        steps=steps,
    )


def build_retained_step_statuses(
    committer: RetainedCommitter,
    lifecycle: pl.DataFrame,
    states: list[StepState],
    counts: Mapping[int, Mapping[str, int]],
) -> list[RunStepStatus]:
    """Assemble Layer A counts, timing, ownership resolution, and Layer B progress."""
    if not states:
        return []
    now_utc = datetime.now(UTC)
    started = started_at_by_attempt(lifecycle)
    resolutions = read_all_ownership_resolutions(committer.delta_root, committer.fs)
    summaries: list[RunStepStatus] = []
    for state in states:
        started_at = started.get(state.step_run_id) or state.timestamp
        ownership_resolved = is_valid_ownership_resolution(
            resolutions.get(state.step_run_id), state
        )
        total_units: int | None = None
        accepted_units: int | None = None
        reused_units: int | None = None
        failed_units: int | None = None
        running_units: int | None = None
        dispatched_units: int | None = None
        active_progress: list[ActiveUnitProgress] = []
        active_progress_omitted = 0

        if state.status == StepStatus.RUNNING:
            if state.total_units is not None:
                summary = summarize_step_units(committer, state)
                total_units = summary.total_units
                accepted_units = summary.completed_count
                reused_units = summary.reused_count
                failed_units = summary.failed_count + summary.cancelled_count
                unsettled = set(summary.unsettled_indices)
                running_units = len(unsettled)
                receipts = read_step_dispatch_receipts(
                    committer.delta_root, state.step_run_id, fs=committer.fs
                )
                if receipts:
                    dispatched_units = sum(
                        1
                        for receipt in receipts
                        if receipt.unit_index in unsettled
                        and receipt.ended_at is None
                        and (
                            receipt.provider != "modal"
                            or receipt.remote_handle_id is not None
                            or receipt.ownership_state == "pending"
                        )
                    )
                active_progress, active_progress_omitted = read_step_progress(
                    committer.delta_root,
                    state.step_run_id,
                    fs=committer.fs,
                    now=now_utc,
                    unsettled_unit_indices=unsettled,
                    limit=MAX_ACTIVE_PROGRESS_PER_STEP,
                )
            else:
                total_units = 1
                accepted_units = 0
                reused_units = 0
                failed_units = 0
                running_units = 1
        elif state.status != StepStatus.PENDING:
            total_units, accepted_units, reused_units, failed_units, running_units = (
                _terminal_unit_counts(state)
            )

        summaries.append(
            _step_status(
                state,
                counts.get(state.step_number, {}),
                started_at=started_at,
                now=now_utc,
                ownership_resolved=ownership_resolved,
                total_units=total_units,
                accepted_units=accepted_units,
                reused_units=reused_units,
                failed_units=failed_units,
                running_units=running_units,
                dispatched_units=dispatched_units,
                active_progress=active_progress,
                active_progress_omitted=active_progress_omitted,
            )
        )
    return summaries


def _terminal_unit_counts(
    state: StepState,
) -> tuple[int | None, int | None, int | None, int | None, int | None]:
    if state.total_count is None:
        return None, None, None, None, None
    succeeded = state.succeeded_count or 0
    if state.reused_count is not None:
        reused = state.reused_count
    else:
        reused = succeeded if state.disposition == StepDisposition.CACHE_HIT else 0
    accepted = max(0, succeeded - reused)
    failed = state.failed_count or 0
    return state.total_count, accepted, reused, failed, 0


def started_at_by_attempt(lifecycle: pl.DataFrame) -> dict[str, datetime]:
    """Return earliest RUNNING timestamp per attempt, falling back to PENDING."""
    if lifecycle.is_empty():
        return {}
    started: dict[str, datetime] = {}
    running_rows = lifecycle.filter(pl.col("status") == StepStatus.RUNNING.value)
    if not running_rows.is_empty():
        for row in (
            running_rows.group_by("step_run_id")
            .agg(pl.col("timestamp").min().alias("ts"))
            .iter_rows(named=True)
        ):
            if row["ts"] is not None:
                started[row["step_run_id"]] = row["ts"]
    pending_rows = lifecycle.filter(pl.col("status") == StepStatus.PENDING.value)
    if not pending_rows.is_empty():
        for row in (
            pending_rows.group_by("step_run_id")
            .agg(pl.col("timestamp").min().alias("ts"))
            .iter_rows(named=True)
        ):
            if row["ts"] is not None and row["step_run_id"] not in started:
                started[row["step_run_id"]] = row["ts"]
    return started


def resolve_retained_step_number(
    committer: RetainedCommitter, pipeline_run_id: str, step_name: str
) -> int | None:
    """Resolve the highest current position with this name."""
    _require_run(pipeline_run_id)
    state = read_named_current_step(committer, pipeline_run_id, step_name)
    return state.step_number if state is not None else None


def list_retained_runs(committer: RetainedCommitter) -> pl.DataFrame:
    """Roll up retained runs from one pinned lifecycle snapshot."""
    _, rows, attempts = _read_run_history(committer)
    return _summarize_runs(rows, attempts)


def _read_run_history(
    committer: RetainedCommitter,
) -> tuple[FixedStoreView, pl.DataFrame, list[StepState]]:
    try:
        view = FixedStoreView(committer, committer.capture_snapshot())
        rows, attempts = read_step_history(view)
        return view, rows, attempts
    except (
        DeltaProtocolError,
        FileNotFoundError,
        SchemaMismatchError,
        TableNotFoundError,
    ) as exc:
        msg = "Cannot read a required Delta table for run history"
        raise StoreIntegrityError(msg) from exc


def _require_run(pipeline_run_id: str) -> None:
    if not pipeline_run_id:
        msg = "Run inspection requires an explicit pipeline run"
        raise ValueError(msg)


def _summarize_runs(rows: pl.DataFrame, states: list[StepState]) -> pl.DataFrame:
    """Roll up one captured history using its already validated current attempts."""
    schema: dict[str, DataType | DataTypeClass] = {
        "pipeline_run_id": pl.String,
        "run_name": pl.String,
        "step_count": pl.UInt32,
        "status": pl.String,
        "has_failures": pl.Boolean,
        "started_at": pl.Datetime("us", "UTC"),
        "ended_at": pl.Datetime("us", "UTC"),
    }
    if rows.is_empty():
        return pl.DataFrame(schema=schema)
    result: list[dict[str, Any]] = []
    for run_id in {state.pipeline_run_id for state in states}:
        run_states = [state for state in states if state.pipeline_run_id == run_id]
        latest_positions = latest_steps_by_position(run_states)
        latest = max(latest_positions, key=lambda state: state.timestamp)
        started_at = rows.filter(
            (pl.col("pipeline_run_id") == run_id)
            & (pl.col("status") == StepStatus.PENDING.value)
        )["timestamp"].min()
        active = any(
            state.status in {StepStatus.PENDING, StepStatus.RUNNING}
            for state in latest_positions
        )
        ended_at = (
            None if active else max(state.timestamp for state in latest_positions)
        )
        has_failures = any(
            state.status in {StepStatus.FAILED, StepStatus.PARTIAL}
            for state in latest_positions
        )
        result.append(
            {
                "pipeline_run_id": run_id,
                "run_name": next(
                    (s.run_name for s in run_states if s.run_name is not None), None
                ),
                "step_count": len({state.step_number for state in latest_positions}),
                "status": latest.status.value,
                "has_failures": has_failures,
                "started_at": started_at,
                "ended_at": ended_at,
            }
        )
    return pl.DataFrame(result, schema=schema).sort(
        ["started_at", "pipeline_run_id"],
        descending=[True, False],
        nulls_last=True,
    )
