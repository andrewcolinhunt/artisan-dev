"""Read current retained lifecycle and names without payload hydration or recovery."""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from datetime import UTC, datetime
from functools import partial
from typing import TYPE_CHECKING, Any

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
from artisan.orchestration.engine.retained_step_tracker import read_step_admission_for
from artisan.orchestration.run_status import (
    RunStatus,
    RunStepStatus,
    _iso,
    _step_status,
)
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.progress import ActiveUnitProgress
from artisan.schemas.execution.step_admission import ADMISSION_DIGEST
from artisan.schemas.orchestration.step_lifecycle import StepDisposition, StepStatus
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage.core.curator_evidence import read_required_curator_result_evidence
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
from artisan.storage.io.step_result_plan import (
    CurrentStepUnits,
    StepResultPlan,
    WholeStepReuse,
)
from artisan.storage.io.terminal_plan import selected_terminal_plan

if TYPE_CHECKING:
    from artisan.storage.io.retained_read import RetainedReadSnapshot


def retained_run_status(
    committer: RetainedCommitter, pipeline_run_id: str
) -> RunStatus:
    """Preserve current status, timing and summaries using metadata-only counts.

    The existing lifecycle reader owns rollup and attempt selection. Pending and
    running attempts remain visible, including unresolved cancellation. Inspection
    neither recovers a selected plan nor establishes artifact availability.
    """
    _require_run(pipeline_run_id)
    with _read_run_history(committer) as (snapshot, lifecycle, attempts):
        states = select_current_steps(attempts, pipeline_run_id)
        if not states:
            return RunStatus(
                pipeline_run_id=pipeline_run_id,
                last_status=None,
                step_count=0,
                started_at=None,
                ended_at=None,
                steps=[],
            )
        counts: dict[int, Counter[str]] = {}
        for reference in _references_for_states(
            snapshot, states, pipeline_run_id=pipeline_run_id
        ):
            assert reference.current_step_number is not None
            counts.setdefault(reference.current_step_number, Counter())[
                reference.artifact_type
            ] += 1
        rollup = _summarize_runs(lifecycle, attempts).filter(
            pl.col("pipeline_run_id") == pipeline_run_id
        )
        row = rollup.row(0, named=True)
        steps = build_retained_step_statuses(
            committer, snapshot, lifecycle, states, counts
        )
        return RunStatus(
            pipeline_run_id=pipeline_run_id,
            last_status=row["last_status"],
            step_count=int(row["step_count"]),
            started_at=_iso(row["started_at"]),
            ended_at=_iso(row["ended_at"]),
            steps=steps,
        )


def build_retained_step_statuses(
    committer: RetainedCommitter,
    snapshot: RetainedReadSnapshot,
    lifecycle: pl.DataFrame,
    states: list[StepState],
    counts: Mapping[int, Mapping[str, int]],
) -> list[RunStepStatus]:
    """Assemble Layer A counts, timing, ownership resolution, and Layer B progress."""
    if not states:
        return []
    now_utc = datetime.now(UTC)
    started_at_by_attempt = _started_at_by_attempt(lifecycle)
    resolutions = read_all_ownership_resolutions(committer.delta_root, committer.fs)
    summaries: list[RunStepStatus] = []
    for state in states:
        started_at = started_at_by_attempt.get(state.step_run_id) or state.timestamp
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
            if ADMISSION_DIGEST in state.metadata:
                admission = read_step_admission_for(committer, state)
                assignments = tuple(
                    item.attempt.assignment for item in admission.assignments
                )
                unit_states = committer.journal.states(assignments, use_watermark=True)
                total_units = len(assignments)
                accepted_units = 0
                reused_units = 0
                failed_units = 0
                unsettled: set[int] = set()
                for ref in admission.assignments:
                    unit_state = unit_states[ref.attempt.assignment]
                    if unit_state is not None and unit_state.winner is not None:
                        accepted_units += 1
                    elif unit_state is not None and unit_state.reuse is not None:
                        reused_units += 1
                    elif unit_state is not None and unit_state.cancelled:
                        failed_units += 1
                    else:
                        unsettled.add(ref.attempt.assignment.unit_index)
                running_units = (
                    total_units - accepted_units - reused_units - failed_units
                )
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
                _terminal_unit_counts(snapshot, state)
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
    snapshot: RetainedReadSnapshot, state: StepState
) -> tuple[int | None, int | None, int | None, int | None, int | None]:
    plan = selected_terminal_plan(snapshot, state.step_run_id)
    if isinstance(plan, StepResultPlan):
        if isinstance(plan.selection, WholeStepReuse):
            total = (
                state.total_count
                if state.total_count is not None
                else len(plan.decision_admissions)
            )
            reused = state.succeeded_count or 0
            failed = state.failed_count or 0
            return total, 0, reused, failed, 0
        assert isinstance(plan.selection, CurrentStepUnits)
        units = plan.selection.units
        total = len(units)
        reused = sum(1 for u in units if u.receipt is not None and u.reused)
        accepted = sum(1 for u in units if u.receipt is not None and not u.reused)
        failed = sum(1 for u in units if u.receipt is None)
        return total, accepted, reused, failed, 0
    if state.total_count is not None:
        succeeded = state.succeeded_count or 0
        is_cache_hit = state.disposition == StepDisposition.CACHE_HIT
        return (
            state.total_count,
            0 if is_cache_hit else succeeded,
            succeeded if is_cache_hit else 0,
            state.failed_count or 0,
            0,
        )
    return None, None, None, None, None


def _started_at_by_attempt(lifecycle: pl.DataFrame) -> dict[str, datetime]:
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
    with committer._read_snapshot() as snapshot:
        state = read_named_current_step(snapshot, pipeline_run_id, step_name)
        return state.step_number if state is not None else None


def list_retained_runs(committer: RetainedCommitter) -> pl.DataFrame:
    """Roll up retained runs from one validated lifecycle snapshot.

    Preserve the existing history columns, timestamps and newest-started ordering.
    Reading never hydrates artifacts, recovers selections or infers worker closure.
    """
    with _read_run_history(committer) as (_, rows, attempts):
        return _summarize_runs(rows, attempts)


@contextmanager
def _read_run_history(
    committer: RetainedCommitter,
) -> Iterator[tuple[RetainedReadSnapshot, pl.DataFrame, list[StepState]]]:
    try:
        with committer._read_snapshot() as snapshot:
            snapshot.snapshot(TablePath.STEPS.value)
            rows, attempts = read_step_history(
                snapshot,
                curator_evidence=partial(
                    read_required_curator_result_evidence, snapshot
                ),
            )
            yield snapshot, rows, attempts
    except (
        DeltaProtocolError,
        FileNotFoundError,
        SchemaMismatchError,
        TableNotFoundError,
    ) as exc:
        msg = "Cannot read a required Delta table or its proof for run history"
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
        "last_status": pl.String,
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
        result.append(
            {
                "pipeline_run_id": run_id,
                "run_name": next(
                    (s.run_name for s in run_states if s.run_name is not None), None
                ),
                "step_count": len({state.step_number for state in latest_positions}),
                "last_status": latest.status.value,
                "started_at": started_at,
                "ended_at": ended_at,
            }
        )
    return pl.DataFrame(result, schema=schema).sort("started_at", descending=True)
