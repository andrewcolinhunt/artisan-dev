"""Tests for StepTracker lifecycle, cache eligibility, resume, and run rollups."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import polars as pl
import pytest
from fixtures.candidate_outputs import (
    lookup_prepared_step_hit,
    prepare_scientific,
    publish_prepared_step,
)
from fixtures.retained_acceptance import commit_receipt
from fixtures.retained_results import retained_case

from artisan.errors import PersistenceIntegrityError, StoreIntegrityError
from artisan.orchestration.engine.retained_run_status import list_retained_runs
from artisan.orchestration.engine.retained_step_results import StepUnitFailure
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.schemas.enums import CachePolicy
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.orchestration.step_lifecycle import (
    CancellationAcknowledgement,
    CancellationStatus,
    StepDisposition,
    StepStatus,
)
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.storage.io.retained_store import create_retained_store


def _tracker(root: Path, pipeline_run_id: str = "run") -> RetainedStepTracker:
    committer = create_retained_store(
        str(root), str(root / "files"), fs=StorageConfig().filesystem()
    )
    return RetainedStepTracker(committer, pipeline_run_id)


def _record(
    step_run_id: str = "a" * 32, step_spec_id: str | None = None
) -> StepStartRecord:
    return StepStartRecord(
        step_run_id=step_run_id,
        step_spec_id=step_spec_id,
        step_number=0,
        step_name="op",
        operation_class="tests.Op",
        params_json="{}",
        input_refs_json="{}",
        compute_backend="local",
        compute_options_json="{}",
        output_roles_json='["data"]',
        output_types_json='{"data":"csv"}',
    )


def _result(
    status: StepStatus = StepStatus.SUCCEEDED,
    step_run_id: str = "a" * 32,
) -> StepResult:
    if status == StepStatus.SUCCEEDED:
        return StepResult(
            step_name="op",
            step_number=0,
            status=status,
            disposition=StepDisposition.EXECUTED,
            total_count=1,
            succeeded_count=1,
            failed_count=0,
            output_roles=frozenset({"data"}),
            output_types={"data": "csv"},
            step_run_id=step_run_id,
        )
    if status == StepStatus.CANCELLED:
        return StepResult(
            step_name="op",
            step_number=0,
            status=status,
            cancellation_status=CancellationStatus.CONFIRMED,
            step_run_id=step_run_id,
        )
    raise AssertionError(status)


def test_create_attempt_is_pending_and_idempotent(tmp_path: Path) -> None:
    tracker = _tracker(tmp_path)
    record = _record()
    first = tracker.create_attempt(record)
    second = tracker.create_attempt(record)
    assert first.status is StepStatus.PENDING
    assert second.state_sequence == 0
    assert pl.read_delta(str(tmp_path / "orchestration/steps")).height == 1


def test_stale_transition_fails_closed(tmp_path: Path) -> None:
    tracker = _tracker(tmp_path)
    tracker.create_attempt(_record())
    tracker.transition("a" * 32, StepStatus.PENDING, StepStatus.RUNNING)
    with pytest.raises(PersistenceIntegrityError, match="Stale"):
        tracker.transition("a" * 32, StepStatus.PENDING, StepStatus.SKIPPED)


def test_cancellation_snapshots_do_not_change_lifecycle(tmp_path: Path) -> None:
    tracker = _tracker(tmp_path)
    tracker.create_attempt(_record())
    tracker.transition("a" * 32, StepStatus.PENDING, StepStatus.RUNNING)
    requested = tracker.record_cancellation(
        "a" * 32,
        CancellationAcknowledgement(CancellationStatus.REQUESTED),
    )
    confirmed = tracker.record_cancellation(
        "a" * 32,
        CancellationAcknowledgement(CancellationStatus.CONFIRMED, "stopped"),
    )
    terminal = tracker.transition(
        "a" * 32,
        StepStatus.RUNNING,
        StepStatus.CANCELLED,
        result=_result(StepStatus.CANCELLED),
    )
    assert requested.status is StepStatus.RUNNING
    assert confirmed.cancellation_status is CancellationStatus.CONFIRMED
    assert terminal.status is StepStatus.CANCELLED
    assert terminal.state_sequence == 4


def test_conflicting_maximum_sequence_is_rejected(tmp_path: Path) -> None:
    tracker = _tracker(tmp_path)
    tracker.create_attempt(_record())
    path = str(tmp_path / "orchestration/steps")
    rows = pl.read_delta(path)
    duplicate = rows.with_columns(
        pl.lit("running").alias("status"),
        pl.lit(datetime.now(UTC)).alias("timestamp"),
    )
    pl.concat([rows, duplicate]).write_delta(path, mode="overwrite")
    tracker.committer.invalidate_handles()
    with pytest.raises(StoreIntegrityError, match="repeats a state_sequence"):
        tracker.current_state("a" * 32)


def test_reader_rejects_illegal_status_transition(tmp_path: Path) -> None:
    tracker = _tracker(tmp_path)
    tracker.create_attempt(_record())
    current = tracker.current_state("a" * 32)
    row = tracker._state_to_row(current)
    row.update(
        status="succeeded",
        state_sequence=1,
        timestamp=datetime.now(UTC),
    )
    tracker.committer.append_step_row(row)
    with pytest.raises(StoreIntegrityError, match="Invalid step transition"):
        tracker.current_state("a" * 32)


def test_reader_rejects_cleared_cancellation_status(tmp_path: Path) -> None:
    tracker = _tracker(tmp_path)
    tracker.create_attempt(_record())
    tracker.record_cancellation(
        "a" * 32,
        CancellationAcknowledgement(CancellationStatus.REQUESTED),
    )
    current = tracker.current_state("a" * 32)
    row = tracker._state_to_row(current)
    row.update(
        cancellation_status=None,
        state_sequence=2,
        timestamp=datetime.now(UTC),
    )
    tracker.committer.append_step_row(row)
    with pytest.raises(StoreIntegrityError, match="cannot be cleared"):
        tracker.current_state("a" * 32)


@pytest.mark.parametrize(
    "status", [StepStatus.SUCCEEDED, StepStatus.PARTIAL, StepStatus.FAILED]
)
def test_selected_results_preserve_status_counts_and_terminal_idempotency(
    tmp_path: Path,
    status: StepStatus,
) -> None:
    committer = _tracker(tmp_path).committer
    case = retained_case(tmp_path / "payload", kind="alias")
    results, prepared, receipts = prepare_scientific(committer, case, count=2)
    succeeded = {StepStatus.SUCCEEDED: 2, StepStatus.PARTIAL: 1, StepStatus.FAILED: 0}[
        status
    ]
    for receipt in receipts[:succeeded]:
        commit_receipt(committer, receipt)
    result = publish_prepared_step(
        results,
        prepared,
        failures={i: StepUnitFailure(error="unit failed") for i in range(succeeded, 2)},
    )
    assert result.status is status
    assert (result.succeeded_count, result.failed_count) == (succeeded, 2 - succeeded)
    state = results.tracker.current_state(prepared.step_run_id)
    assert state.to_step_result() == result
    assert state.status is status
    assert state.state_sequence == 2
    assert (
        results.tracker.transition(
            prepared.step_run_id, StepStatus.RUNNING, status, result=result
        )
        == state
    )
    rows = pl.read_delta(str(tmp_path / "orchestration/steps")).sort("state_sequence")
    assert rows["status"].to_list() == ["pending", "running", status.value]
    with pytest.raises(PersistenceIntegrityError, match="already"):
        results.tracker.transition(
            prepared.step_run_id,
            StepStatus.RUNNING,
            StepStatus.CANCELLED,
            result=_result(StepStatus.CANCELLED),
        )


def test_cache_policy_selects_newest_eligible_completed_result(tmp_path: Path) -> None:
    committer = _tracker(tmp_path).committer
    case = retained_case(tmp_path / "payload", kind="alias")
    first, prepared_first, receipts = prepare_scientific(committer, case, count=2)
    for receipt in receipts:
        commit_receipt(committer, receipt)
    publish_prepared_step(first, prepared_first)
    second, prepared_second, receipts = prepare_scientific(
        committer, case, step_run_id="b" * 32, count=2
    )
    commit_receipt(committer, receipts[0])
    publish_prepared_step(
        second, prepared_second, failures={1: StepUnitFailure(error="unit failed")}
    )
    current, prepared_current, _ = prepare_scientific(
        committer, case, step_run_id="d" * 32, count=2
    )
    strict = lookup_prepared_step_hit(
        current, prepared_current, CachePolicy.ALL_SUCCEEDED
    )
    partial = lookup_prepared_step_hit(
        current, prepared_current, CachePolicy.STEP_COMPLETED
    )
    assert strict is not None
    assert partial is not None
    assert strict.source_state.step_run_id == "a" * 32
    assert partial.source_state.step_run_id == "b" * 32
    assert partial.source_state.status is StepStatus.PARTIAL


def test_run_rollup_keeps_first_pending_time_and_active_end(tmp_path: Path) -> None:
    tracker = _tracker(tmp_path)
    tracker.create_attempt(_record())
    pending_at = tracker.current_state("a" * 32).timestamp
    row = list_retained_runs(tracker.committer).row(0, named=True)
    assert row["last_status"] == "pending"
    assert row["step_count"] == 1
    assert row["ended_at"] is None
    tracker.transition("a" * 32, StepStatus.PENDING, StepStatus.RUNNING)
    path = str(tmp_path / "orchestration/steps")
    pl.read_delta(path).with_columns(
        pl.when(pl.col("status") == "running")
        .then(pl.lit(pending_at - timedelta(days=1)))
        .otherwise(pl.col("timestamp"))
        .alias("timestamp")
    ).write_delta(path, mode="overwrite")
    tracker.committer.invalidate_handles()
    row = list_retained_runs(tracker.committer).row(0, named=True)
    assert row["started_at"] == pending_at
    assert row["last_status"] == "running"
    assert row["ended_at"] is None
