"""Retained history shares existing lifecycle rules and one fresh snapshot."""

from __future__ import annotations

import shutil
from pathlib import Path

import polars as pl
import pytest
from fixtures.candidate_outputs import (
    external_case,
    prepare_scientific,
    publish_prepared_step,
)
from fixtures.curator_steps import DynamicCurator, run_curator
from fixtures.retained_acceptance import commit_receipt
from fixtures.retained_results import retained_case

from artisan.errors import StoreIntegrityError
from artisan.orchestration import list_runs
from artisan.orchestration.engine.retained_run_status import (
    list_retained_runs,
    resolve_retained_step_number,
    retained_run_status,
)
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.orchestration.run_status import run_status
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.execution.store_snapshot import StoreSnapshot
from artisan.schemas.orchestration.step_lifecycle import (
    CancellationAcknowledgement,
    CancellationStatus,
    StepStatus,
)
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_store import (
    create_retained_store,
    open_configured_store,
)
from artisan.utils.path import uri_join


@pytest.fixture
def committer(tmp_path: Path) -> RetainedCommitter:
    return create_retained_store(
        str(tmp_path / "store"),
        str(tmp_path / "files"),
        fs=StorageConfig().filesystem(),
    )


def _pending(
    tracker: RetainedStepTracker, owner: str, *, number: int = 1
) -> StepStartRecord:
    record = StepStartRecord(
        step_run_id=owner * 32,
        step_number=number,
        step_name=f"step-{owner}",
        operation_class="synthetic.Operation",
        params_json="{}",
        input_refs_json="{}",
        compute_backend="local",
        compute_options_json="{}",
        output_roles_json="[]",
        output_types_json="{}",
    )
    tracker.create_attempt(record)
    return record


def test_empty_history_preserves_existing_columns_and_dtypes(
    committer: RetainedCommitter,
) -> None:
    history = list_retained_runs(committer)
    assert history.is_empty()
    assert history.schema == {
        "pipeline_run_id": pl.String,
        "run_name": pl.String,
        "step_count": pl.UInt32,
        "status": pl.String,
        "has_failures": pl.Boolean,
        "started_at": pl.Datetime("us", "UTC"),
        "ended_at": pl.Datetime("us", "UTC"),
    }


@pytest.mark.parametrize("malformed", [False, True])
def test_history_and_full_open_validate_their_required_tables(
    committer: RetainedCommitter, malformed: bool
) -> None:
    root = committer.delta_root
    path = Path(root, TablePath.ARTIFACT_INDEX.value)
    shutil.rmtree(path)
    if malformed:
        pl.DataFrame(schema={"wrong": pl.String}).write_delta(path)

    assert list_runs(root).is_empty()
    assert run_status(root, "unknown").steps == []
    with pytest.raises(StoreIntegrityError, match=path.name):
        open_configured_store(root)
    assert path.exists() == malformed


def test_public_run_history_rejects_malformed_steps_table(
    committer: RetainedCommitter,
) -> None:
    root = committer.delta_root
    path = Path(root, TablePath.STEPS.value)
    shutil.rmtree(path)
    pl.DataFrame(schema={"wrong": pl.String}).write_delta(path)

    with pytest.raises(StoreIntegrityError, match="unexpected schema"):
        list_runs(root)
    with pytest.raises(StoreIntegrityError, match="unexpected schema"):
        run_status(root, "run")


def test_history_keeps_latest_positions_start_times_and_unknown_ownership(
    committer: RetainedCommitter,
) -> None:
    first = RetainedStepTracker(committer, "first")
    initial = _pending(first, "a")
    started = first.current_state(initial.step_run_id).timestamp
    first.skip_pending(initial.step_run_id)
    replacement = _pending(first, "b")
    first.transition(replacement.step_run_id, StepStatus.PENDING, StepStatus.RUNNING)
    for status in (CancellationStatus.REQUESTED, CancellationStatus.UNKNOWN):
        first.record_cancellation(
            replacement.step_run_id,
            CancellationAcknowledgement(status),
        )
    second = RetainedStepTracker(committer, "second")
    later = _pending(second, "c")
    second.skip_pending(later.step_run_id)
    history = list_retained_runs(committer)
    assert history["pipeline_run_id"].to_list() == ["second", "first"]
    assert history["step_count"].to_list() == [1, 1]
    assert history["status"].to_list() == ["skipped", "running"]
    assert history["has_failures"].to_list() == [False, False]
    assert history["started_at"][1] == started
    assert history["ended_at"][1] is None
    assert history["ended_at"][0] == second.current_state(later.step_run_id).timestamp
    assert first.current_state(replacement.step_run_id).cancellation_status == (
        CancellationStatus.UNKNOWN
    )


def test_equal_timestamps_preserve_distinct_logical_positions(
    committer: RetainedCommitter,
) -> None:
    tracker = RetainedStepTracker(committer, "run")
    first = _pending(tracker, "a", number=2)
    _pending(tracker, "b", number=1)
    timestamp = tracker.current_state(first.step_run_id).timestamp
    path = uri_join(committer.delta_root, TablePath.STEPS.value)
    pl.read_delta(path).with_columns(pl.lit(timestamp).alias("timestamp")).write_delta(
        path, mode="overwrite"
    )
    committer.invalidate_handles()
    history = list_retained_runs(committer)
    assert history["step_count"].to_list() == [2]
    assert history["started_at"][0] == timestamp
    assert history["ended_at"][0] is None
    assert [step.step_name for step in retained_run_status(committer, "run").steps] == [
        "step-b",
        "step-a",
    ]


def test_completed_history_ignores_missing_carriers(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    scientific, admitted, receipts = prepare_scientific(
        committer, external_case(tmp_path)
    )
    commit_receipt(committer, receipts[0])
    publish_prepared_step(scientific, admitted)
    run_curator(committer, DynamicCurator)
    run_curator(committer, DynamicCurator, step_number=9, skip_cache=False)

    expected = list_runs(committer.delta_root)
    assert expected["step_count"].to_list() == [3]
    assert expected["status"].to_list() == ["succeeded"]
    assert expected["has_failures"].to_list() == [False]
    assert expected["ended_at"][0] is not None
    carrier = committer.scan_table(TablePath.ARTIFACT_LOCATIONS).collect()["uri"][0]
    committer.fs.rm(carrier)
    assert list_runs(committer.delta_root).equals(expected)


@pytest.mark.parametrize("query", ["history", "status"])
def test_each_query_uses_one_snapshot_and_next_call_is_fresh(
    committer: RetainedCommitter,
    monkeypatch: pytest.MonkeyPatch,
    query: str,
) -> None:
    run_curator(committer, DynamicCurator)
    calls = 0
    capture = committer.capture_snapshot

    def counted() -> StoreSnapshot:
        nonlocal calls
        calls += 1
        return capture()

    def inspect() -> object:
        if query == "history":
            return list_retained_runs(committer)
        return retained_run_status(committer, "synthetic-pipeline")

    monkeypatch.setattr(committer, "capture_snapshot", counted)
    inspect()
    assert calls == 1
    inspect()
    assert calls == 2


def test_captured_lifecycle_does_not_splice_a_new_attempt(
    committer: RetainedCommitter, monkeypatch: pytest.MonkeyPatch
) -> None:
    tracker = RetainedStepTracker(committer, "run")
    first = _pending(tracker, "a")
    tracker.skip_pending(first.step_run_id)
    capture = committer.capture_snapshot
    inserted = False

    def capture_then_submit() -> StoreSnapshot:
        nonlocal inserted
        snapshot = capture()
        if not inserted:
            inserted = True
            _pending(tracker, "b")
        return snapshot

    monkeypatch.setattr(committer, "capture_snapshot", capture_then_submit)
    old = list_retained_runs(committer)
    current = list_retained_runs(committer)
    assert inserted
    assert old["status"].to_list() == ["skipped"]
    assert old["ended_at"][0] is not None
    assert current["status"].to_list() == ["pending"]
    assert current["ended_at"][0] is None
    assert resolve_retained_step_number(committer, "run", "step-b") == 1
    assert resolve_retained_step_number(committer, "run", "step-a") is None


def test_public_inspection_refreshes_retry_membership_and_keeps_protected_origins(
    committer: RetainedCommitter,
    tmp_path: Path,
) -> None:
    from artisan.orchestration.run_status import resolve_step_number
    from artisan.storage.core.artifact_query import query_artifacts

    case = retained_case(tmp_path, kind="alias")
    results, prepared, receipts = prepare_scientific(committer, case)
    commit_receipt(committer, receipts[0])
    publish_prepared_step(results, prepared)
    root = committer.delta_root
    run_id = "synthetic-pipeline"
    assert list_runs(root)["pipeline_run_id"].to_list() == [run_id]
    assert run_status(root, run_id).status == StepStatus.SUCCEEDED
    name = results.tracker.current_state(prepared.step_run_id).step_name
    assert resolve_step_number(root, run_id, name) == 7
    selected = query_artifacts(root, pipeline_run_id=run_id)
    assert len(selected) == 1
    assert selected[0].current_step_number == 7
    assert selected[0].origin_step_number == 1
    global_before = query_artifacts(root)
    assert global_before
    assert all(item.current_step_number is None for item in global_before)

    previous = results.tracker.current_state(prepared.step_run_id)
    retry = StepStartRecord(
        step_run_id="b" * 32,
        step_number=7,
        step_name=name,
        operation_class=previous.operation_class,
        params_json=previous.params_json,
        input_refs_json=previous.input_refs_json,
        compute_backend=previous.compute_backend,
        compute_options_json=previous.compute_options_json,
        output_roles_json='["data"]',
        output_types_json='{"data": "csv"}',
    )
    results.tracker.create_attempt(retry)
    assert run_status(root, run_id).status == StepStatus.PENDING
    assert list_runs(root)["step_count"].to_list() == [1]
    assert query_artifacts(root, pipeline_run_id=run_id) == []
    assert query_artifacts(root) == global_before
    assert query_artifacts(root, pipeline_run_id="unknown") == []
