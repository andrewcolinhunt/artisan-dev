"""Retained status and names preserve lifecycle semantics without reading payloads."""

from __future__ import annotations

from pathlib import Path
from uuid import uuid4

import pytest
from fixtures.candidate_outputs import (
    external_case,
    lookup_prepared_step_hit,
    prepare_scientific,
    publish_prepared_step,
    reuse_prepared_step,
)
from fixtures.curator_steps import DynamicCurator, run_curator
from fixtures.retained_acceptance import commit_receipt
from fixtures.retained_results import retained_case

from artisan.orchestration.engine.retained_run_status import (
    resolve_retained_step_number,
    retained_run_status,
)
from artisan.orchestration.engine.retained_step_results import StepUnitFailure
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.orchestration.run_status import RunStatus, _step_status
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.enums import CachePolicy, TablePath
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.execution.store_snapshot import StoreSnapshot
from artisan.schemas.orchestration.step_lifecycle import (
    CancellationAcknowledgement,
    CancellationStatus,
    StepStatus,
)
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.storage.io.retained_commit import RetainedCommitter, ReusedUnitCommit
from artisan.storage.io.retained_store import create_retained_store
from artisan.utils.path import uri_join


@pytest.fixture
def committer(tmp_path: Path) -> RetainedCommitter:
    return create_retained_store(
        str(tmp_path / "store"),
        str(tmp_path / "files"),
        fs=StorageConfig().filesystem(),
    )


def _pending(
    tracker: RetainedStepTracker, *, owner: str, number: int, name: str
) -> StepStartRecord:
    record = StepStartRecord(
        step_run_id=owner * 32,
        step_number=number,
        step_name=name,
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


def test_empty_or_unknown_run_uses_existing_empty_response(
    committer: RetainedCommitter,
) -> None:
    empty = RunStatus(
        pipeline_run_id="unknown",
        run_name=None,
        status=None,
        has_failures=False,
        step_count=0,
        started_at=None,
        ended_at=None,
        steps=[],
    )
    assert retained_run_status(committer, "unknown") == empty
    assert resolve_retained_step_number(committer, "unknown", "missing") is None
    _pending(
        RetainedStepTracker(committer, "other"), owner="a", number=1, name="exists"
    )
    assert retained_run_status(committer, "unknown") == empty
    with pytest.raises(ValueError, match="explicit pipeline"):
        retained_run_status(committer, "")
    with pytest.raises(ValueError, match="explicit pipeline"):
        resolve_retained_step_number(committer, "", "exists")


def test_live_unknown_and_rollup_follow_authoritative_timestamps(
    committer: RetainedCommitter,
) -> None:
    tracker = RetainedStepTracker(committer, "run")
    running = _pending(tracker, owner="a", number=20, name="running")
    first_time = tracker.current_state(running.step_run_id).timestamp.isoformat()
    tracker.transition(running.step_run_id, StepStatus.PENDING, StepStatus.RUNNING)
    for status in (CancellationStatus.REQUESTED, CancellationStatus.UNKNOWN):
        tracker.record_cancellation(
            running.step_run_id, CancellationAcknowledgement(status)
        )
    pending = _pending(tracker, owner="b", number=1, name="pending")
    result = retained_run_status(committer, "run")
    assert result.status == StepStatus.PENDING
    assert result.has_failures is False
    assert result.step_count == 2
    assert result.started_at == first_time
    assert result.ended_at is None
    assert [step.status for step in result.steps] == [
        StepStatus.PENDING,
        StepStatus.RUNNING,
    ]
    assert all(step.produced == "-" for step in result.steps)
    assert all(
        step.elapsed_seconds is not None
        and step.elapsed_seconds >= 0.0
        and step.duration.endswith("s")
        for step in result.steps
    )
    assert (
        tracker.current_state(running.step_run_id).cancellation_status
        == CancellationStatus.UNKNOWN
    )
    tracker.skip_pending(pending.step_run_id)
    tracker.transition(
        running.step_run_id,
        StepStatus.RUNNING,
        StepStatus.FAILED,
        result=StepResult(
            step_run_id=running.step_run_id,
            step_number=20,
            step_name="running",
            status=StepStatus.FAILED,
            cancellation_status=CancellationStatus.UNKNOWN,
            error="cleanup remains unknown",
        ),
    )
    terminal = retained_run_status(committer, "run")
    assert terminal.status == StepStatus.FAILED
    assert terminal.has_failures is True
    assert (
        terminal.ended_at
        == tracker.current_state(running.step_run_id).timestamp.isoformat()
    )
    assert terminal.started_at == first_time


def test_names_follow_highest_current_position_within_the_run(
    committer: RetainedCommitter,
) -> None:
    tracker = RetainedStepTracker(committer, "run")
    _pending(tracker, owner="a", number=3, name="same")
    _pending(tracker, owner="b", number=1, name="same")
    assert resolve_retained_step_number(committer, "run", "same") == 3
    _pending(tracker, owner="c", number=3, name="renamed")
    assert resolve_retained_step_number(committer, "run", "renamed") == 3
    other = RetainedStepTracker(committer, "other")
    _pending(other, owner="d", number=8, name="same")
    _pending(other, owner="e", number=9, name="other-name")
    assert resolve_retained_step_number(committer, "run", "same") == 1
    assert resolve_retained_step_number(committer, "run", "other-name") is None
    assert [step.step_name for step in retained_run_status(committer, "run").steps] == [
        "same",
        "renamed",
    ]


@pytest.mark.parametrize("mode", ["direct", "unit", "whole_partial"])
def test_scientific_reuse_counts_unique_current_exports_and_formats_duration(
    committer: RetainedCommitter, tmp_path: Path, mode: str
) -> None:
    case = retained_case(tmp_path, kind="alias")
    count = 2 if mode == "whole_partial" else 1
    results, prepared, receipts = prepare_scientific(committer, case, count=count)
    commit_receipt(committer, receipts[0])
    publish_prepared_step(
        results,
        prepared,
        failures={1: StepUnitFailure(error="tool failed")} if count == 2 else {},
        duration_seconds=1.26,
    )
    if mode != "direct":
        current, selected, _ = prepare_scientific(
            committer, case, step_run_id="b" * 32, count=count
        )
        if mode == "unit":
            attempt = selected.assignments[0].attempt
            unit = selected.units[0]
            committer.commit_reused_batch(
                [
                    ReusedUnitCommit(
                        unit_id=uuid4().hex,
                        pipeline_run_id=selected.pipeline_run_id,
                        step_run_id=selected.step_run_id,
                        step_number=selected.step_number,
                        unit_index=0,
                        match_key=attempt.match_key,
                        recipe_digest=attempt.recipe_digest,
                        software_digest=attempt.software_digest,
                        software_cacheable=attempt.software_cacheable,
                        source_unit_id=receipts[0].delivery.delivery_id,
                        target_boundary=unit.boundary,
                        assignment_id=attempt.assignment.assignment_id,
                        input_roles=tuple(
                            g.role for g in unit.boundary.boundary_inputs
                        ),
                        output_roles=tuple(
                            item.role for item in selected.recipe.outputs
                        ),
                    )
                ]
            )
            publish_prepared_step(current, selected, duration_seconds=2.34)
        else:
            hit = lookup_prepared_step_hit(
                current, selected, CachePolicy.STEP_COMPLETED
            )
            assert hit is not None
            reuse_prepared_step(current, selected, hit, duration_seconds=2.34)
    status = retained_run_status(committer, "synthetic-pipeline")
    assert status.step_count == 1
    assert status.status == (StepStatus.PARTIAL if count == 2 else StepStatus.SUCCEEDED)
    assert status.has_failures is (count == 2)
    assert status.steps[0].produced == "1 csv"
    assert status.steps[0].duration == ("1.3s" if mode == "direct" else "2.3s")
    assert status.ended_at is not None
    assert resolve_retained_step_number(committer, "synthetic-pipeline", "produce") == 7


@pytest.mark.parametrize("empty", [False, True])
def test_curator_reuse_counts_current_steps_without_payload_hydration(
    committer: RetainedCommitter, empty: bool
) -> None:
    params = {"empty": empty}
    run_curator(committer, DynamicCurator, params=params)
    run_curator(
        committer, DynamicCurator, params=params, step_number=9, skip_cache=False
    )
    committer.fs.rm(
        uri_join(committer.delta_root, ArtifactTypeDef.get_table_path("csv")),
        recursive=True,
    )
    committer.invalidate_handles()
    result = retained_run_status(committer, "synthetic-pipeline")
    assert [step.step_number for step in result.steps] == [8, 9]
    assert [step.produced for step in result.steps] == (
        ["-", "-"] if empty else ["1 csv", "1 csv"]
    )
    assert result.status == StepStatus.SUCCEEDED
    assert result.ended_at is not None


def test_missing_carrier_does_not_hide_metadata_status(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    results, prepared, receipts = prepare_scientific(committer, external_case(tmp_path))
    commit_receipt(committer, receipts[0])
    publish_prepared_step(results, prepared)
    expected = retained_run_status(committer, "synthetic-pipeline")
    carrier = committer.scan_table(TablePath.ARTIFACT_LOCATIONS).collect()["uri"][0]
    committer.fs.rm(carrier)
    assert retained_run_status(committer, "synthetic-pipeline") == expected


def test_selected_running_step_remains_running_without_recovery(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    results, prepared, receipts = prepare_scientific(
        committer, retained_case(tmp_path, kind="alias")
    )
    commit_receipt(committer, receipts[0])
    result = retained_run_status(committer, "synthetic-pipeline")
    assert result.status == result.steps[0].status == StepStatus.RUNNING
    assert result.ended_at is None
    assert result.steps[0].produced == "-"
    assert (
        results.tracker.current_state(prepared.step_run_id).status == StepStatus.RUNNING
    )


def test_shared_formatter_keeps_count_ordering_and_filter_rules(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    results, prepared, receipts = prepare_scientific(
        committer, retained_case(tmp_path, kind="alias")
    )
    commit_receipt(committer, receipts[0])
    publish_prepared_step(results, prepared)
    state = results.tracker.current_state(prepared.step_run_id)
    assert _step_status(state, {"metric": 2, "csv": 1}).produced == "1 csv, 2 metric"
    filtered = state.model_copy(
        update={"operation_class": "Filter", "succeeded_count": 3}
    )
    assert _step_status(filtered, {"csv": 1}).produced == "1 csv"
    assert (
        retained_run_status(committer, "synthetic-pipeline").steps[0].produced
        == "1 csv"
    )


def test_pending_insertion_does_not_splice_lifecycle_counts_and_rollup(
    committer: RetainedCommitter, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    results, prepared, receipts = prepare_scientific(
        committer, retained_case(tmp_path, kind="alias")
    )
    commit_receipt(committer, receipts[0])
    publish_prepared_step(results, prepared)
    capture = committer.capture_snapshot
    inserted = False

    def insert_after_capture() -> StoreSnapshot:
        nonlocal inserted
        snapshot = capture()
        if not inserted:
            inserted = True
            _pending(results.tracker, owner="b", number=7, name="queued_retry")
        return snapshot

    monkeypatch.setattr(committer, "capture_snapshot", insert_after_capture)
    captured = retained_run_status(committer, "synthetic-pipeline")
    assert inserted
    assert captured.status == captured.steps[0].status == StepStatus.SUCCEEDED
    assert captured.steps[0].step_name == "produce"
    assert captured.steps[0].produced == "1 csv"
    assert captured.ended_at is not None
    current = retained_run_status(committer, "synthetic-pipeline")
    assert current.status == current.steps[0].status == StepStatus.PENDING
    assert current.steps[0].step_name == "queued_retry"
    assert current.steps[0].produced == "-"
    assert current.ended_at is None


def test_run_status_surfaces_skip_reason(committer: RetainedCommitter) -> None:
    tracker = RetainedStepTracker(committer, "run-skip")
    skipped = _pending(tracker, owner="a", number=0, name="empty_step")
    tracker.skip_pending(skipped.step_run_id, skip_reason="empty_inputs")
    pending = _pending(tracker, owner="b", number=1, name="waiting_step")
    del pending

    status = retained_run_status(committer, "run-skip")
    assert status.steps[0].status == StepStatus.SKIPPED
    assert status.steps[0].skip_reason == "empty_inputs"
    assert status.steps[1].skip_reason is None
    dumped = status.model_dump(mode="json")
    assert dumped["steps"][0]["skip_reason"] == "empty_inputs"
    assert dumped["steps"][1]["skip_reason"] is None
