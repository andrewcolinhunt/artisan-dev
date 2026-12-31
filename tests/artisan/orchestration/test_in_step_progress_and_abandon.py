"""Unit tests for Layer A run status, watermark performance, CLI, and abandonment checks."""

from __future__ import annotations

import json
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from fixtures.retained_acceptance import boundary_projection, commit_receipt
from fixtures.retained_inspection import (
    _case,
    commit_inspection_attempt,
    inspection_store,
)
from fsspec.implementations.local import LocalFileSystem

from artisan import cli
from artisan.errors import StoreIntegrityError
from artisan.execution.recording.dispatch_receipts import write_dispatch_receipt
from artisan.execution.recording.progress_diagnostics import write_unit_progress
from artisan.modal import inspect as modal_inspect
from artisan.orchestration import (
    AbandonStepResult,
    ActiveUnitProgress,
    RunStatus,
    RunStepStatus,
    abandon_unfinished_step,
    run_status,
)
from artisan.orchestration.engine.publication_runs import publication_run_status
from artisan.orchestration.engine.retained_run_status import retained_run_status
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.schemas import CSVArtifact
from artisan.schemas.execution.assignment import (
    AssignmentAttempt,
    AssignmentIdentity,
    DeliveryIdentity,
    SuccessfulDelivery,
)
from artisan.schemas.execution.dispatch_receipt import DispatchReceipt
from artisan.schemas.orchestration.step_lifecycle import (
    CancellationAcknowledgement,
    CancellationStatus,
    StepStatus,
)
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.storage import ArtifactStore, export_publication
from artisan.storage.cache.retained_identity import with_match_key
from artisan.storage.core.execution_source import (
    read_execution_source,
    reconstruct_unit_input_boundary,
)
from artisan.storage.io.retained_commit import FailedUnitCommit, ReusedUnitCommit
from artisan.storage.io.retained_seal import stage_retained_result
from artisan.visualization import inspect_pipeline


def _seed_running_multi_unit_step(
    tmp_path: Path,
    *,
    num_units: int = 8,
    accepted_indices: tuple[int, ...] = (0, 1),
    reused_indices: tuple[int, ...] = (2,),
    fenced_indices: tuple[int, ...] = (3,),
    dispatched_indices: tuple[int, ...] = (4, 5),
    progress_indices: tuple[int, ...] = (4, 5, 6, 7),
    run_id: str = "run-layer-a",
) -> tuple[Path, Path, str]:
    root = tmp_path / "delta"
    staging = tmp_path / "staging"
    committer = inspection_store(root)
    fs = LocalFileSystem()

    source_artifact = CSVArtifact.draft(b"v\n1\n", "source.csv", 0).finalize()
    _, source_exec_id = commit_inspection_attempt(
        root,
        run_id="prior-run",
        number=0,
        name="source_op",
        outputs={"data": [source_artifact]},
        committer=committer,
    )
    assert source_exec_id is not None
    source_unit = read_execution_source(committer, source_exec_id)
    assert source_unit is not None
    recipe = source_unit.recipe
    boundary = reconstruct_unit_input_boundary(committer, source_unit)

    step_run_id = uuid4().hex
    tracker = RetainedStepTracker(committer, run_id)
    tracker.create_attempt(
        StepStartRecord(
            step_run_id=step_run_id,
            step_number=0,
            step_name="multi_unit_op",
            operation_class=f"{recipe.definition.module}.{recipe.definition.qualname}",
            params_json=recipe.params_json,
            input_refs_json="{}",
            compute_backend="local",
            compute_options_json="{}",
            output_roles_json=json.dumps(sorted(item.role for item in recipe.outputs)),
            output_types_json=json.dumps(
                {item.role: item.artifact_type for item in recipe.outputs}
            ),
        )
    )
    tracker.start_running(
        step_run_id,
        recipe=recipe,
        software_digest=source_unit.software_digest,
        total_units=num_units,
    )
    attempts = [
        with_match_key(
            AssignmentAttempt(
                assignment=AssignmentIdentity(step_run_id=step_run_id, unit_index=idx),
                attempt=0,
                generation=0,
                recipe_digest=recipe.digest,
                software_digest=source_unit.software_digest,
                input_context_digest=boundary.input_context_digest,
            ),
            recipe,
            boundary,
        )
        for idx in range(num_units)
    ]

    for index in accepted_indices:
        art = CSVArtifact.draft(f"v\n{index}\n".encode(), f"u{index}.csv", 0).finalize()
        unit_case = _case({"data": [art]}, {})
        receipt = stage_retained_result(
            str(staging),
            SuccessfulDelivery(
                delivery=DeliveryIdentity.new(attempts[index]),
                computation_complete=True,
                cleanup_complete=True,
                read_beyond_inputs=False,
            ),
            unit_case.projection,
            unit_case.artifacts,
            pipeline_run_id=run_id,
            step_number=0,
            fs=committer.fs,
            artifact_fs=committer.fs,
        )
        commit_receipt(committer, receipt)

    if reused_indices:
        committer.commit_reused_batch(
            [
                ReusedUnitCommit(
                    unit_id=uuid4().hex,
                    pipeline_run_id=run_id,
                    step_run_id=step_run_id,
                    step_number=0,
                    unit_index=index,
                    match_key=attempts[index].match_key,
                    recipe_digest=recipe.digest,
                    software_digest=source_unit.software_digest,
                    software_cacheable=True,
                    source_unit_id=source_unit.unit_id,
                    target_boundary=boundary,
                    assignment_id=attempts[index].assignment.assignment_id,
                    input_roles=source_unit.input_roles,
                    output_roles=source_unit.output_roles,
                )
                for index in reused_indices
            ]
        )

    if fenced_indices:
        committer.commit_failed_or_cancelled_units(
            [
                FailedUnitCommit(
                    unit_id=uuid4().hex,
                    pipeline_run_id=run_id,
                    step_run_id=step_run_id,
                    step_number=0,
                    unit_index=index,
                    status="failed",
                    match_key=attempts[index].match_key,
                    recipe_digest=recipe.digest,
                    software_digest=source_unit.software_digest,
                    software_cacheable=True,
                    read_beyond_inputs=False,
                    input_roles=(),
                    output_roles=(),
                    error="test cancellation",
                )
                for index in fenced_indices
            ]
        )

    now = datetime.now(UTC)
    for index in dispatched_indices:
        write_dispatch_receipt(
            DispatchReceipt(
                pipeline_run_id=run_id,
                step_run_id=step_run_id,
                step_number=0,
                unit_index=index,
                assignment_id=attempts[index].assignment.assignment_id,
                attempt=0,
                generation=0,
                driver_pid=12345,
                submitted_at=now,
                provider="local",
                ownership_state="pending",
            ),
            delta_root=str(root),
            fs=fs,
        )

    for index in progress_indices:
        write_unit_progress(
            str(root),
            step_run_id,
            index,
            json.dumps(
                {
                    "schema_version": 1,
                    "sequence": 2,
                    "updated_at": (now - timedelta(seconds=2))
                    .isoformat()
                    .replace("+00:00", "Z"),
                    "phase": "checkpoint",
                    "current": index * 10,
                    "total": 100,
                    "unit": "step",
                }
            ).encode(),
            fs=fs,
        )
    committer.close()
    return root, staging, step_run_id


def test_layer_a_running_multi_unit_progress_and_surfaces(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    root, _staging, step_run_id = _seed_running_multi_unit_step(
        tmp_path,
        num_units=10,
        accepted_indices=(0, 1),
        reused_indices=(2,),
        fenced_indices=(3,),
        dispatched_indices=(4, 5),
        progress_indices=(4, 5, 6, 7, 8, 9),
    )

    status = run_status(str(root), "run-layer-a")
    assert isinstance(status, RunStatus)
    assert len(status.steps) == 1
    step = status.steps[0]
    assert isinstance(step, RunStepStatus)
    assert step.step_run_id == step_run_id
    assert step.status == StepStatus.RUNNING
    assert step.total_units == 10
    assert step.accepted_units == 2
    assert step.reused_units == 1
    assert step.failed_units == 1
    assert step.running_units == 6
    assert step.dispatched_units == 2
    assert step.started_at is not None
    assert step.elapsed_seconds is not None
    assert step.elapsed_seconds >= 0.0
    assert step.duration.endswith("s")
    assert len(step.active_progress) == 5
    assert all(isinstance(p, ActiveUnitProgress) for p in step.active_progress)
    assert step.active_progress_omitted == 1
    assert [p.unit_index for p in step.active_progress] == [4, 5, 6, 7, 8]

    df = inspect_pipeline(str(root), pipeline_run_id="run-layer-a")
    assert df.columns == [
        "step",
        "operation",
        "status",
        "progress",
        "produced",
        "duration",
        "error",
    ]
    row = df.row(0, named=True)
    assert row["status"] == "running"
    assert "3/10 units" in row["progress"]
    assert "1 reused" in row["progress"]
    assert "1 failed" in row["progress"]
    assert "checkpoint 40/100" in row["progress"]
    assert row["duration"].endswith("s")

    rc = cli.main(
        ["status", "--delta-root", str(root), "--run", "run-layer-a", "--json"]
    )
    assert rc == 0
    cli_out = json.loads(capsys.readouterr().out)
    assert cli_out["steps"][0]["total_units"] == 10
    assert cli_out["steps"][0]["accepted_units"] == 2
    assert cli_out["steps"][0]["active_progress_omitted"] == 1


def test_layer_a_watermark_performance_on_large_running_step(tmp_path: Path) -> None:
    """Verify polling remains fast on a 1,000-unit running step."""
    root = tmp_path / "delta"
    committer = inspection_store(root)
    try:
        case = _case({"output": ()}, {})
        recipe = case.recipe
        boundary = boundary_projection(case)
        step_run_id = uuid4().hex
        tracker = RetainedStepTracker(committer, "run-1000")
        tracker.create_attempt(
            StepStartRecord(
                step_run_id=step_run_id,
                step_number=0,
                step_name="large_step",
                operation_class=f"{recipe.definition.module}.{recipe.definition.qualname}",
                params_json=recipe.params_json,
                input_refs_json="{}",
                compute_backend="local",
                compute_options_json="{}",
                output_roles_json=json.dumps(
                    sorted(item.role for item in recipe.outputs)
                ),
                output_types_json=json.dumps(
                    {item.role: item.artifact_type for item in recipe.outputs}
                ),
            )
        )
        tracker.start_running(
            step_run_id,
            recipe=recipe,
            software_digest="c" * 64,
            total_units=1000,
        )
        committer.commit_failed_or_cancelled_units(
            [
                FailedUnitCommit(
                    unit_id=uuid4().hex,
                    pipeline_run_id="run-1000",
                    step_run_id=step_run_id,
                    step_number=0,
                    unit_index=idx,
                    status="failed",
                    match_key=None,
                    recipe_digest=recipe.digest,
                    software_digest="c" * 64,
                    software_cacheable=True,
                    read_beyond_inputs=False,
                    input_roles=tuple(g.role for g in boundary.boundary_inputs),
                    output_roles=(),
                    error="test cancellation",
                )
                for idx in range(250)
            ]
        )

        first = retained_run_status(committer, "run-1000")
        assert first.steps[0].total_units == 1000
        assert first.steps[0].failed_units == 250
        assert first.steps[0].running_units == 750

        t0 = time.monotonic()
        second = retained_run_status(committer, "run-1000")
        elapsed = time.monotonic() - t0
        assert second.steps[0].total_units == 1000
        assert second.steps[0].failed_units == 250
        assert elapsed < 2.0
    finally:
        committer.close()


def test_publication_run_status_is_deterministic_without_wall_clock_drift(
    tmp_path: Path,
) -> None:
    root = tmp_path / "delta"
    commit_inspection_attempt(
        root,
        run_id="pub-run",
        number=0,
        name="gen",
        status="succeeded",
        duration_seconds=2.5,
    )
    commit_inspection_attempt(
        root,
        run_id="pub-run",
        number=1,
        name="fail",
        status="failed",
        duration_seconds=0.8,
    )
    store = ArtifactStore(str(root))
    pub = export_publication(store, tmp_path / "pub", redact=())
    first = publication_run_status(pub, "pub-run")
    time.sleep(0.05)
    second = publication_run_status(pub, "pub-run")
    assert first == second
    assert first.steps[0].duration == "2.5s"
    assert first.steps[0].total_units == 1
    assert first.steps[0].accepted_units == 1
    assert first.steps[1].duration == "0.8s"
    assert first.steps[1].failed_units == 1


def test_abandon_unfinished_step_fail_closed_preconditions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root, staging, step_run_id = _seed_running_multi_unit_step(
        tmp_path,
        num_units=2,
        accepted_indices=(),
        reused_indices=(),
        fenced_indices=(),
        dispatched_indices=(),
        progress_indices=(),
    )
    fs = LocalFileSystem()

    with pytest.raises(ValueError, match="confirmed_terminated=True"):
        abandon_unfinished_step(
            str(root),
            step_run_id=step_run_id,
            staging_root=str(staging),
            confirmed_terminated=False,
            reason="driver crashed",
        )

    with pytest.raises(ValueError, match="non-empty reason"):
        abandon_unfinished_step(
            str(root),
            step_run_id=step_run_id,
            staging_root=str(staging),
            confirmed_terminated=True,
            reason="   ",
        )

    write_dispatch_receipt(
        DispatchReceipt(
            pipeline_run_id="run-layer-a",
            step_run_id=step_run_id,
            step_number=0,
            unit_index=0,
            assignment_id="a" * 32,
            attempt=0,
            generation=0,
            submitted_at=datetime.now(UTC),
            provider="modal",
            remote_handle_id="fc-live000001",
            ownership_state="pending",
        ),
        delta_root=str(root),
        fs=fs,
    )
    monkeypatch.setattr(
        modal_inspect,
        "verify_step_modal_calls_terminated",
        lambda *_a, **_kw: (
            ["fc-live000001"],
            False,
            [{"call_id": "fc-live000001", "status": "RUNNING"}],
        ),
    )
    with pytest.raises(StoreIntegrityError, match="fc-live000001"):
        abandon_unfinished_step(
            str(root),
            step_run_id=step_run_id,
            staging_root=str(staging),
            confirmed_terminated=True,
            reason="driver died",
            verify_remote=True,
        )

    monkeypatch.setattr(
        modal_inspect,
        "verify_step_modal_calls_terminated",
        lambda *_a, **_kw: (
            [],
            True,
            [{"call_id": "fc-live000001", "status": "TERMINATED"}],
        ),
    )
    res = abandon_unfinished_step(
        str(root),
        step_run_id=step_run_id,
        staging_root=str(staging),
        confirmed_terminated=True,
        reason="Verified fc-live000001 stopped",
        verify_remote=True,
    )
    assert isinstance(res, AbandonStepResult)
    assert res.termination_evidence == "provider_verified"
    assert res.new_status == StepStatus.FAILED
    assert res.fenced_units == 2
    assert "fc-live000001" not in res.reason
    diag = root / "_artisan" / "diagnostics" / "abandonment" / f"{step_run_id}.json"
    assert diag.is_file()
    assert "fc-live000001" in diag.read_text()


def test_abandon_adopts_staged_units_and_resolves_unknown_ownership(
    tmp_path: Path,
) -> None:
    root = tmp_path / "delta"
    staging = tmp_path / "staging"
    committer = inspection_store(root)
    try:
        case = _case({}, {})
        recipe = case.recipe
        step_run_id = uuid4().hex
        tracker = RetainedStepTracker(committer, "run-abandon")
        tracker.create_attempt(
            StepStartRecord(
                step_run_id=step_run_id,
                step_number=0,
                step_name="empty_out_op",
                operation_class=f"{recipe.definition.module}.{recipe.definition.qualname}",
                params_json=recipe.params_json,
                input_refs_json="{}",
                compute_backend="local",
                compute_options_json="{}",
                output_roles_json="[]",
                output_types_json="{}",
            )
        )
        tracker.start_running(
            step_run_id,
            recipe=recipe,
            software_digest="c" * 64,
            total_units=2,
        )
        attempt0 = AssignmentAttempt(
            assignment=AssignmentIdentity(step_run_id=step_run_id, unit_index=0),
            attempt=0,
            generation=0,
            recipe_digest=recipe.digest,
            software_digest="c" * 64,
            input_context_digest=case.projection.input_context_digest,
        )
        stage_retained_result(
            str(staging),
            SuccessfulDelivery(
                delivery=DeliveryIdentity.new(attempt0),
                computation_complete=True,
                cleanup_complete=True,
                read_beyond_inputs=False,
            ),
            case.projection,
            case.artifacts,
            pipeline_run_id="run-abandon",
            step_number=0,
            fs=committer.fs,
            artifact_fs=committer.fs,
        )
        unknown_step_id = uuid4().hex
        tracker.create_attempt(
            StepStartRecord(
                step_run_id=unknown_step_id,
                step_number=1,
                step_name="unknown_cancel_op",
                operation_class="synthetic.Op",
                params_json="{}",
                input_refs_json="{}",
                compute_backend="local",
                compute_options_json="{}",
                output_roles_json="[]",
                output_types_json="{}",
            )
        )
        tracker.transition(
            unknown_step_id,
            StepStatus.PENDING,
            StepStatus.RUNNING,
        )
        tracker.record_cancellation(
            unknown_step_id, CancellationAcknowledgement(CancellationStatus.REQUESTED)
        )
        tracker.record_cancellation(
            unknown_step_id, CancellationAcknowledgement(CancellationStatus.UNKNOWN)
        )
        tracker.transition(
            unknown_step_id,
            StepStatus.RUNNING,
            StepStatus.FAILED,
            result=StepResult(
                step_name="unknown_cancel_op",
                step_number=1,
                status=StepStatus.FAILED,
                cancellation_status=CancellationStatus.UNKNOWN,
                error="cleanup remains unknown",
                step_run_id=unknown_step_id,
            ),
        )
    finally:
        committer.close()

    res = abandon_unfinished_step(
        str(root),
        step_run_id=step_run_id,
        staging_root=str(staging),
        confirmed_terminated=True,
        reason="driver stopped mid-step",
        verify_remote=False,
    )
    assert res.adopted_units == 1
    assert res.preserved_units == 1
    assert res.fenced_units == 1
    assert res.new_status == StepStatus.FAILED

    resolved = abandon_unfinished_step(
        str(root),
        step_run_id=unknown_step_id,
        staging_root=str(staging),
        confirmed_terminated=True,
        reason="confirmed remote process gone",
        verify_remote=False,
    )
    assert resolved.ownership_resolution_written is True
    assert resolved.new_status == StepStatus.FAILED
    repeat = abandon_unfinished_step(
        str(root),
        step_run_id=unknown_step_id,
        staging_root=str(staging),
        confirmed_terminated=True,
        reason="confirmed remote process gone",
        verify_remote=False,
    )
    assert repeat.ownership_resolution_written is False
