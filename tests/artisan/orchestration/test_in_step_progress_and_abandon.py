"""Unit tests for Layer A run status, watermark performance, CLI/MCP, and abandonment checks."""

from __future__ import annotations

import json
import time
from datetime import UTC, datetime, timedelta
from functools import partial
from pathlib import Path
from uuid import uuid4

import pytest
from fixtures.retained_acceptance import boundary_projection, verify_each_producer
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
from artisan.inspection.runs import status_payload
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
from artisan.orchestration.engine.retained_step_results import RetainedStepResults
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.schemas import CSVArtifact
from artisan.schemas.enums import FailurePolicy
from artisan.schemas.execution.assignment import (
    AssignmentAttempt,
    AssignmentIdentity,
    DeliveryIdentity,
    SuccessfulDelivery,
)
from artisan.schemas.execution.dispatch_receipt import DispatchReceipt
from artisan.schemas.execution.step_admission import StepAdmission
from artisan.schemas.orchestration.step_lifecycle import (
    StepStatus,
)
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.storage import ArtifactStore, export_publication
from artisan.storage.cache.retained_reuse import verify_cache_source
from artisan.storage.core.retained_reader import RetainedReader
from artisan.storage.io.admission import publish_admission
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

    # Seed one prior accepted execution so reused_indices have a valid cache source.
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
    source_plan = next(
        p
        for p in RetainedReader(committer).completed_plans()
        if p.receipt.delivery.delivery_id == source_exec_id
    )
    source_receipt = source_plan.receipt

    from artisan.storage.io.admission import capture_admission

    case = _case({"data": [source_artifact]}, {})
    with capture_admission(
        source_plan.admission,
        delta_root=committer.delta_root,
        files_root=committer.files_root,
        fs=committer.fs,
        verify_producer=verify_each_producer(committer),
    ) as source_cap:
        recipe = source_cap.record.recipe
    boundary = boundary_projection(case)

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
    references = []
    for index in range(num_units):
        attempt = AssignmentAttempt(
            assignment=AssignmentIdentity(step_run_id=step_run_id, unit_index=index),
            attempt=0,
            generation=0,
            recipe_digest=recipe.digest,
            software_digest=source_plan.admission.attempt.software_digest,
            input_context_digest=source_plan.admission.attempt.input_context_digest,
            match_key=source_plan.admission.attempt.match_key,
        )
        ref = publish_admission(
            attempt,
            recipe,
            boundary,
            case.boundary,
            step_number=0,
            delta_root=committer.delta_root,
            files_root=committer.files_root,
            fs=committer.fs,
            verify_producer=verify_each_producer(committer),
        )
        committer.journal.admit(attempt, admission_digest=ref.record_digest)
        references.append(ref)

    tracker.admit(
        StepAdmission(
            step_run_id=step_run_id,
            step_number=0,
            recipe=recipe,
            software_digest=source_plan.admission.attempt.software_digest,
            assignments=tuple(references),
        )
    )

    for index in accepted_indices:
        art = CSVArtifact.draft(f"v\n{index}\n".encode(), f"u{index}.csv", 0).finalize()
        unit_case = _case({"data": [art]}, {})
        receipt = stage_retained_result(
            str(staging),
            SuccessfulDelivery(
                delivery=DeliveryIdentity.new(references[index].attempt),
                computation_complete=True,
                cleanup_complete=True,
                read_beyond_inputs=False,
            ),
            unit_case.projection,
            unit_case.artifacts,
            fs=committer.fs,
            artifact_fs=committer.fs,
        )
        committer.accept(receipt)

    for index in reused_indices:
        committer.journal.reuse(
            references[index],
            source_receipt,
            verify_source=partial(
                verify_cache_source, reader=RetainedReader(committer)
            ),
        )

    for index in fenced_indices:
        committer.journal.cancel(
            references[index].attempt, reason="test cancellation", kind="failure"
        )

    now = datetime.now(UTC)
    for index in dispatched_indices:
        write_dispatch_receipt(
            DispatchReceipt(
                pipeline_run_id=run_id,
                step_run_id=step_run_id,
                step_number=0,
                unit_index=index,
                assignment_id=references[index].attempt.assignment.assignment_id,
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
        progress_indices=(4, 5, 6, 7, 8, 9),  # 6 active -> capped at 5, omitted=1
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

    # inspect_pipeline includes progress column + live duration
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

    # CLI `artisan status --json`
    rc = cli.main(
        ["status", "--delta-root", str(root), "--run", "run-layer-a", "--json"]
    )
    assert rc == 0
    cli_out = json.loads(capsys.readouterr().out)
    assert cli_out["steps"][0]["total_units"] == 10
    assert cli_out["steps"][0]["accepted_units"] == 2
    assert cli_out["steps"][0]["active_progress_omitted"] == 1

    # Inspection / MCP payload inherits all additive Layer A + Layer B fields
    mcp_payload = status_payload(str(root), "run-layer-a")
    mcp_step = mcp_payload["steps"]["items"][0]
    assert mcp_step["total_units"] == 10
    assert mcp_step["dispatched_units"] == 2
    assert mcp_step["ownership_resolved"] is False
    assert len(mcp_step["active_progress"]) == 5
    assert mcp_step["active_progress_omitted"] == 1


def test_layer_a_watermark_performance_on_large_running_step(tmp_path: Path) -> None:
    """Verify incremental watermark keeps polling fast on a 1,000-unit running step."""
    root = tmp_path / "delta"
    committer = inspection_store(root)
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
            output_roles_json=json.dumps(sorted(item.role for item in recipe.outputs)),
            output_types_json=json.dumps(
                {item.role: item.artifact_type for item in recipe.outputs}
            ),
        )
    )
    # Batch-append 1,000 admit decisions cleanly into the journal.
    import polars as pl

    from artisan.schemas.execution.admission import AdmissionReference
    from artisan.schemas.execution.assignment_decision import AssignmentDecision
    from artisan.storage.core.assignment_schema import ASSIGNMENT_DECISIONS_SCHEMA
    from artisan.storage.io.admission import publish_admission
    from artisan.storage.io.assignment_journal import _decision_row
    from artisan.storage.io.delta_files import append_table_files

    first_attempt = AssignmentAttempt(
        assignment=AssignmentIdentity(step_run_id=step_run_id, unit_index=0),
        attempt=0,
        generation=0,
        recipe_digest=recipe.digest,
        software_digest="c" * 64,
        input_context_digest=boundary.input_context_digest,
    )
    first_ref = publish_admission(
        first_attempt,
        recipe,
        boundary,
        case.boundary,
        step_number=0,
        delta_root=committer.delta_root,
        files_root=committer.files_root,
        fs=committer.fs,
        verify_producer=verify_each_producer(committer),
    )
    refs = []
    decision_rows = []
    for idx in range(1000):
        att = AssignmentAttempt(
            assignment=AssignmentIdentity(step_run_id=step_run_id, unit_index=idx),
            attempt=0,
            generation=0,
            recipe_digest=recipe.digest,
            software_digest="c" * 64,
            input_context_digest=boundary.input_context_digest,
        )
        refs.append(
            AdmissionReference(attempt=att, record_digest=first_ref.record_digest)
        )
        decision_rows.append(
            _decision_row(
                AssignmentDecision(
                    sequence=0,
                    action="admit",
                    attempt=att,
                    admission_digest=first_ref.record_digest,
                )
            )
        )
        if idx < 250:
            decision_rows.append(
                _decision_row(
                    AssignmentDecision(
                        sequence=1,
                        action="cancel",
                        attempt=att,
                        admission_digest=first_ref.record_digest,
                        cancel_reason="test cancellation",
                        cancel_kind="failure",
                    )
                )
            )
    append_table_files(
        committer.journal._snapshot(),
        [pl.DataFrame(decision_rows, schema=ASSIGNMENT_DECISIONS_SCHEMA)],
        step_number=0,
        statistics_columns=["assignment_id", "sequence"],
    )
    from artisan.schemas.execution.step_admission import ADMISSION_DIGEST
    from artisan.storage.io.step_admission import publish_step_admission

    admission = StepAdmission(
        step_run_id=step_run_id,
        step_number=0,
        recipe=recipe,
        software_digest="c" * 64,
        assignments=tuple(refs),
    )
    digest = publish_step_admission(
        admission, delta_root=committer.delta_root, fs=committer.fs
    )
    tracker.transition(
        step_run_id,
        StepStatus.PENDING,
        StepStatus.RUNNING,
        metadata={ADMISSION_DIGEST: digest},
    )

    from artisan.orchestration.engine.retained_run_status import retained_run_status

    # First call warms incremental watermark; second call reuses it rapidly.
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

    # 1. Refuses confirmed_terminated=False
    with pytest.raises(ValueError, match="confirmed_terminated=True"):
        abandon_unfinished_step(
            str(root),
            step_run_id=step_run_id,
            staging_root=str(staging),
            confirmed_terminated=False,
            reason="driver crashed",
        )

    # 2. Refuses empty reason
    with pytest.raises(ValueError, match="non-empty reason"):
        abandon_unfinished_step(
            str(root),
            step_run_id=step_run_id,
            staging_root=str(staging),
            confirmed_terminated=True,
            reason="   ",
        )

    # 3. Refuses when verify_remote sees active Modal call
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

    # 4. Succeeds with provider_verified when Modal confirms terminal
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
    # Diagnostic abandonment record retains the cloud call ID under _artisan/diagnostics/
    diag = root / "_artisan" / "diagnostics" / "abandonment" / f"{step_run_id}.json"
    assert diag.is_file()
    assert "fc-live000001" in diag.read_text()


def test_abandon_refuses_existing_terminal_plan_or_unrecovered_winner(
    tmp_path: Path,
) -> None:
    root = tmp_path / "delta"
    staging = tmp_path / "staging"
    committer = inspection_store(root)
    step_run_id, _ = commit_inspection_attempt(
        root,
        run_id="run-plan",
        number=0,
        name="op",
        status="running",
        committer=committer,
    )
    tracker = RetainedStepTracker(committer, "run-plan")
    admission = tracker.read_admission(step_run_id)

    # Case A: claim winner in journal without completing RetainedCommitPlan
    art = CSVArtifact.draft(b"v\n9\n", "w.csv", 0).finalize()
    unit_case = _case({"output": [art]}, {})
    receipt = stage_retained_result(
        str(staging),
        SuccessfulDelivery(
            delivery=DeliveryIdentity.new(admission.assignments[0].attempt),
            computation_complete=True,
            cleanup_complete=True,
            read_beyond_inputs=False,
        ),
        unit_case.projection,
        unit_case.artifacts,
        fs=committer.fs,
        artifact_fs=committer.fs,
    )

    class _StopAfterClaim(Exception):
        pass

    orig_checkpoint = committer._checkpoint

    def _stop_claim(event: str, *_args: object) -> None:
        if event == "claimed":
            raise _StopAfterClaim()

    committer._checkpoint = _stop_claim  # type: ignore[method-assign]
    try:
        with pytest.raises(_StopAfterClaim):
            committer.accept(receipt)
    finally:
        committer._checkpoint = orig_checkpoint  # type: ignore[method-assign]

    with pytest.raises(StoreIntegrityError, match="repair --apply"):
        abandon_unfinished_step(
            str(root),
            step_run_id=step_run_id,
            staging_root=str(staging),
            confirmed_terminated=True,
            reason="trying to abandon unrecovered winner",
            verify_remote=False,
        )

    # Complete the winner, then write a StepResultPlan without completing it (simulate crash at plan)
    committer.recover(admission.assignments[0].attempt.assignment)

    class _StopAfterPlan(Exception):
        pass

    def _stop(event: str) -> None:
        if event == "planned":
            raise _StopAfterPlan()

    with pytest.raises(_StopAfterPlan):
        RetainedStepResults(tracker, checkpoint=_stop).publish_step_result(
            step_run_id, failures={}, failure_policy=FailurePolicy.CONTINUE
        )

    with pytest.raises(StoreIntegrityError, match="frozen terminal plan"):
        abandon_unfinished_step(
            str(root),
            step_run_id=step_run_id,
            staging_root=str(staging),
            confirmed_terminated=True,
            reason="trying to abandon frozen plan",
            verify_remote=False,
        )
