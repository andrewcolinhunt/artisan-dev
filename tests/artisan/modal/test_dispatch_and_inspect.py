"""Unit tests for Modal Layer B transport, dispatch receipts, and read-only inspection."""

from __future__ import annotations

import json
import os
import sys
import threading
import time
from datetime import UTC, datetime
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import pytest
from fixtures.modal_test_volume import InMemoryVolume
from fixtures.retained_inspection import commit_inspection_attempt, inspection_store
from fsspec.implementations.local import LocalFileSystem

from artisan import cli
from artisan.execution.progress import report_progress
from artisan.execution.recording.dispatch_receipts import (
    read_step_dispatch_receipts,
    write_dispatch_receipt,
)
from artisan.execution.recording.progress_diagnostics import write_unit_progress
from artisan.modal import (
    cancel_modal_run,
    inspect_modal_run,
    unit_owner,
)
from artisan.modal import inspect as modal_inspect
from artisan.modal.transport import ModalCall
from artisan.modal.unit_owner import ModalGroupOwner
from artisan.modal.unit_worker import ModalUnitCall, ModalUnitResult
from artisan.operations.examples.data_generator import DataGenerator
from artisan.orchestration.runner_api import (
    AdmittedAssignment,
    AssignmentAttempt,
    AssignmentDispatch,
    AssignmentReply,
    AssignmentReplyContext,
    InertCallControl,
    InertCallResult,
    OwnershipState,
    compile_definition,
)
from artisan.schemas.execution.admission import AdmissionRecord
from artisan.schemas.execution.assignment import DeliveryIdentity
from artisan.schemas.execution.dispatch_receipt import DispatchEvent, DispatchReceipt
from artisan.schemas.execution.progress import UnitProgress
from artisan.schemas.orchestration.ownership_resolution import OwnershipResolution
from artisan.schemas.orchestration.step_lifecycle import CancellationStatus, StepStatus
from artisan.schemas.provenance.projection import BoundaryProjection
from artisan.storage.io.ownership_resolution import publish_ownership_resolution
from artisan.utils.hashing import canonical_json_bytes


def _seed_empty_admission(
    volume: InMemoryVolume,
    modal_call: ModalCall,
    *,
    sensitive_values: tuple[str, ...] = (),
) -> tuple[ModalCall, AssignmentReplyContext]:
    plan = compile_definition(DataGenerator, params={"count": 1})
    boundary = BoundaryProjection(
        boundary_inputs=(),
        input_attribution=(),
        occurrences=(),
        exports=(),
    )
    ctx = AssignmentReplyContext.model_validate_json(modal_call.reply_context)
    attempt = ctx.attempt.model_copy(
        update={
            "recipe_digest": plan.recipe.digest,
            "input_context_digest": boundary.input_context_digest,
        }
    )
    new_ctx = ctx.model_copy(
        update={"attempt": attempt, "sensitive_values": sensitive_values}
    )
    record = AdmissionRecord(
        attempt=attempt,
        pipeline_run_id="synthetic-pipeline",
        step_number=0,
        recipe=plan.recipe,
        boundary=boundary,
        tables=(),
    )
    volume.files["/inputs/unit-0/admission.json"] = canonical_json_bytes(
        record.model_dump(mode="json")
    )
    return (
        modal_call.model_copy(
            update={"reply_context": new_ctx.model_dump_json().encode()}
        ),
        new_ctx,
    )


def test_invoke_unit_watcher_uploads_redacted_progress_and_survives_upload_errors(
    unit_runtime: ModuleType,
    modal_call: ModalCall,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    volume = InMemoryVolume()
    secret = "modal-secret-token-77"
    call_with_secret, ctx = _seed_empty_admission(
        volume, modal_call, sensitive_values=(secret,)
    )
    upload_calls = 0

    def _flaky_on_upload(remote: str) -> None:
        nonlocal upload_calls
        if remote.startswith("/progress/"):
            upload_calls += 1
            if upload_calls == 1:
                msg = "transient volume rate limit"
                raise RuntimeError(msg)

    volume._on_upload = _flaky_on_upload

    monkeypatch.setattr(unit_runtime, "_open_transfer_volume", lambda _vid: volume)
    monkeypatch.setattr(unit_runtime, "_PROGRESS_CHECK_INTERVAL_SECONDS", 0.02)
    monkeypatch.setattr(unit_runtime, "_PROGRESS_UPLOAD_MIN_INTERVAL_SECONDS", 0.02)
    monkeypatch.setattr(
        unit_runtime, "_PROGRESS_PHASE_UPLOAD_MIN_INTERVAL_SECONDS", 0.01
    )

    def _fake_execute_call(
        _call: ModalCall, _control: InertCallControl
    ) -> InertCallResult:
        # First write hits the simulated transient upload failure; second succeeds.
        report_progress("loading", message=f"using {secret}", current=1, total=4)
        time.sleep(0.08)
        report_progress("denoising", message=f"secret={secret}", current=2, total=4)
        time.sleep(0.08)
        reply = AssignmentReply(
            attempt=ctx.attempt,
            kind="science",
            failed_delivery=DeliveryIdentity.new(ctx.attempt),
            message="done",
            diagnostics=None,
        )
        return InertCallResult(
            entry_id=uuid4(),
            ownership=OwnershipState.CLOSED,
            reply=reply.model_dump_json().encode(),
            error=None,
            retained_working=False,
            cancelled=False,
        )

    exit_mock = Mock()
    monkeypatch.setattr(unit_runtime.os, "_exit", exit_mock)
    monkeypatch.setattr(unit_runtime, "execute_call", _fake_execute_call)
    monkeypatch.setattr(unit_runtime, "try_capture_modal_task_id", lambda: "ta-ok123")

    request = ModalUnitCall(
        nonce=uuid4(),
        transfer_volume_id=volume.object_id,
        unit_index=0,
        call=call_with_secret,
    )
    raw = unit_runtime.invoke_unit(request.model_dump_json().encode())
    result = ModalUnitResult.model_validate_json(raw)
    assert result.outcome.ownership == OwnershipState.CLOSED
    # Healthy warm container must not exit despite the first transient upload failure.
    exit_mock.assert_not_called()

    assert "/progress/unit-0.json" in volume.files
    uploaded = json.loads(volume.files["/progress/unit-0.json"].decode("utf-8"))
    assert uploaded["phase"] == "denoising"
    assert secret not in json.dumps(uploaded)
    assert "<redacted>" in uploaded["message"]


def test_invoke_unit_input_cancellation_joins_watcher_without_exiting(
    unit_runtime: ModuleType,
    modal_call: ModalCall,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _FakeInputCancellation(BaseException):
        pass

    volume = InMemoryVolume()
    prepared_call, _ = _seed_empty_admission(volume, modal_call)
    exit_mock = Mock()
    monkeypatch.setattr(unit_runtime.os, "_exit", exit_mock)

    monkeypatch.setattr(unit_runtime, "_open_transfer_volume", lambda _vid: volume)
    monkeypatch.setattr(unit_runtime, "_PROGRESS_CHECK_INTERVAL_SECONDS", 0.02)
    monkeypatch.setattr(
        unit_runtime,
        "is_modal_input_cancellation",
        lambda exc: isinstance(exc, _FakeInputCancellation),
    )

    def _cancelled_execute(
        _call: ModalCall, control: InertCallControl
    ) -> InertCallResult:
        control._state = OwnershipState.CLOSED
        msg = "cooperative cancel"
        raise _FakeInputCancellation(msg)

    monkeypatch.setattr(unit_runtime, "execute_call", _cancelled_execute)

    request = ModalUnitCall(
        nonce=uuid4(),
        transfer_volume_id=volume.object_id,
        unit_index=0,
        call=prepared_call,
    )
    with pytest.raises(_FakeInputCancellation):
        unit_runtime.invoke_unit(request.model_dump_json().encode())
    exit_mock.assert_not_called()


def test_modal_group_owner_emits_dispatch_receipts_and_observes_progress(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[DispatchEvent] = []
    progress_updates: list[tuple[AssignmentAttempt, UnitProgress]] = []
    attempt = AssignmentAttempt.model_validate(
        {
            "assignment": {"step_run_id": "a" * 32, "unit_index": 0},
            "attempt": 0,
            "generation": 0,
            "recipe_digest": "b" * 32,
            "software_digest": "c" * 64,
            "input_context_digest": "d" * 32,
        }
    )
    admitted = Mock(spec=AdmittedAssignment)
    admitted.attempt = attempt

    software = Mock()
    callee = SimpleNamespace(
        contract=SimpleNamespace(key="scorer"), app_name="apd-scorer"
    )
    software.remote_callees = (callee,)

    dispatch = AssignmentDispatch(
        admissions_root=tmp_path / "admissions",
        files_root=tmp_path / "files",
        staging_root=tmp_path / "staging",
        working_root=tmp_path / "work",
        on_dispatch_event=events.append,
        on_unit_progress=lambda att, prog: progress_updates.append((att, prog)),
    )

    volume = InMemoryVolume()
    monkeypatch.setattr(unit_owner, "_PROGRESS_POLL_INTERVAL_SECONDS", 0.02)
    monkeypatch.setattr(unit_owner, "prepare_call", lambda *_a, **_kw: Mock())
    monkeypatch.setattr(ModalGroupOwner, "_upload_group_inputs", lambda _self, _v: None)

    progress_seen = threading.Event()
    original_cb = dispatch.on_unit_progress

    def _notify_progress(att: AssignmentAttempt, prog: UnitProgress) -> None:
        assert original_cb is not None
        original_cb(att, prog)
        progress_seen.set()

    dispatch = AssignmentDispatch(
        admissions_root=tmp_path / "admissions",
        files_root=tmp_path / "files",
        staging_root=tmp_path / "staging",
        working_root=tmp_path / "work",
        on_dispatch_event=events.append,
        on_unit_progress=_notify_progress,
    )

    class _FakeCall:
        object_id = "fc-spawned123456"

        def get(self) -> bytes:
            # Write Layer B progress onto the transfer volume while remote call runs.
            volume.files["/progress/unit-0.json"] = json.dumps(
                {
                    "schema_version": 1,
                    "sequence": 2,
                    "updated_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                    "phase": "beam_step",
                    "current": 3,
                    "total": 10,
                }
            ).encode("utf-8")
            progress_seen.wait(timeout=2.0)
            reply = AssignmentReply(
                attempt=attempt,
                kind="science",
                failed_delivery=DeliveryIdentity.new(attempt),
                message="scientific failure",
                diagnostics=None,
            )
            outcome = InertCallResult(
                entry_id=uuid4(),
                ownership=OwnershipState.CLOSED,
                reply=reply.model_dump_json().encode(),
                error=None,
                retained_working=False,
                cancelled=False,
            )
            return (
                ModalUnitResult(outcome=outcome, task_id="ta-task123456")
                .model_dump_json()
                .encode()
            )

        def cancel(self, *, terminate_containers: bool = False) -> None:
            del terminate_containers

    fake_fn = Mock()
    fake_fn.spawn.return_value = _FakeCall()

    class _FakeUnitCall:
        def __init__(self, **_kw: object) -> None:
            pass

        def model_dump_json(self) -> str:
            return "{}"

    monkeypatch.setattr(unit_owner, "ModalUnitCall", _FakeUnitCall)

    group = ModalGroupOwner(
        (admitted,),
        software,
        dispatch,
        fake_fn,
        volume_factory=lambda: volume,
        app_name="apd-rfd4",
        environment_name="apd-prod",
    )
    group.start()
    with pytest.raises(Exception):
        group.units[0].result(timeout=5.0)
    group._finished.wait(timeout=5.0)

    assert len(events) >= 2
    spawn_event = events[0]
    assert spawn_event.provider == "modal"
    assert spawn_event.remote_handle_id == "fc-spawned123456"
    assert spawn_event.app_name == "apd-rfd4"
    assert spawn_event.environment_name == "apd-prod"
    assert spawn_event.callback_apps == {"scorer": "apd-scorer"}
    assert spawn_event.ownership_state == "pending"
    assert spawn_event.ended is False

    end_event = events[-1]
    assert end_event.task_id == "ta-task123456"
    assert end_event.ended is True
    assert end_event.ownership_state == "closed"

    assert len(progress_updates) >= 1
    assert progress_updates[0][1].phase == "beam_step"
    assert group.units[0].latest_progress() is not None
    assert ("/progress", True) in volume.removed_before_exit


def test_inspect_and_cancel_modal_run_separates_four_states(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    root = tmp_path / "delta"
    fs = LocalFileSystem()
    step_run_id, _ = commit_inspection_attempt(
        root,
        run_id="run-modal-1",
        number=0,
        name="rfd4",
        status="running",
    )
    receipt = DispatchReceipt(
        pipeline_run_id="run-modal-1",
        step_run_id=step_run_id,
        step_number=0,
        unit_index=0,
        assignment_id="c" * 32,
        attempt=0,
        generation=0,
        driver_pid=os.getpid(),
        submitted_at=datetime.now(UTC),
        provider="modal",
        remote_handle_id="fc-parent0001",
        app_name="apd-rfd4",
        environment_name="apd-dev",
        callback_apps={"scorer": "apd-scorer"},
        ownership_state="pending",
    )
    write_dispatch_receipt(receipt, delta_root=str(root), fs=fs)
    assert len(read_step_dispatch_receipts(str(root), step_run_id, fs=fs)) == 1
    write_unit_progress(
        str(root),
        step_run_id,
        0,
        json.dumps(
            {
                "schema_version": 1,
                "sequence": 5,
                "updated_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
                "phase": "beam_checkpoint_40",
                "current": 40,
                "total": 60,
            }
        ).encode(),
        fs=fs,
    )

    child_running = SimpleNamespace(
        input_id="in-cb-1",
        function_call_id="fc-cb0001",
        task_id="ta-cb0001",
        status=0,  # PENDING + task_id -> RUNNING
        function_name="CallbackWorker.callback",
        module_name="artisan.modal._cls_workers",
        children=[],
    )
    child_failed = SimpleNamespace(
        input_id="in-cb-2",
        function_call_id="fc-cb0002",
        task_id="ta-cb0002",
        status=2,  # FAILURE
        function_name="CallbackWorker.callback",
        module_name="artisan.modal._cls_workers",
        children=[],
    )
    parent_node = SimpleNamespace(
        input_id="in-parent",
        function_call_id="fc-parent0001",
        task_id="ta-parent0001",
        status=0,  # PENDING + task_id -> RUNNING
        function_name="AssignmentWorker.assignment",
        module_name="artisan.modal._cls_workers",
        children=[child_running, child_failed],
    )

    monkeypatch.setattr(modal_inspect, "_require_modal_installed", lambda: None)
    monkeypatch.setattr(modal_inspect, "_fetch_call_graph", lambda _cid: [parent_node])

    report = inspect_modal_run(str(root), pipeline_run_id="run-modal-1")
    assert report.pipeline_run_id == "run-modal-1"
    assert report.has_active_remote_calls is True
    assert len(report.steps) == 1
    step = report.steps[0]
    assert step.store_status == StepStatus.RUNNING
    assert step.ownership_resolved is False
    assert len(step.units) == 1
    unit = step.units[0]
    # State 1: local driver PID hint
    assert unit.local_driver.driver_pid == os.getpid()
    assert unit.local_driver.process_alive_on_this_host is True
    # State 2: remote parent call + Layer B heartbeat
    assert unit.call_id == "fc-parent0001"
    assert unit.task_id == "ta-parent0001"
    assert unit.remote_status == "RUNNING"
    assert unit.active_progress is not None
    assert unit.active_progress.phase == "beam_checkpoint_40"
    # State 3: remote callback calls
    assert unit.callbacks.total == 2
    assert unit.callbacks.running == 1
    assert unit.callbacks.failure == 1
    assert unit.callbacks.active_call_ids == ["fc-cb0001"]
    assert len(unit.callbacks.failed_calls) == 1

    # CLI `artisan modal status --json`
    rc = cli.main(
        ["modal", "status", "--delta-root", str(root), "--run", "run-modal-1", "--json"]
    )
    assert rc == 0
    cli_payload = json.loads(capsys.readouterr().out)
    assert cli_payload["has_active_remote_calls"] is True
    assert cli_payload["steps"][0]["units"][0]["call_id"] == "fc-parent0001"

    # Cancellation refuses without confirm_cancel=True
    with pytest.raises(ValueError, match="confirm_cancel=True"):
        cancel_modal_run(str(root), step_run_id=step_run_id, confirm_cancel=False)

    cancelled_calls: list[tuple[str, bool]] = []
    monkeypatch.setattr(
        modal_inspect,
        "_cancel_single_call",
        lambda cid, *, terminate_containers: cancelled_calls.append(
            (cid, terminate_containers)
        ),
    )
    cancel_result = cancel_modal_run(
        str(root),
        step_run_id=step_run_id,
        confirm_cancel=True,
        terminate_containers=True,
    )
    assert set(cancel_result.cancelled_call_ids) == {"fc-cb0001", "fc-parent0001"}
    assert cancelled_calls == [("fc-cb0001", True), ("fc-parent0001", True)]

    # CLI `artisan modal cancel --terminate-containers --json`
    cancelled_calls.clear()
    rc = cli.main(
        [
            "modal",
            "cancel",
            "--delta-root",
            str(root),
            "--step-run-id",
            step_run_id,
            "--terminate-containers",
            "--json",
        ]
    )
    assert rc == 0
    cancel_cli = json.loads(capsys.readouterr().out)
    assert cancel_cli["terminate_containers"] is True
    assert set(cancel_cli["cancelled_call_ids"]) == {"fc-cb0001", "fc-parent0001"}


def test_inspect_modal_run_handles_expired_call_graph_honestly(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "delta"
    committer = inspection_store(root)
    fs = LocalFileSystem()
    step_run_id, _ = commit_inspection_attempt(
        root,
        run_id="run-expired",
        number=0,
        name="rfd4",
        status="running",
        committer=committer,
    )
    from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
    from artisan.schemas.orchestration.step_lifecycle import CancellationAcknowledgement
    from artisan.schemas.orchestration.step_result import StepResult

    tracker = RetainedStepTracker(committer, "run-expired")
    tracker.record_cancellation(
        step_run_id,
        CancellationAcknowledgement(CancellationStatus.REQUESTED),
    )
    tracker.record_cancellation(
        step_run_id,
        CancellationAcknowledgement(CancellationStatus.UNKNOWN, "cleanup timed out"),
    )
    tracker.transition(
        step_run_id,
        StepStatus.RUNNING,
        StepStatus.FAILED,
        result=StepResult(
            step_run_id=step_run_id,
            step_number=0,
            step_name="rfd4",
            status=StepStatus.FAILED,
            cancellation_status=CancellationStatus.UNKNOWN,
            error="cleanup timed out",
        ),
    )
    publish_ownership_resolution(
        OwnershipResolution(
            step_run_id=step_run_id,
            pipeline_run_id="run-expired",
            resolved_at=datetime.now(UTC),
            termination_evidence="operator_confirmed",
            reason="Verified expired handle",
            prior_status=StepStatus.FAILED,
            prior_cancellation_status=CancellationStatus.UNKNOWN,
        ),
        delta_root=str(root),
        fs=fs,
    )
    write_dispatch_receipt(
        DispatchReceipt(
            pipeline_run_id="run-expired",
            step_run_id=step_run_id,
            step_number=0,
            unit_index=0,
            assignment_id="e" * 32,
            attempt=0,
            generation=0,
            driver_pid=None,
            submitted_at=datetime.now(UTC),
            provider="modal",
            remote_handle_id="fc-expired9999",
        ),
        delta_root=str(root),
        fs=fs,
    )
    monkeypatch.setattr(modal_inspect, "_require_modal_installed", lambda: None)
    monkeypatch.setattr(modal_inspect, "_fetch_call_graph", lambda _cid: [])

    report = inspect_modal_run(str(root), step_run_id=step_run_id)
    assert report.has_active_remote_calls is False
    assert report.steps[0].ownership_resolved is True
    assert report.steps[0].units[0].remote_status == "EXPIRED_OR_NOT_FOUND"


def test_run_status_never_imports_modal(tmp_path: Path) -> None:
    import subprocess

    root = tmp_path / "delta"
    commit_inspection_attempt(
        root, run_id="run-status-local", name="op", status="running"
    )
    program = (
        "import sys; "
        "from artisan.orchestration import run_status; "
        f"status = run_status({str(root)!r}, 'run-status-local'); "
        "assert status.pipeline_run_id == 'run-status-local'; "
        "assert 'modal' not in sys.modules; "
        "assert 'artisan.modal' not in sys.modules"
    )
    subprocess.run([sys.executable, "-c", program], check=True, timeout=20)
