"""Qualification checkpoints never replace the observed transport outcome."""

from __future__ import annotations

import importlib.util
import json
from concurrent.futures import Future
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock
from uuid import uuid4

import pytest
from conftest import InMemoryVolume

from artisan.modal import unit_owner
from artisan.modal.bindings import PreparedModalImage
from artisan.modal.image_store import ImageSelection
from artisan.modal.resolution import bind_software
from artisan.modal.unit_owner import ModalGroupOwner
from artisan.operations.examples.data_generator import DataGenerator
from artisan.orchestration.runner_api import (
    AdmittedAssignment,
    AssignmentAttempt,
    AssignmentDispatch,
    AssignmentReply,
    Environment,
    InertCallResult,
    OwnershipState,
    RunnerResources,
    compile_definition,
)
from artisan.schemas.execution.admission import AdmissionRecord
from artisan.schemas.provenance.projection import BoundaryProjection
from artisan.utils.hashing import canonical_json_bytes, compute_content_digest

QUALIFICATION = Path(__file__).parents[2] / "qualification/modal"


def progress_class():
    path = QUALIFICATION / "progress.py"
    spec = importlib.util.spec_from_file_location("modal_test_progress", path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.Progress


@pytest.mark.usefixtures("unit_runtime")
def test_checkpoint_contains_sanitized_sdk_phase_before_interaction(
    tmp_path: Path,
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    image, _, _ = prepared
    plan = compile_definition(DataGenerator, params={"count": 1})
    software = bind_software(
        plan,
        ImageSelection(image, {}),
        image.startup.worker.compatibility,
        RunnerResources(cpus=1, memory_gb=1, gpus=0),
        (),
    )
    boundary = BoundaryProjection(
        boundary_inputs=(),
        input_attribution=(),
        occurrences=(),
        exports=(),
    )
    attempt = AssignmentAttempt.model_validate(
        {
            "assignment": {"step_run_id": "1" * 32, "unit_index": 0},
            "attempt": 0,
            "generation": 0,
            "recipe_digest": plan.recipe.digest,
            "software_digest": software.software_digest,
            "input_context_digest": boundary.input_context_digest,
        }
    )
    record = AdmissionRecord(
        attempt=attempt,
        step_number=0,
        recipe=plan.recipe,
        boundary=boundary,
        tables=(),
    )
    encoded_record = canonical_json_bytes(record.model_dump(mode="json"))
    admissions_root = tmp_path / "admissions"
    unit_dir = admissions_root / attempt.assignment.assignment_id / "0"
    unit_dir.mkdir(parents=True)
    (unit_dir / "admission.json").write_bytes(encoded_record)
    admitted = AdmittedAssignment(
        plan,
        {
            "attempt": attempt,
            "record_digest": compute_content_digest(encoded_record),
        },
    )
    dispatch = AssignmentDispatch(
        admissions_root=admissions_root,
        files_root=tmp_path / "files",
        staging_root=tmp_path / "staging",
        working_root=tmp_path / "work",
        runtime_env={"SECRET": "request-secret"},
    )
    path = tmp_path / "progress.json"
    progress = progress_class()(path)
    progress.update(app_id="ap-example", phase="remote_transform")

    reply = AssignmentReply(
        attempt=attempt,
        kind="infrastructure",
        message="synthetic failure request-secret",
    )
    outcome = InertCallResult(
        entry_id=uuid4(),
        ownership=OwnershipState.CLOSED,
        reply=reply.model_dump_json().encode(),
        retained_working=False,
    )

    def spawn(_encoded: bytes) -> object:
        saved = json.loads(path.read_text())
        assert saved["app_id"] == "ap-example"
        events = next(iter(saved["owners"].values()))
        assert any(event["phase"] == "submit" for event in events.values())
        result_future: Future[bytes] = Future()
        result_future.set_result(outcome.model_dump_json().encode())
        return SimpleNamespace(
            object_id="fc-example123",
            get=result_future.result,
            cancel=Mock(),
        )

    monkeypatch.setattr(
        unit_owner,
        "prepare_call",
        lambda *_args, **_kwargs: _synthetic_call(image, attempt),
    )
    volume = InMemoryVolume()
    owner = ModalGroupOwner(
        (admitted,),
        software,
        dispatch,
        SimpleNamespace(spawn=spawn),
        volume_factory=lambda: volume,
    )
    try:
        owner.start()
        with pytest.raises(RuntimeError, match="synthetic failure"):
            owner.units[0].result(2)
        owner._thread.join(2)
        assert owner.ownership_state() == OwnershipState.CLOSED
        encoded = path.read_text()
        assert "request-secret" not in encoded
        assert "fc-example123" in encoded
        assert path.stat().st_mode & 0o777 == 0o600
    finally:
        progress.close()


def _synthetic_call(image: PreparedModalImage, attempt: AssignmentAttempt):
    import hashlib

    from artisan.modal.bindings import ModalFunctionRuntime
    from artisan.modal.transport import ModalCall
    from artisan.orchestration.runner_api import (
        AssignmentReplyContext,
        WorkerTransportHeader,
    )

    payload = b"synthetic"
    header = WorkerTransportHeader(
        compatibility=image.startup.worker.compatibility,
        payload_sha256=hashlib.sha256(payload).hexdigest(),
    )
    context = AssignmentReplyContext(
        attempt=attempt,
        payload_sha256=header.payload_sha256,
        sensitive_values=("request-secret",),
    )
    return ModalCall(
        function=ModalFunctionRuntime(
            image_id="im-qualified",
            milli_cpu=1000,
            memory_mb=1024,
            gpu_count=0,
            gpu_type="",
            max_inputs=1,
            timeout_seconds=60,
        ),
        runtime=image.startup.runtime,
        header=header,
        payload=payload,
        reply_context=context.model_dump_json().encode(),
    )


def test_checkpoint_write_failure_is_separate_and_redacted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    progress = progress_class()(tmp_path / "progress.json")
    progress.learn(("synthetic-key",))
    try:
        monkeypatch.setattr("os.replace", Mock(side_effect=OSError("synthetic-key")))
        progress.update(phase="submit")
        assert progress.write_error == "Qualification checkpoint persistence failed"
        progress.failure(
            "body_failure",
            ValueError("https://user:capability@example.test/?token=secret"),
        )
        assert "capability" not in json.dumps(progress._data)
    finally:
        progress.close()


def test_checkpoint_preserves_existing_receipt(tmp_path: Path) -> None:
    path = tmp_path / "progress.json"
    path.write_text("original")
    with pytest.raises(FileExistsError):
        progress_class()(path)
    assert path.read_text() == "original"


def test_pipeline_body_and_cleanup_failures_remain_separate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from artisan.orchestration.runner_api import CommandOwnershipError

    monkeypatch.syspath_prepend(str(QUALIFICATION))
    spec = importlib.util.spec_from_file_location(
        "modal_assignment_test", QUALIFICATION / "assignment.py"
    )
    assert spec is not None
    assert spec.loader is not None
    driver = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(driver)
    fs = Mock()
    storage = SimpleNamespace(
        filesystem=lambda: fs,
        delta_storage_options=dict,
        options={"secret": "selected-password"},
        delta_options={},
    )
    monkeypatch.setattr(driver, "StorageConfig", lambda **_kwargs: storage)
    pipeline = Mock()
    pipeline.config.pipeline_run_id = "test-diagnostic-run"
    pipeline.cancel.side_effect = OSError("cancel selected-password")
    pipeline.close.side_effect = CommandOwnershipError("close selected-password")
    pipeline.ownership_state.return_value = OwnershipState.UNKNOWN
    handle = Mock()
    handle.done.return_value = True
    handle.ownership_state.return_value = OwnershipState.UNKNOWN
    handle.worker_owner.observations = ()
    handle.worker_owner.diagnostic_write_error = None
    runner = Mock()
    runner.launch.return_value = (handle,)
    dispatch = AssignmentDispatch(
        admissions_root=tmp_path / "admissions",
        files_root=tmp_path / "files",
        staging_root=tmp_path / "staging",
        working_root=tmp_path / "work",
        runtime_env={"SYNTHETIC_ENV": "injected-runner-secret"},
    )

    def create(*, default_step_runner: driver.ObservedRunner, **kwargs: Any) -> Mock:
        def run(*args: Any, **kwargs: Any) -> None:
            default_step_runner.launch((Mock(),), software=Mock(), dispatch=dispatch)
            msg = "body selected-password injected-runner-secret"
            raise ValueError(msg)

        pipeline.run.side_effect = run
        return pipeline

    monkeypatch.setattr(driver.PipelineManager, "create", create)
    monkeypatch.setattr(driver, "open_configured_store", Mock())
    report = {}
    scratch = tmp_path / "working"
    scratch.mkdir()
    progress = progress_class()(tmp_path / "checkpoint.json")
    try:
        with pytest.raises(ValueError, match="body"):
            driver._pipeline(
                "https://example.test",
                {
                    "MINIO_ROOT_USER": "selected-key",
                    "MINIO_ROOT_PASSWORD": "selected-password",
                },
                runner,
                scratch,
                report,
                progress,
            )
        assert report["pipeline_error"]["type"] == "ValueError"
        assert report["pipeline_cleanup_error"]["type"] == "CommandOwnershipError"
        assert report["pipeline_cancel_error"]["type"] == "OSError"
        assert report["handle_outcomes"][0]["ownership"] == "unknown"
        assert report["unresolved_scratch_retained"] is True
        assert "selected-password" not in json.dumps(report)
        assert "selected-password" not in progress.path.read_text()
        assert "injected-runner-secret" not in json.dumps(report)
        assert "injected-runner-secret" not in progress.path.read_text()
        assert scratch.exists()
        fs.rm.assert_not_called()
    finally:
        progress.close()


def test_checkpoint_error_formatter_cannot_replace_original_failure(
    tmp_path: Path,
) -> None:
    class BrokenMessageError(RuntimeError):
        def __str__(self) -> str:
            message = "selected-token"
            raise RuntimeError(message)

    progress = progress_class()(tmp_path / "checkpoint.json")
    try:
        progress.failure("body_failure", BrokenMessageError())
        assert progress.write_error == "Qualification diagnostic formatting failed"
        progress.update(phase="cleanup")
        assert "selected-token" not in progress.path.read_text()
    finally:
        progress.close()


@pytest.mark.parametrize("formatter_failure", [False, True])
def test_gate_error_and_store_cleanup_formatting_is_safe(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, formatter_failure: bool
) -> None:
    monkeypatch.syspath_prepend(str(QUALIFICATION))
    spec = importlib.util.spec_from_file_location(
        "modal_guard_test", QUALIFICATION / "assignment.py"
    )
    assert spec is not None
    assert spec.loader is not None
    driver = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(driver)

    class BrokenMessageError(RuntimeError):
        def __str__(self) -> str:
            message = "selected-token"
            raise RuntimeError(message)

    error = BrokenMessageError() if formatter_failure else ValueError("selected-token")
    detail = driver._safe_error(error, ("selected-token",))
    assert "selected-token" not in json.dumps(detail)
    if formatter_failure:
        assert detail["type"] == "diagnostic_failure"
    control, call = Mock(), Mock()
    control.put.side_effect = error
    call.get.side_effect = TimeoutError("selected-token")
    call.cancel.side_effect = OSError("selected-token")
    report = {}
    progress = progress_class()(tmp_path / "checkpoint.json")
    progress.learn(("selected-token",))
    try:
        assert driver._stop_store(control, call, report, progress) is error
        assert report["server_cleanup"] == {"ownership": "unknown"}
        assert len(report["server_cleanup_errors"]) == 3
        assert "selected-token" not in json.dumps(report)
        assert "selected-token" not in progress.path.read_text()
        call.cancel.assert_called_once_with(terminate_containers=True)
    finally:
        progress.close()
