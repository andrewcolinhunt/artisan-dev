"""One-call-per-unit Modal controller owner: sequential execution, diagnostics, cancellation, and volume transfer."""

from __future__ import annotations

import hashlib
import json
import logging
import threading
import time
from concurrent.futures import CancelledError
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import pytest
from fixtures.modal_test_volume import InMemoryVolume

from artisan.errors import StoreIntegrityError
from artisan.execution.exceptions import (
    AssignmentExecutionError,
    AssignmentInfrastructureError,
)
from artisan.modal import unit_owner
from artisan.modal.bindings import ModalFunctionRuntime, PreparedModalImage
from artisan.modal.handles import ModalAssignmentHandle
from artisan.modal.image_store import ImageSelection
from artisan.modal.resolution import bind_software
from artisan.modal.software import ModalSoftware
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
    CancellationStatus,
    CommandOwnershipError,
    Environment,
    InertCallResult,
    ObservedGPUHost,
    OwnershipState,
    RunnerResources,
    StagedDelivery,
    WorkerTransportHeader,
    compile_definition,
)
from artisan.schemas.execution.admission import (
    AdmissionRecord,
    ManagedArtifactBinding,
    ManagedCarrier,
)
from artisan.schemas.execution.assignment import (
    DeliveryIdentity,
)
from artisan.schemas.execution.delivery_diagnostics import DeliveryDiagnostics
from artisan.schemas.execution.retained_result import (
    ExternalBinding,
    ExternalCarrier,
    StagedTableFile,
    UnitDoneMarker,
)
from artisan.schemas.provenance.projection import BoundaryProjection
from artisan.storage.io.retained_seal import DONE_FILENAME, unit_staging_directory
from artisan.utils.hashing import canonical_json_bytes, compute_content_digest


def _setup_group(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    count: int = 2,
    shared_carrier: bytes | None = None,
    runtime_env: dict[str, str] | None = None,
) -> tuple[
    tuple[AdmittedAssignment, ...],
    ModalSoftware,
    AssignmentDispatch,
    str | None,
]:
    image, _, _ = prepared
    plan = compile_definition(DataGenerator, params={"count": 1})
    software = bind_software(
        plan,
        ImageSelection(image, {}),
        image.startup.worker.compatibility,
        RunnerResources(cpus=1, memory_gb=1, gpus=0),
        (),
    )
    admissions_root = tmp_path / "admissions"
    files_root = tmp_path / "files"
    staging_root = tmp_path / "staging"
    working_root = tmp_path / "work"
    admissions_root.mkdir(parents=True, exist_ok=True)
    files_root.mkdir(parents=True, exist_ok=True)
    staging_root.mkdir(parents=True, exist_ok=True)
    working_root.mkdir(parents=True, exist_ok=True)

    carrier_digest: str | None = None
    carriers: tuple[ManagedCarrier, ...] = ()
    external_bindings: tuple[ManagedArtifactBinding, ...] = ()
    if shared_carrier is not None:
        carrier_digest = compute_content_digest(shared_carrier)
        carrier = ManagedCarrier(digest=carrier_digest, size_bytes=len(shared_carrier))
        carrier_path = files_root / carrier.relative_path
        carrier_path.parent.mkdir(parents=True, exist_ok=True)
        carrier_path.write_bytes(shared_carrier)
        carriers = (carrier,)
        external_bindings = (
            ManagedArtifactBinding(artifact_id="c" * 32, carrier_digest=carrier_digest),
        )

    boundary = BoundaryProjection(
        boundary_inputs=(),
        input_attribution=(),
        occurrences=(),
        exports=(),
    )
    admitted_items: list[AdmittedAssignment] = []
    for index in range(count):
        attempt = AssignmentAttempt.model_validate(
            {
                "assignment": {"step_run_id": "1" * 32, "unit_index": index},
                "attempt": 0,
                "generation": 0,
                "recipe_digest": plan.recipe.digest,
                "software_digest": software.software_digest,
                "input_context_digest": boundary.input_context_digest,
            }
        )
        record = AdmissionRecord(
            pipeline_run_id="synthetic-pipeline",
            attempt=attempt,
            step_number=0,
            recipe=plan.recipe,
            boundary=boundary,
            tables=(),
            carriers=carriers,
            external_bindings=external_bindings,
        )
        encoded = canonical_json_bytes(record.model_dump(mode="json"))
        unit_dir = admissions_root / attempt.assignment.assignment_id / "0"
        unit_dir.mkdir(parents=True, exist_ok=True)
        (unit_dir / "admission.json").write_bytes(encoded)
        admitted_items.append(
            AdmittedAssignment(
                plan,
                {
                    "attempt": attempt,
                    "record_digest": compute_content_digest(encoded),
                },
            )
        )

    dispatch = AssignmentDispatch(
        admissions_root=admissions_root,
        files_root=files_root,
        staging_root=staging_root,
        working_root=working_root,
        runtime_env=runtime_env or {},
    )

    def fake_prepare_call(
        admitted: AdmittedAssignment,
        selected_software: ModalSoftware,
        context: object,
        *,
        sensitive: tuple[str, ...] = (),
    ) -> ModalCall:
        payload = f"call-{admitted.attempt.assignment.unit_index}".encode()
        header = WorkerTransportHeader(
            compatibility=selected_software.compatibility,
            payload_sha256=hashlib.sha256(payload).hexdigest(),
        )
        reply_context = AssignmentReplyContext(
            attempt=admitted.attempt,
            payload_sha256=header.payload_sha256,
            sensitive_values=sensitive,
        )
        return ModalCall(
            function=ModalFunctionRuntime(
                image_id=selected_software.function.image_id,
                milli_cpu=1000,
                memory_mb=1024,
                gpu_count=0,
                gpu_type="",
                max_inputs=1,
                timeout_seconds=60,
            ),
            runtime=selected_software.image.startup.runtime,
            header=header,
            payload=payload,
            reply_context=reply_context.model_dump_json().encode(),
        )

    monkeypatch.setattr(unit_owner, "prepare_call", fake_prepare_call)
    return tuple(admitted_items), software, dispatch, carrier_digest


def _write_remote_delivery(
    volume: InMemoryVolume,
    unit_index: int,
    attempt: AssignmentAttempt,
    *,
    include_carrier: bool = False,
) -> tuple[StagedDelivery, DeliveryDiagnostics, dict[str, bytes]]:
    delivery = DeliveryIdentity(attempt=attempt, delivery_id=uuid4().hex)
    table_bytes = f"parquet-unit-{unit_index}".encode()
    files = {"exports.parquet": table_bytes}
    carriers: tuple[ExternalCarrier, ...] = ()
    if include_carrier:
        carrier_bytes = f"output-carrier-{unit_index}".encode()
        digest = compute_content_digest(carrier_bytes)
        name = f"carrier-{digest}.bin"
        files[name] = carrier_bytes
        carriers = (
            ExternalCarrier(
                filename=name, digest=digest, size_bytes=len(carrier_bytes)
            ),
        )
    bindings: tuple[ExternalBinding, ...] = (
        ()
        if not carriers
        else (ExternalBinding(artifact_id="a" * 32, filename=carriers[0].filename),)
    )
    marker = UnitDoneMarker(
        pipeline_run_id="synthetic-pipeline",
        step_run_id=attempt.assignment.step_run_id,
        step_number=0,
        unit_index=unit_index,
        unit_id=delivery.delivery_id,
        attempt=attempt,
        status="completed",
        recipe_digest=attempt.recipe_digest,
        software_digest=attempt.software_digest,
        software_cacheable=attempt.software_cacheable,
        read_beyond_inputs=False,
        tables=(
            StagedTableFile(
                table_path="artifacts/csvs",
                filename="exports.parquet",
                size_bytes=len(table_bytes),
                row_count=1,
            ),
        ),
        carriers=carriers,
        external_bindings=bindings,
    )
    done_bytes = canonical_json_bytes(marker.model_dump(mode="json"))
    files[DONE_FILENAME] = done_bytes
    remote_prefix = f"/outputs/unit-{unit_index}/{delivery.delivery_id}"
    for name, content in files.items():
        volume.files[f"{remote_prefix}/{name}"] = content

    receipt = StagedDelivery(
        delivery=delivery,
        done_uri=(
            f"/worker/staged/synthetic-pipeline/"
            f"{attempt.assignment.step_run_id}/unit_{unit_index}/{DONE_FILENAME}"
        ),
    )
    diagnostics = DeliveryDiagnostics(
        delivery=delivery,
        timestamp_start=datetime(2026, 1, 1, tzinfo=UTC),
        outcome="success",
        cleanup="closed",
        duration_seconds=0.05,
        invocations=(),
        omitted_invocations=0,
        phase=None,
        call_path=(),
        error=None,
    )
    return receipt, diagnostics, files


def _make_failure_diagnostics(
    attempt: AssignmentAttempt,
    *,
    outcome: str,
    cleanup: str = "closed",
    error: str = "failed",
    phase: str | None = None,
    call_path: tuple[str, ...] = (),
) -> tuple[DeliveryIdentity, DeliveryDiagnostics]:
    delivery = DeliveryIdentity(attempt=attempt, delivery_id=uuid4().hex)
    diagnostics = DeliveryDiagnostics(
        delivery=delivery,
        timestamp_start=datetime(2026, 1, 1, tzinfo=UTC),
        outcome=outcome,  # type: ignore[arg-type]
        cleanup=cleanup,  # type: ignore[arg-type]
        duration_seconds=0.05,
        invocations=(),
        omitted_invocations=0,
        phase=phase,
        call_path=call_path,
        error=error,
    )
    return delivery, diagnostics


def _handles(
    admitted: tuple[AdmittedAssignment, ...], group: ModalGroupOwner
) -> tuple[ModalAssignmentHandle, ...]:
    return tuple(
        ModalAssignmentHandle(item.attempt, unit)
        for item, unit in zip(admitted, group.units, strict=True)
    )


@pytest.mark.usefixtures("unit_runtime")
def test_sequential_two_unit_group_deduplicates_carriers_resolves_in_order_and_cleans_volume(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO, logger="artisan.modal.call_owner")
    admitted, software, dispatch, carrier_digest = _setup_group(
        prepared, tmp_path, monkeypatch, count=2, shared_carrier=b"shared-input-bytes"
    )
    assert carrier_digest is not None
    volume = InMemoryVolume("vo-seq-1")
    spawn_events: list[tuple[int, bool]] = []
    expected_files_by_unit: dict[int, dict[str, bytes]] = {}
    expected_diags: dict[int, DeliveryDiagnostics] = {}

    handles_holder: list[tuple[ModalAssignmentHandle, ...]] = []

    def spawn(encoded: bytes) -> object:
        req = ModalUnitCall.model_validate_json(encoded)
        # Unit 1 MUST NOT be spawned until unit 0 has already downloaded & resolved!
        unit_0_done = handles_holder[0][0].done() if handles_holder else False
        spawn_events.append((req.unit_index, unit_0_done))
        receipt, diagnostics, files = _write_remote_delivery(
            volume,
            req.unit_index,
            admitted[req.unit_index].attempt,
            include_carrier=True,
        )
        expected_files_by_unit[req.unit_index] = files
        expected_diags[req.unit_index] = diagnostics
        reply = AssignmentReply(
            attempt=admitted[req.unit_index].attempt,
            kind="success",
            receipt=receipt,
            diagnostics=diagnostics,
        )
        outcome = InertCallResult(
            entry_id=uuid4(),
            ownership=OwnershipState.CLOSED,
            reply=reply.model_dump_json().encode(),
            retained_working=False,
        )
        return SimpleNamespace(
            object_id=f"fc-unit{req.unit_index}call",
            get=lambda: (
                ModalUnitResult(outcome=outcome, task_id=f"ta-unit{req.unit_index}task")
                .model_dump_json()
                .encode()
            ),
            cancel=Mock(),
        )

    group = ModalGroupOwner(
        admitted,
        software,
        dispatch,
        SimpleNamespace(spawn=spawn),
        volume_factory=lambda: volume,
    )
    handles = _handles(admitted, group)
    handles_holder.append(handles)
    group.start()

    receipts = [handle.result(timeout=5) for handle in handles]
    group._thread.join(timeout=5)

    # Sequential execution: unit 0 was already done before unit 1 was spawned
    assert spawn_events == [(0, False), (1, True)]

    # Single batch_upload(force=False) deduplicated the shared carrier
    assert len(volume.upload_batches) == 1
    assert volume.upload_batches[0].count(f"/inputs/carriers/{carrier_digest}.bin") == 1

    # Local staging files published and StagedDelivery bound to local staging_root
    for index, (handle, receipt) in enumerate(zip(handles, receipts, strict=True)):
        local_dir = unit_staging_directory(
            dispatch.staging_root,
            "synthetic-pipeline",
            receipt.delivery.attempt.assignment.step_run_id,
            index,
        )
        assert receipt.done_uri == str(local_dir / DONE_FILENAME)
        for name, expected_bytes in expected_files_by_unit[index].items():
            assert (local_dir / name).read_bytes() == expected_bytes
        assert handle.delivery_diagnostics() == expected_diags[index]

    # Each ModalUnitOwner logs its distinct call_id and task_id via Python logging
    assert handles[0].worker_owner is not handles[1].worker_owner
    events_by_owner: dict[str, list[dict[str, object]]] = {}
    for record in caplog.records:
        event = getattr(record, "modal_event", None)
        if isinstance(event, dict):
            events_by_owner.setdefault(str(event["owner_id"]), []).append(event)
    for index, handle in enumerate(handles):
        obs = events_by_owner[str(handle.worker_owner._owner_id)]
        call_ids = {event["call_id"] for event in obs if event.get("call_id")}
        assert call_ids == {f"fc-unit{index}call"}
        task_ids = {event["task_id"] for event in obs if event.get("task_id")}
        assert task_ids == {f"ta-unit{index}task"}
        by_phase = {event["phase"]: event for event in obs}
        assert by_phase["decode"].get("task_id") is None
        assert by_phase["core_result"]["task_id"] == f"ta-unit{index}task"
        assert by_phase["complete"]["task_id"] == f"ta-unit{index}task"

    # Volume /inputs and /outputs cleared BEFORE volume __exit__ on CLOSED group
    assert group.ownership_state() == OwnershipState.CLOSED
    assert all(h.ownership_state() == OwnershipState.CLOSED for h in handles)
    assert volume.entered
    assert volume.exited
    assert volume.removed_before_exit == [
        ("/inputs", True),
        ("/outputs", True),
        ("/callbacks", True),
        ("/progress", True),
    ]


@pytest.mark.usefixtures("unit_runtime")
def test_closed_science_failure_on_unit_0_preserves_diagnostics_and_runs_unit_1(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    admitted, software, dispatch, _ = _setup_group(
        prepared, tmp_path, monkeypatch, count=2
    )
    volume = InMemoryVolume()
    failed_delivery, failed_diags = _make_failure_diagnostics(
        admitted[0].attempt,
        outcome="science",
        error="operation raised ValueError",
        phase="execute",
        call_path=("root",),
    )

    def spawn(encoded: bytes) -> object:
        req = ModalUnitCall.model_validate_json(encoded)
        if req.unit_index == 0:
            reply = AssignmentReply(
                attempt=admitted[0].attempt,
                kind="science",
                failed_delivery=failed_delivery,
                message="operation raised ValueError",
                phase="execute",
                call_path=("root",),
                diagnostics=failed_diags,
            )
        else:
            receipt, diagnostics, _ = _write_remote_delivery(
                volume, 1, admitted[1].attempt
            )
            reply = AssignmentReply(
                attempt=admitted[1].attempt,
                kind="success",
                receipt=receipt,
                diagnostics=diagnostics,
            )
        outcome = InertCallResult(
            entry_id=uuid4(),
            ownership=OwnershipState.CLOSED,
            reply=reply.model_dump_json().encode(),
            retained_working=False,
        )
        return SimpleNamespace(
            object_id=f"fc-sci{req.unit_index}",
            get=lambda: ModalUnitResult(outcome=outcome).model_dump_json().encode(),
            cancel=Mock(),
        )

    group = ModalGroupOwner(
        admitted,
        software,
        dispatch,
        SimpleNamespace(spawn=spawn),
        volume_factory=lambda: volume,
    )
    handles = _handles(admitted, group)
    group.start()

    with pytest.raises(
        AssignmentExecutionError, match="operation raised ValueError"
    ) as exc:
        handles[0].result(timeout=5)
    assert exc.value.delivery == failed_delivery
    assert exc.value.phase == "execute"
    assert exc.value.call_path == ("root",)
    assert handles[0].delivery_diagnostics() == failed_diags

    # Unit 1 still ran and succeeded (FailurePolicy.CONTINUE parity)
    receipt_1 = handles[1].result(timeout=5)
    assert receipt_1.delivery.attempt == admitted[1].attempt
    group._thread.join(timeout=5)
    assert group.ownership_state() == OwnershipState.CLOSED
    assert volume.removed_before_exit == [
        ("/inputs", True),
        ("/outputs", True),
        ("/callbacks", True),
        ("/progress", True),
    ]


@pytest.mark.usefixtures("unit_runtime")
def test_infrastructure_failure_on_unit_0_preserves_diagnostics_and_stops_unit_1(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    admitted, software, dispatch, _ = _setup_group(
        prepared, tmp_path, monkeypatch, count=2
    )
    volume = InMemoryVolume()
    _, infra_diags = _make_failure_diagnostics(
        admitted[0].attempt,
        outcome="infrastructure",
        error="disk full",
    )
    spawned: list[int] = []

    def spawn(encoded: bytes) -> object:
        req = ModalUnitCall.model_validate_json(encoded)
        spawned.append(req.unit_index)
        reply = AssignmentReply(
            attempt=admitted[0].attempt,
            kind="infrastructure",
            message="disk full",
            diagnostics=infra_diags,
        )
        outcome = InertCallResult(
            entry_id=uuid4(),
            ownership=OwnershipState.CLOSED,
            reply=reply.model_dump_json().encode(),
            retained_working=False,
        )
        return SimpleNamespace(
            object_id="fc-infra0",
            get=lambda: ModalUnitResult(outcome=outcome).model_dump_json().encode(),
            cancel=Mock(),
        )

    group = ModalGroupOwner(
        admitted,
        software,
        dispatch,
        SimpleNamespace(spawn=spawn),
        volume_factory=lambda: volume,
    )
    handles = _handles(admitted, group)
    group.start()

    with pytest.raises(AssignmentInfrastructureError, match="disk full"):
        handles[0].result(timeout=5)
    assert handles[0].delivery_diagnostics() == infra_diags

    with pytest.raises(CancelledError):
        handles[1].result(timeout=5)
    assert spawned == [0]
    group._thread.join(timeout=5)
    assert group.ownership_state() == OwnershipState.CLOSED
    assert volume.removed_before_exit == [
        ("/inputs", True),
        ("/outputs", True),
        ("/callbacks", True),
        ("/progress", True),
    ]


@pytest.mark.usefixtures("unit_runtime")
def test_ownership_failure_on_unit_0_preserves_diagnostics_and_retains_volume(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    admitted, software, dispatch, _ = _setup_group(
        prepared, tmp_path, monkeypatch, count=2
    )
    volume = InMemoryVolume()
    _, ownership_diags = _make_failure_diagnostics(
        admitted[0].attempt,
        outcome="ownership",
        cleanup="unknown",
        error="child process survived",
    )
    spawned: list[int] = []

    def spawn(encoded: bytes) -> object:
        req = ModalUnitCall.model_validate_json(encoded)
        spawned.append(req.unit_index)
        outcome = InertCallResult(
            entry_id=uuid4(),
            ownership=OwnershipState.UNKNOWN,
            error="cleanup unresolved",
            retained_working=True,
            diagnostics=ownership_diags,
        )
        return SimpleNamespace(
            object_id="fc-own0",
            get=lambda: ModalUnitResult(outcome=outcome).model_dump_json().encode(),
            cancel=Mock(),
        )

    group = ModalGroupOwner(
        admitted,
        software,
        dispatch,
        SimpleNamespace(spawn=spawn),
        volume_factory=lambda: volume,
    )
    handles = _handles(admitted, group)
    group.start()

    with pytest.raises(CommandOwnershipError, match="cleanup unresolved"):
        handles[0].result(timeout=5)
    assert handles[0].delivery_diagnostics() == ownership_diags

    with pytest.raises(CommandOwnershipError):
        handles[1].result(timeout=5)
    assert spawned == [0]
    group._thread.join(timeout=5)
    assert group.ownership_state() == OwnershipState.UNKNOWN
    assert volume.removed_paths == []


@pytest.mark.usefixtures("unit_runtime")
def test_cancel_queued_unit_skips_it_and_cancel_finished_or_downloading_is_rejected(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    admitted, software, dispatch, _ = _setup_group(
        prepared, tmp_path, monkeypatch, count=2
    )
    unit_0_entered = threading.Event()
    unit_0_release = threading.Event()
    download_entered = threading.Event()
    download_release = threading.Event()
    spawned: list[int] = []

    def on_read(remote_path: str) -> None:
        if remote_path.startswith("/outputs/unit-0/"):
            download_entered.set()
            assert download_release.wait(5)

    volume = InMemoryVolume(on_read=on_read)

    def spawn(encoded: bytes) -> object:
        req = ModalUnitCall.model_validate_json(encoded)
        spawned.append(req.unit_index)

        def get() -> bytes:
            unit_0_entered.set()
            assert unit_0_release.wait(5)
            receipt, diagnostics, _ = _write_remote_delivery(
                volume, 0, admitted[0].attempt
            )
            reply = AssignmentReply(
                attempt=admitted[0].attempt,
                kind="success",
                receipt=receipt,
                diagnostics=diagnostics,
            )
            outcome = InertCallResult(
                entry_id=uuid4(),
                ownership=OwnershipState.CLOSED,
                reply=reply.model_dump_json().encode(),
                retained_working=False,
            )
            return ModalUnitResult(outcome=outcome).model_dump_json().encode()

        return SimpleNamespace(object_id="fc-unit0", get=get, cancel=Mock())

    group = ModalGroupOwner(
        admitted,
        software,
        dispatch,
        SimpleNamespace(spawn=spawn),
        volume_factory=lambda: volume,
    )
    handles = _handles(admitted, group)
    group.start()

    try:
        assert unit_0_entered.wait(5)
        # Cancel queued unit 1 -> CONFIRMED immediately
        ack_1 = handles[1].cancel()
        assert ack_1.status == CancellationStatus.CONFIRMED
        with pytest.raises(CancelledError):
            handles[1].result(timeout=1)

        # Allow unit 0 to enter download phase and cancel during download -> REJECTED!
        unit_0_release.set()
        assert download_entered.wait(5)
        assert handles[0].cancel().status == CancellationStatus.REJECTED
    finally:
        unit_0_release.set()
        download_release.set()

    receipt_0 = handles[0].result(timeout=5)
    assert receipt_0.delivery.attempt == admitted[0].attempt
    # Cancel after completion -> REJECTED
    assert handles[0].cancel().status == CancellationStatus.REJECTED
    group._thread.join(timeout=5)
    assert spawned == [0]
    assert group.ownership_state() == OwnershipState.CLOSED
    assert volume.removed_before_exit == [
        ("/inputs", True),
        ("/outputs", True),
        ("/callbacks", True),
        ("/progress", True),
    ]


@pytest.mark.usefixtures("unit_runtime")
@pytest.mark.parametrize("worker_closes_cleanly", [True, False])
def test_cancel_active_unit_calls_sdk_cancel_on_background_thread(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    worker_closes_cleanly: bool,
) -> None:
    admitted, software, dispatch, _ = _setup_group(
        prepared, tmp_path, monkeypatch, count=2
    )
    volume = InMemoryVolume()
    monkeypatch.setattr(unit_owner, "_CLEANUP_SECONDS", 0.3)

    entered = threading.Event()
    cancel_called = threading.Event()
    force_cancel_called = threading.Event()
    cancel_thread_id: list[int] = []
    cancel_args: list[bool] = []
    release_get = threading.Event()
    release_cancel = threading.Event()
    spawned: list[int] = []

    def spawn(encoded: bytes) -> object:
        req = ModalUnitCall.model_validate_json(encoded)
        spawned.append(req.unit_index)

        def cancel(*, terminate_containers: bool = False) -> None:
            cancel_thread_id.append(threading.get_ident())
            cancel_args.append(terminate_containers)
            if terminate_containers:
                force_cancel_called.set()
            else:
                cancel_called.set()
            if worker_closes_cleanly:
                release_get.set()
            else:
                assert release_cancel.wait(5)

        def get() -> bytes:
            entered.set()
            assert release_get.wait(5)
            if worker_closes_cleanly:
                outcome = InertCallResult(
                    entry_id=uuid4(),
                    ownership=OwnershipState.CLOSED,
                    reply=None,
                    error="Worker call cancelled after confirmed cleanup",
                    retained_working=False,
                    cancelled=True,
                )
                return ModalUnitResult(outcome=outcome).model_dump_json().encode()
            msg = "Modal InputCancellation"
            raise RuntimeError(msg)

        return SimpleNamespace(object_id="fc-active0", get=get, cancel=cancel)

    group = ModalGroupOwner(
        admitted,
        software,
        dispatch,
        SimpleNamespace(spawn=spawn),
        volume_factory=lambda: volume,
    )
    handles = _handles(admitted, group)
    group.start()

    try:
        assert entered.wait(5)
        caller_thread_id = threading.get_ident()
        ack = handles[0].cancel()
        assert cancel_called.wait(5)
        assert cancel_thread_id[0] != caller_thread_id
        if worker_closes_cleanly:
            assert ack.status == CancellationStatus.CONFIRMED
        else:
            assert ack.status == CancellationStatus.UNKNOWN
            assert force_cancel_called.wait(5)
            assert group.ownership_state() == OwnershipState.UNKNOWN
    finally:
        release_get.set()
        release_cancel.set()
        group._thread.join(timeout=5)
        for thread in group._cancel_threads:
            thread.join(timeout=5)

    if worker_closes_cleanly:
        assert cancel_args == [False]
        with pytest.raises(CancelledError):
            handles[0].result(timeout=1)
        assert group.ownership_state() == OwnershipState.CLOSED
    else:
        assert sorted(cancel_args) == [False, True]
        with pytest.raises(CommandOwnershipError):
            handles[0].result(timeout=1)
        assert spawned == [0]
        assert group.ownership_state() == OwnershipState.UNKNOWN
        assert volume.removed_paths == []


@pytest.mark.usefixtures("unit_runtime")
def test_transient_download_error_retries_into_fresh_temp_dir(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    admitted, software, dispatch, _ = _setup_group(
        prepared, tmp_path, monkeypatch, count=1
    )
    monkeypatch.setattr(unit_owner, "_DOWNLOAD_BACKOFF_SECONDS", 0.01)

    read_attempts = 0
    saw_partial_final_dir = False
    delivery_id_holder: list[str] = []

    final_dir = unit_staging_directory(
        dispatch.staging_root,
        "synthetic-pipeline",
        admitted[0].attempt.assignment.step_run_id,
        0,
    )

    def on_read(remote_path: str) -> None:
        nonlocal read_attempts, saw_partial_final_dir
        if remote_path.endswith("exports.parquet"):
            read_attempts += 1
            if read_attempts <= 2:
                if delivery_id_holder and final_dir.exists():
                    saw_partial_final_dir = True
                msg = "transient volume read timeout"
                raise OSError(msg)

    volume = InMemoryVolume(on_read=on_read)

    def spawn(encoded: bytes) -> object:
        req = ModalUnitCall.model_validate_json(encoded)
        receipt, diagnostics, _ = _write_remote_delivery(
            volume, req.unit_index, admitted[0].attempt
        )
        delivery_id_holder.append(receipt.delivery.delivery_id)
        reply = AssignmentReply(
            attempt=admitted[0].attempt,
            kind="success",
            receipt=receipt,
            diagnostics=diagnostics,
        )
        outcome = InertCallResult(
            entry_id=uuid4(),
            ownership=OwnershipState.CLOSED,
            reply=reply.model_dump_json().encode(),
            retained_working=False,
        )
        return SimpleNamespace(
            object_id="fc-retry0",
            get=lambda: ModalUnitResult(outcome=outcome).model_dump_json().encode(),
            cancel=Mock(),
        )

    group = ModalGroupOwner(
        admitted,
        software,
        dispatch,
        SimpleNamespace(spawn=spawn),
        volume_factory=lambda: volume,
    )
    (handle,) = _handles(admitted, group)
    group.start()

    receipt = handle.result(timeout=5)
    group._thread.join(timeout=5)
    assert read_attempts == 3
    assert not saw_partial_final_dir
    assert (final_dir / DONE_FILENAME).is_file()
    assert receipt.done_uri == str(final_dir / DONE_FILENAME)
    # Zero leftover temp download dirs in staging_root
    leftover = [
        p for p in dispatch.staging_root.iterdir() if p.name.startswith(".download-")
    ]
    assert leftover == []
    assert group.ownership_state() == OwnershipState.CLOSED


@pytest.mark.usefixtures("unit_runtime")
@pytest.mark.parametrize(
    "tamper", ["done_owner", "parquet", "carrier", "extra_file", "missing_file"]
)
def test_output_tamper_fails_verification_before_publishing(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    tamper: str,
) -> None:
    admitted, software, dispatch, _ = _setup_group(
        prepared, tmp_path, monkeypatch, count=1
    )
    volume = InMemoryVolume()
    delivery_id_holder: list[str] = []

    def spawn(encoded: bytes) -> object:
        req = ModalUnitCall.model_validate_json(encoded)
        receipt, diagnostics, files = _write_remote_delivery(
            volume,
            req.unit_index,
            admitted[0].attempt,
            include_carrier=(tamper == "carrier"),
        )
        delivery_id = receipt.delivery.delivery_id
        delivery_id_holder.append(delivery_id)
        prefix = f"/outputs/unit-0/{delivery_id}"
        if tamper == "done_owner":
            parsed = json.loads(volume.files[f"{prefix}/{DONE_FILENAME}"])
            parsed["unit_id"] = uuid4().hex
            volume.files[f"{prefix}/{DONE_FILENAME}"] = canonical_json_bytes(parsed)
        elif tamper == "parquet":
            volume.files[f"{prefix}/exports.parquet"] = b"tampered-parquet-bytes"
        elif tamper == "carrier":
            carrier_name = next(name for name in files if name.startswith("carrier-"))
            volume.files[f"{prefix}/{carrier_name}"] = b"x" * len(files[carrier_name])
        elif tamper == "missing_file":
            del volume.files[f"{prefix}/exports.parquet"]
        else:
            volume.files[f"{prefix}/unexpected.bin"] = b"injected-file"

        reply = AssignmentReply(
            attempt=admitted[0].attempt,
            kind="success",
            receipt=receipt,
            diagnostics=diagnostics,
        )
        outcome = InertCallResult(
            entry_id=uuid4(),
            ownership=OwnershipState.CLOSED,
            reply=reply.model_dump_json().encode(),
            retained_working=False,
        )
        return SimpleNamespace(
            object_id="fc-tamper0",
            get=lambda: ModalUnitResult(outcome=outcome).model_dump_json().encode(),
            cancel=Mock(),
        )

    group = ModalGroupOwner(
        admitted,
        software,
        dispatch,
        SimpleNamespace(spawn=spawn),
        volume_factory=lambda: volume,
    )
    (handle,) = _handles(admitted, group)
    group.start()

    with pytest.raises(StoreIntegrityError):
        handle.result(timeout=5)
    group._thread.join(timeout=5)

    # Delivery directory must NOT have been published into staging_root!
    final_dir = unit_staging_directory(
        dispatch.staging_root,
        "synthetic-pipeline",
        admitted[0].attempt.assignment.step_run_id,
        0,
    )
    assert not (final_dir / DONE_FILENAME).exists()
    leftover = [
        p for p in dispatch.staging_root.iterdir() if p.name.startswith(".download-")
    ]
    assert leftover == []
    assert group.ownership_state() == OwnershipState.CLOSED


@pytest.mark.parametrize(
    "bad_name", ["", ".", "..", "a/b", "a\\b", "../escape", "/abs"]
)
def test_owner_flat_filename_rejects_traversal_and_separators(bad_name: str) -> None:
    with pytest.raises(ValueError, match="single path segment"):
        unit_owner._validate_flat_filename(bad_name)


@pytest.mark.parametrize(
    "bad_rel",
    ["", ".", "..", "../escape.bin", "sub/../../escape.bin", "/abs", "a\\b"],
)
def test_owner_confined_path_rejects_escaping_and_absolute_paths(
    tmp_path: Path, bad_rel: str
) -> None:
    with pytest.raises(ValueError, match="relative|escapes"):
        unit_owner._confined_path(tmp_path, bad_rel)


@pytest.mark.parametrize(
    ("entry_path", "entry_type", "error_type"),
    [
        ("outputs/unit-0/deliv/link.parquet", 3, StoreIntegrityError),
        ("outputs/unit-0/deliv/../escape.parquet", 1, ValueError),
        ("outputs/unit-0/other/exports.parquet", 1, StoreIntegrityError),
        ("outputs/unit-0/deliv/sub\\escape.parquet", 1, ValueError),
    ],
)
def test_list_remote_files_rejects_symlinks_and_traversal_entries(
    tmp_path: Path,
    entry_path: str,
    entry_type: int,
    error_type: type[Exception],
) -> None:
    volume = SimpleNamespace(
        listdir=lambda _path, recursive=False: [
            SimpleNamespace(path=entry_path, type=entry_type, mtime=0, size=1)
        ]
    )
    with pytest.raises(error_type):
        unit_owner._list_remote_files(volume, "/outputs/unit-0/deliv", tmp_path)


@pytest.mark.usefixtures("unit_runtime")
def test_request_close_returns_near_deadline_with_blocked_sdk_cancel_and_skips_queued(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    admitted, software, dispatch, _ = _setup_group(
        prepared, tmp_path, monkeypatch, count=2
    )
    volume = InMemoryVolume()
    entered = threading.Event()
    cancel_started = threading.Event()
    force_cancel_started = threading.Event()
    cancel_args: list[bool] = []
    release_cancel = threading.Event()
    release_get = threading.Event()
    spawned: list[int] = []

    def spawn(encoded: bytes) -> object:
        req = ModalUnitCall.model_validate_json(encoded)
        spawned.append(req.unit_index)

        def cancel(*, terminate_containers: bool = False) -> None:
            cancel_args.append(terminate_containers)
            if terminate_containers:
                force_cancel_started.set()
            else:
                cancel_started.set()
            assert release_cancel.wait(5)

        def get() -> bytes:
            entered.set()
            assert release_get.wait(5)
            msg = "Modal call aborted"
            raise RuntimeError(msg)

        return SimpleNamespace(object_id="fc-close0", get=get, cancel=cancel)

    group = ModalGroupOwner(
        admitted,
        software,
        dispatch,
        SimpleNamespace(spawn=spawn),
        volume_factory=lambda: volume,
    )
    handles = _handles(admitted, group)
    group.start()

    try:
        assert entered.wait(5)
        started = time.monotonic()
        deadline = started + 0.15
        handles[0].worker_owner.request_close(deadline)
        elapsed = time.monotonic() - started
        assert elapsed < 1.0
        assert cancel_started.wait(2)
        assert force_cancel_started.wait(2)
        # Repeat request_close must not fire a duplicate forced cancel.
        handles[0].worker_owner.request_close(time.monotonic() + 0.05)
        assert group.ownership_state() == OwnershipState.UNKNOWN
        assert handles[0].ownership_state() == OwnershipState.UNKNOWN
        assert handles[1].done()
        with pytest.raises(CancelledError):
            handles[1].result(timeout=1)
        assert handles[1].cancel().status == CancellationStatus.UNKNOWN
    finally:
        release_get.set()
        release_cancel.set()
        group._thread.join(timeout=5)
        for thread in group._cancel_threads:
            thread.join(timeout=5)

    assert spawned == [0]
    assert sorted(cancel_args) == [False, True]
    with pytest.raises(CommandOwnershipError):
        handles[0].result(timeout=1)
    assert group.ownership_state() == OwnershipState.UNKNOWN
    assert volume.removed_paths == []


@pytest.mark.usefixtures("unit_runtime")
def test_cancel_queued_unit_after_unknown_returns_unknown_and_ownership_error(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    admitted, software, dispatch, _ = _setup_group(
        prepared, tmp_path, monkeypatch, count=2
    )
    group = ModalGroupOwner(admitted, software, dispatch, Mock())
    handles = _handles(admitted, group)
    with group._lock:
        group._unknown = True
    ack = handles[1].cancel()
    assert ack.status == CancellationStatus.UNKNOWN
    with pytest.raises(CommandOwnershipError):
        handles[1].result(timeout=0)


def test_owner_logs_task_id_and_redacts_sensitive_values(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.INFO, logger="artisan.modal.call_owner")
    secret = "quoted ' value \\ token"
    admitted, software, dispatch, _ = _setup_group(
        prepared, tmp_path, monkeypatch, count=1, runtime_env={"SECRET": secret}
    )
    group = ModalGroupOwner(admitted, software, dispatch, Mock())
    owner = group.units[0]
    owner._set_call_id("fc-01OWNER")
    owner._set_task_id(None)
    owner._set_task_id("not-a-task-id")
    owner._observe("decode")
    owner._set_task_id("ta-01OWNER99")
    owner._observe(
        "failed",
        error=ValueError(
            f"failure {secret} escaped {json.dumps(secret)} "
            "https://user:uri-secret@example.test/path?token=capability"
        ),
    )
    events = [
        getattr(record, "modal_event", None)
        for record in caplog.records
        if isinstance(getattr(record, "modal_event", None), dict)
    ]
    assert [event.get("task_id") for event in events] == [None, "ta-01OWNER99"]
    assert events[1]["call_id"] == "fc-01OWNER"
    assert events[1]["error_type"] == "ValueError"
    logged = json.dumps(events[1]) + " " + caplog.records[-1].getMessage()
    assert not any(
        value in logged for value in (secret, "quoted", "uri-secret", "capability")
    )


@pytest.mark.usefixtures("unit_runtime")
@pytest.mark.parametrize(
    "case", ["success", "upload_failure", "unknown_ownership", "gpu_mismatch"]
)
def test_owner_logging_propagates_gpu_host_across_unit_outcomes(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    case: str,
) -> None:
    caplog.set_level(logging.INFO, logger="artisan.modal.call_owner")
    host = ObservedGPUHost(
        device_count=1,
        driver_version="570.133.20",
        device_models=("NVIDIA A100-SXM4-80GB",),
    )

    admitted, software, dispatch, _ = _setup_group(
        prepared, tmp_path, monkeypatch, count=1
    )
    volume = InMemoryVolume("vo-gpu-host")

    def spawn(encoded: bytes) -> object:
        ModalUnitCall.model_validate_json(encoded)
        attempt = admitted[0].attempt
        if case == "success":
            receipt, diagnostics, _ = _write_remote_delivery(volume, 0, attempt)
            diagnostics = diagnostics.model_copy(update={"gpu_host": host})
            reply = AssignmentReply(
                attempt=attempt,
                kind="success",
                receipt=receipt,
                diagnostics=diagnostics,
            )
            outcome = InertCallResult(
                entry_id=uuid4(),
                ownership=OwnershipState.CLOSED,
                reply=reply.model_dump_json().encode(),
                retained_working=False,
            )
        elif case == "upload_failure":
            reply = AssignmentReply(
                attempt=attempt,
                kind="infrastructure",
                message="Modal output upload failed: OSError: failed",
                diagnostics=None,
            )
            outcome = InertCallResult(
                entry_id=uuid4(),
                ownership=OwnershipState.CLOSED,
                reply=reply.model_dump_json().encode(),
                retained_working=False,
            )
        elif case == "gpu_mismatch":
            reply = AssignmentReply(
                attempt=attempt,
                kind="infrastructure",
                message=(
                    "GPUProfileMismatchError: Modal GPU software changed after "
                    "current qualification: device_classes(('NVIDIA A100-40GB',)->"
                    "('NVIDIA A100-80GB',))"
                ),
                diagnostics=None,
            )
            outcome = InertCallResult(
                entry_id=uuid4(),
                ownership=OwnershipState.CLOSED,
                reply=reply.model_dump_json().encode(),
                retained_working=False,
            )
        else:
            _, unknown_diag = _make_failure_diagnostics(
                attempt,
                outcome="ownership",
                cleanup="unknown",
                error="command ownership lost",
            )
            unknown_diag = unknown_diag.model_copy(update={"gpu_host": host})
            outcome = InertCallResult(
                entry_id=uuid4(),
                ownership=OwnershipState.UNKNOWN,
                error="Worker cleanup could not be confirmed",
                retained_working=True,
                diagnostics=unknown_diag,
            )

        unit_result = ModalUnitResult(
            outcome=outcome, task_id="ta-01GPUHOST99", gpu_host=host
        )
        return SimpleNamespace(
            object_id="fc-gpuhost0",
            get=lambda: unit_result.model_dump_json().encode(),
            cancel=Mock(),
        )

    group = ModalGroupOwner(
        admitted,
        software,
        dispatch,
        SimpleNamespace(spawn=spawn),
        volume_factory=lambda: volume,
    )
    (handle,) = _handles(admitted, group)
    group.start()
    if case == "success":
        handle.result(timeout=5)
    elif case == "unknown_ownership":
        with pytest.raises(CommandOwnershipError):
            handle.result(timeout=5)
    else:
        with pytest.raises(RuntimeError):
            handle.result(timeout=5)
    group._thread.join(timeout=5)

    obs = [
        getattr(record, "modal_event", None)
        for record in caplog.records
        if isinstance(getattr(record, "modal_event", None), dict)
    ]
    core_and_after = [
        event
        for event in obs
        if event["phase"] in {"core_result", "complete", "failed"}
    ]
    assert core_and_after
    assert all(
        event.get("gpu_host") == host.model_dump(mode="json")
        for event in core_and_after
    )
    assert all(event.get("task_id") == "ta-01GPUHOST99" for event in core_and_after)
    if case in {"success", "unknown_ownership"}:
        diag = handle.delivery_diagnostics()
        assert diag is not None
        assert diag.gpu_host == host
    encoded_obs = json.dumps(obs)
    assert "GPU-" not in encoded_obs
    assert "/driver/" not in encoded_obs


@pytest.mark.usefixtures("unit_runtime")
@pytest.mark.parametrize(
    "error_factory",
    [
        lambda: __import__(
            "modal.exception", fromlist=["ConnectionError"]
        ).ConnectionError("transient drop"),
        lambda: __import__("modal.exception", fromlist=["ServiceError"]).ServiceError(
            "503 unavailable"
        ),
        lambda: __import__("modal.exception", fromlist=["InternalError"]).InternalError(
            "500 internal"
        ),
        lambda: __import__(
            "grpclib.exceptions", fromlist=["StreamTerminatedError"]
        ).StreamTerminatedError("stream reset"),
    ],
    ids=["connection", "service", "internal", "stream_terminated"],
)
def test_transient_poll_errors_retry_without_respawning_and_log_retries(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    error_factory: object,
) -> None:
    caplog.set_level(logging.INFO, logger="artisan.modal.call_owner")
    admitted, software, dispatch, _ = _setup_group(
        prepared, tmp_path, monkeypatch, count=1
    )
    monkeypatch.setattr(unit_owner, "_POLL_RETRY_BUDGET_SECONDS", 5.0)
    monkeypatch.setattr(unit_owner, "_POLL_INITIAL_BACKOFF_SECONDS", 0.005)
    monkeypatch.setattr(unit_owner, "_POLL_MAX_BACKOFF_SECONDS", 0.01)
    volume = InMemoryVolume("vo-poll-retry")
    spawn_count = 0
    get_count = 0

    def spawn(encoded: bytes) -> object:
        nonlocal spawn_count
        spawn_count += 1
        ModalUnitCall.model_validate_json(encoded)
        receipt, diagnostics, _ = _write_remote_delivery(volume, 0, admitted[0].attempt)
        reply = AssignmentReply(
            attempt=admitted[0].attempt,
            kind="success",
            receipt=receipt,
            diagnostics=diagnostics,
        )
        outcome = InertCallResult(
            entry_id=uuid4(),
            ownership=OwnershipState.CLOSED,
            reply=reply.model_dump_json().encode(),
            retained_working=False,
        )
        payload = ModalUnitResult(outcome=outcome).model_dump_json().encode()

        def get() -> bytes:
            nonlocal get_count
            get_count += 1
            if get_count <= 2:
                raise error_factory()  # type: ignore[operator]
            return payload

        return SimpleNamespace(object_id="fc-retry1", get=get, cancel=Mock())

    group = ModalGroupOwner(
        admitted,
        software,
        dispatch,
        SimpleNamespace(spawn=spawn),
        volume_factory=lambda: volume,
    )
    (handle,) = _handles(admitted, group)
    group.start()

    receipt = handle.result(timeout=5)
    group._thread.join(timeout=5)
    assert receipt.delivery.attempt == admitted[0].attempt
    assert spawn_count == 1
    assert get_count == 3
    assert group.ownership_state() == OwnershipState.CLOSED
    retries = [
        event
        for record in caplog.records
        if isinstance((event := getattr(record, "modal_event", None)), dict)
        and event["phase"] == "receive_retry"
    ]
    assert len(retries) == 2
    assert all(event.get("error_type") is not None for event in retries)


@pytest.mark.usefixtures("unit_runtime")
def test_transient_poll_backoff_wakes_immediately_on_cancel_and_honors_close_deadline(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    import modal.exception

    caplog.set_level(logging.INFO, logger="artisan.modal.call_owner")

    admitted, software, dispatch, _ = _setup_group(
        prepared, tmp_path, monkeypatch, count=1
    )
    monkeypatch.setattr(unit_owner, "_POLL_RETRY_BUDGET_SECONDS", 30.0)
    monkeypatch.setattr(unit_owner, "_POLL_INITIAL_BACKOFF_SECONDS", 10.0)
    monkeypatch.setattr(unit_owner, "_POLL_MAX_BACKOFF_SECONDS", 15.0)
    volume = InMemoryVolume("vo-poll-cancel")
    first_error = threading.Event()
    get_count = 0

    def spawn(encoded: bytes) -> object:
        ModalUnitCall.model_validate_json(encoded)

        def get() -> bytes:
            nonlocal get_count
            get_count += 1
            first_error.set()
            msg = "transient disconnect"
            raise modal.exception.ConnectionError(msg)

        return SimpleNamespace(object_id="fc-backoff0", get=get, cancel=Mock())

    group = ModalGroupOwner(
        admitted,
        software,
        dispatch,
        SimpleNamespace(spawn=spawn),
        volume_factory=lambda: volume,
    )
    (handle,) = _handles(admitted, group)
    group.start()

    assert first_error.wait(5)
    wait_until = time.monotonic() + 5
    while time.monotonic() < wait_until:
        if any(
            isinstance((event := getattr(record, "modal_event", None)), dict)
            and event["phase"] == "receive_retry"
            for record in list(caplog.records)
        ):
            break
        time.sleep(0.005)
    started = time.monotonic()
    handle.worker_owner.request_close(started + 0.25)
    elapsed = time.monotonic() - started
    group._thread.join(timeout=5)
    assert elapsed < 1.0
    assert get_count == 1
    assert group.ownership_state() == OwnershipState.UNKNOWN
    with pytest.raises(CommandOwnershipError):
        handle.result(timeout=1)


@pytest.mark.usefixtures("unit_runtime")
def test_transient_poll_budget_exhaustion_settles_unknown_and_retains_volume(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    import modal.exception

    caplog.set_level(logging.INFO, logger="artisan.modal.call_owner")

    admitted, software, dispatch, _ = _setup_group(
        prepared, tmp_path, monkeypatch, count=1
    )
    monkeypatch.setattr(unit_owner, "_POLL_RETRY_BUDGET_SECONDS", 0.05)
    monkeypatch.setattr(unit_owner, "_POLL_INITIAL_BACKOFF_SECONDS", 0.01)
    monkeypatch.setattr(unit_owner, "_POLL_MAX_BACKOFF_SECONDS", 0.02)
    volume = InMemoryVolume("vo-poll-exhaust")
    spawn_count = 0
    get_count = 0

    def spawn(encoded: bytes) -> object:
        nonlocal spawn_count
        spawn_count += 1
        ModalUnitCall.model_validate_json(encoded)

        def get() -> bytes:
            nonlocal get_count
            get_count += 1
            msg = "persistent outage"
            raise modal.exception.ConnectionError(msg)

        return SimpleNamespace(object_id="fc-exhaust0", get=get, cancel=Mock())

    group = ModalGroupOwner(
        admitted,
        software,
        dispatch,
        SimpleNamespace(spawn=spawn),
        volume_factory=lambda: volume,
    )
    (handle,) = _handles(admitted, group)
    group.start()

    with pytest.raises(CommandOwnershipError):
        handle.result(timeout=5)
    group._thread.join(timeout=5)
    assert spawn_count == 1
    assert get_count >= 2
    assert group.ownership_state() == OwnershipState.UNKNOWN
    assert volume.removed_paths == []
    phases = [
        event["phase"]
        for record in caplog.records
        if isinstance((event := getattr(record, "modal_event", None)), dict)
    ]
    assert "receive_retry" in phases
    assert "failed" in phases


@pytest.mark.usefixtures("unit_runtime")
@pytest.mark.parametrize(
    "error_factory",
    [
        lambda: __import__("modal.exception", fromlist=["RemoteError"]).RemoteError(
            "cancelled"
        ),
        lambda: __import__(
            "modal.exception", fromlist=["FunctionTimeoutError"]
        ).FunctionTimeoutError("timeout"),
    ],
    ids=["remote_error", "function_timeout"],
)
def test_non_transient_poll_error_does_not_retry(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    error_factory: object,
) -> None:
    caplog.set_level(logging.INFO, logger="artisan.modal.call_owner")
    admitted, software, dispatch, _ = _setup_group(
        prepared, tmp_path, monkeypatch, count=1
    )
    monkeypatch.setattr(unit_owner, "_POLL_RETRY_BUDGET_SECONDS", 5.0)
    monkeypatch.setattr(unit_owner, "_POLL_INITIAL_BACKOFF_SECONDS", 0.01)
    volume = InMemoryVolume("vo-poll-nontransient")
    get_count = 0

    def spawn(encoded: bytes) -> object:
        ModalUnitCall.model_validate_json(encoded)

        def get() -> bytes:
            nonlocal get_count
            get_count += 1
            raise error_factory()  # type: ignore[operator]

        return SimpleNamespace(object_id="fc-nontransient0", get=get, cancel=Mock())

    group = ModalGroupOwner(
        admitted,
        software,
        dispatch,
        SimpleNamespace(spawn=spawn),
        volume_factory=lambda: volume,
    )
    (handle,) = _handles(admitted, group)
    group.start()

    with pytest.raises(CommandOwnershipError):
        handle.result(timeout=5)
    group._thread.join(timeout=5)
    assert get_count == 1
    assert group.ownership_state() == OwnershipState.UNKNOWN
    assert not any(
        isinstance((event := getattr(record, "modal_event", None)), dict)
        and event["phase"] == "receive_retry"
        for record in caplog.records
    )


@pytest.mark.usefixtures("unit_runtime")
@pytest.mark.parametrize("trigger", ["get_error", "unknown_outcome"])
def test_unknown_unit_outcome_escalates_forced_sdk_cancel_once(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    trigger: str,
) -> None:
    import modal.exception

    admitted, software, dispatch, _ = _setup_group(
        prepared, tmp_path, monkeypatch, count=1
    )
    volume = InMemoryVolume("vo-force-cancel")
    cancel_mock = Mock()

    def spawn(encoded: bytes) -> object:
        ModalUnitCall.model_validate_json(encoded)

        def get() -> bytes:
            if trigger == "get_error":
                msg = "Function call was cancelled by user or a failure."
                raise modal.exception.RemoteError(msg)
            outcome = InertCallResult(
                entry_id=uuid4(),
                ownership=OwnershipState.UNKNOWN,
                error="cleanup unresolved",
                retained_working=True,
            )
            return ModalUnitResult(outcome=outcome).model_dump_json().encode()

        return SimpleNamespace(object_id="fc-force0", get=get, cancel=cancel_mock)

    group = ModalGroupOwner(
        admitted,
        software,
        dispatch,
        SimpleNamespace(spawn=spawn),
        volume_factory=lambda: volume,
    )
    (handle,) = _handles(admitted, group)
    group.start()

    with pytest.raises(CommandOwnershipError):
        handle.result(timeout=5)
    group._thread.join(timeout=5)
    handle.worker_owner.request_close(time.monotonic() + 0.1)
    for thread in group._cancel_threads:
        thread.join(timeout=5)

    assert group.ownership_state() == OwnershipState.UNKNOWN
    assert [call.kwargs for call in cancel_mock.call_args_list] == [
        {"terminate_containers": True}
    ]


@pytest.mark.usefixtures("unit_runtime")
def test_pre_submission_preparation_failure_raises_assignment_infrastructure_error(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    admitted, software, dispatch, _ = _setup_group(
        prepared, tmp_path, monkeypatch, count=2
    )
    volume = InMemoryVolume("vo-prep-fail")
    spawn_mock = Mock()

    def failing_prepare_call(*_args: object, **_kwargs: object) -> object:
        msg = "local staging unavailable"
        raise OSError(msg)

    monkeypatch.setattr(unit_owner, "prepare_call", failing_prepare_call)
    group = ModalGroupOwner(
        admitted,
        software,
        dispatch,
        SimpleNamespace(spawn=spawn_mock),
        volume_factory=lambda: volume,
    )
    handles = _handles(admitted, group)
    group.start()

    with pytest.raises(
        AssignmentInfrastructureError, match="Modal unit preparation failed"
    ):
        handles[0].result(timeout=5)
    with pytest.raises(CancelledError):
        handles[1].result(timeout=5)
    group._thread.join(timeout=5)
    spawn_mock.assert_not_called()
    assert group.ownership_state() == OwnershipState.CLOSED


@pytest.mark.usefixtures("unit_runtime")
def test_closed_unit_does_not_receive_forced_cancel_during_downloading_or_later_unknown(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Scenario A: cancel_unit starts while running, then unit settles CLOSED and
    # blocks in downloading until cancel_unit times out -> no terminate_containers=True.
    admitted, software, dispatch, _ = _setup_group(
        prepared, tmp_path / "case_a", monkeypatch, count=1
    )
    monkeypatch.setattr(unit_owner, "_CLEANUP_SECONDS", 0.15)
    in_get = threading.Event()
    release_get = threading.Event()
    in_download = threading.Event()
    release_download = threading.Event()
    cancel_args_a: list[bool] = []

    def on_read(remote_path: str) -> None:
        if remote_path.startswith("/outputs/unit-0/"):
            in_download.set()
            assert release_download.wait(5)

    volume_a = InMemoryVolume("vo-closed-dl", on_read=on_read)

    def spawn_a(encoded: bytes) -> object:
        ModalUnitCall.model_validate_json(encoded)

        def cancel(*, terminate_containers: bool = False) -> None:
            cancel_args_a.append(terminate_containers)
            release_get.set()

        def get() -> bytes:
            in_get.set()
            assert release_get.wait(5)
            receipt, diagnostics, _ = _write_remote_delivery(
                volume_a, 0, admitted[0].attempt
            )
            reply = AssignmentReply(
                attempt=admitted[0].attempt,
                kind="success",
                receipt=receipt,
                diagnostics=diagnostics,
            )
            outcome = InertCallResult(
                entry_id=uuid4(),
                ownership=OwnershipState.CLOSED,
                reply=reply.model_dump_json().encode(),
                retained_working=False,
            )
            return ModalUnitResult(outcome=outcome).model_dump_json().encode()

        return SimpleNamespace(object_id="fc-dl0", get=get, cancel=cancel)

    group_a = ModalGroupOwner(
        admitted,
        software,
        dispatch,
        SimpleNamespace(spawn=spawn_a),
        volume_factory=lambda: volume_a,
    )
    (handle_a,) = _handles(admitted, group_a)
    group_a.start()
    try:
        assert in_get.wait(5)
        ack = handle_a.cancel()
        assert in_download.wait(5)
        assert ack.status == CancellationStatus.UNKNOWN
        handle_a.worker_owner.request_close(time.monotonic() + 0.05)
    finally:
        release_get.set()
        release_download.set()
        group_a._thread.join(timeout=5)
        for thread in group_a._cancel_threads:
            thread.join(timeout=5)
    assert cancel_args_a == [False]

    # Scenario B: unit 0 finishes CLOSED, then unit 1 ends UNKNOWN and request_close
    # runs -> unit 0's call is never force-cancelled; only unit 1's call is.
    admitted_b, software_b, dispatch_b, _ = _setup_group(
        prepared, tmp_path / "case_b", monkeypatch, count=2
    )
    volume_b = InMemoryVolume("vo-closed-then-unknown")
    cancel_unit_0 = Mock()
    cancel_unit_1 = Mock()

    def spawn_b(encoded: bytes) -> object:
        req = ModalUnitCall.model_validate_json(encoded)
        if req.unit_index == 0:
            receipt, diagnostics, _ = _write_remote_delivery(
                volume_b, 0, admitted_b[0].attempt
            )
            reply = AssignmentReply(
                attempt=admitted_b[0].attempt,
                kind="success",
                receipt=receipt,
                diagnostics=diagnostics,
            )
            outcome = InertCallResult(
                entry_id=uuid4(),
                ownership=OwnershipState.CLOSED,
                reply=reply.model_dump_json().encode(),
                retained_working=False,
            )
            return SimpleNamespace(
                object_id="fc-u0ok",
                get=lambda: ModalUnitResult(outcome=outcome).model_dump_json().encode(),
                cancel=cancel_unit_0,
            )
        outcome_u1 = InertCallResult(
            entry_id=uuid4(),
            ownership=OwnershipState.UNKNOWN,
            error="cleanup unresolved",
            retained_working=True,
        )
        return SimpleNamespace(
            object_id="fc-u1unk",
            get=lambda: ModalUnitResult(outcome=outcome_u1).model_dump_json().encode(),
            cancel=cancel_unit_1,
        )

    group_b = ModalGroupOwner(
        admitted_b,
        software_b,
        dispatch_b,
        SimpleNamespace(spawn=spawn_b),
        volume_factory=lambda: volume_b,
    )
    handles_b = _handles(admitted_b, group_b)
    group_b.start()
    assert handles_b[0].result(timeout=5).delivery.attempt == admitted_b[0].attempt
    with pytest.raises(CommandOwnershipError):
        handles_b[1].result(timeout=5)
    group_b._thread.join(timeout=5)
    handles_b[0].worker_owner.request_close(time.monotonic() + 0.1)
    for thread in group_b._cancel_threads:
        thread.join(timeout=5)

    cancel_unit_0.assert_not_called()
    assert [call.kwargs for call in cancel_unit_1.call_args_list] == [
        {"terminate_containers": True}
    ]


@pytest.mark.usefixtures("unit_runtime")
def test_request_close_timeout_during_in_flight_spawn_escalates_forced_cancel(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    admitted, software, dispatch, _ = _setup_group(
        prepared, tmp_path, monkeypatch, count=1
    )
    volume = InMemoryVolume("vo-spawn-timeout")
    in_spawn = threading.Event()
    release_spawn = threading.Event()
    cancel_mock = Mock()
    release_get = threading.Event()

    def spawn(encoded: bytes) -> object:
        ModalUnitCall.model_validate_json(encoded)
        in_spawn.set()
        assert release_spawn.wait(5)

        def get() -> bytes:
            assert release_get.wait(5)
            msg = "aborted after forced cancel"
            raise RuntimeError(msg)

        return SimpleNamespace(object_id="fc-late0", get=get, cancel=cancel_mock)

    group = ModalGroupOwner(
        admitted,
        software,
        dispatch,
        SimpleNamespace(spawn=spawn),
        volume_factory=lambda: volume,
    )
    (handle,) = _handles(admitted, group)
    group.start()

    try:
        assert in_spawn.wait(5)
        handle.worker_owner.request_close(time.monotonic() + 0.1)
        assert group.ownership_state() == OwnershipState.UNKNOWN
        cancel_mock.assert_not_called()
    finally:
        release_spawn.set()
        release_get.set()
        group._thread.join(timeout=5)
        for thread in group._cancel_threads:
            thread.join(timeout=5)

    with pytest.raises(CommandOwnershipError):
        handle.result(timeout=1)
    assert [call.kwargs for call in cancel_mock.call_args_list] == [
        {"terminate_containers": True}
    ]


@pytest.mark.parametrize(
    "kwargs",
    [
        {"budget_seconds": -1.0},
        {"budget_seconds": float("nan")},
        {"budget_seconds": float("inf")},
        {"initial_backoff_seconds": 0.0},
        {"initial_backoff_seconds": -0.5},
        {"initial_backoff_seconds": float("nan")},
        {"initial_backoff_seconds": 2.0, "max_backoff_seconds": 1.0},
        {"max_backoff_seconds": float("inf")},
    ],
)
def test_poll_call_result_validates_backoff_and_budget_bounds(
    kwargs: dict[str, float],
) -> None:
    call = SimpleNamespace(get=Mock(side_effect=AssertionError("must not poll")))
    with pytest.raises(ValueError, match="Poll"):
        unit_owner._poll_call_result(call, **kwargs)
    call.get.assert_not_called()
