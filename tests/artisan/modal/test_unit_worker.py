"""Single-unit Modal worker: lease enforcement, transfer staging, tamper detection, and cleanup."""

from __future__ import annotations

import hashlib
import threading
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import Mock
from uuid import uuid4

import pytest
from conftest import InMemoryVolume
from pydantic import ValidationError

from artisan.modal import gpu, runtime, transport, unit_worker
from artisan.modal.bindings import ModalFunctionRuntime, PreparedModalImage
from artisan.modal.transport import ModalCall
from artisan.modal.unit_worker import ModalUnitCall, ModalUnitResult, invoke_unit
from artisan.operations.examples.data_generator import DataGenerator
from artisan.orchestration.runner_api import (
    AssignmentAttempt,
    AssignmentReply,
    AssignmentReplyContext,
    CommandOwnershipError,
    CuratorAdmissionReference,
    CuratorReplyContext,
    Environment,
    InertCallResult,
    NativeGPUAllocation,
    ObservedGPUHost,
    OwnershipState,
    SealedDelivery,
    WorkerTransportHeader,
    compile_definition,
    load_staged_admission,
)
from artisan.schemas.artifact.csv import CSVArtifact
from artisan.schemas.artifact.external_descriptor import (
    ExternalFile,
    ExternalFilesDescriptor,
    PreparedExternalFiles,
    expected_receipt_digest,
)
from artisan.schemas.execution.admission import (
    AdmissionRecord,
    AdmissionReference,
    ManagedCarrier,
)
from artisan.schemas.execution.assignment import (
    DeliveryIdentity,
    SuccessfulDelivery,
)
from artisan.schemas.execution.delivery_diagnostics import DeliveryDiagnostics
from artisan.schemas.execution.external_access import (
    ExternalAccessBinding,
    ExternalAccessMount,
    ExternalAccessRecord,
)
from artisan.schemas.execution.retained_result import (
    ExternalCarrier,
    RetainedTableFile,
    StagedResultManifest,
)
from artisan.schemas.provenance.occurrence import OccurrenceAddress
from artisan.schemas.provenance.projection import BoundaryProjection
from artisan.storage.core.store_format import initialize_retained_store
from artisan.storage.io.admission import admission_directory, publish_admission
from artisan.storage.io.retained_seal import RETAINED_SEAL_FILENAME
from artisan.utils.hashing import canonical_json_bytes, compute_content_digest


def _make_call(
    image: PreparedModalImage,
    attempt: AssignmentAttempt,
    *,
    preserve_working: bool = False,
    sensitive_values: tuple[str, ...] = (),
) -> ModalCall:
    payload = b"opaque unit payload"
    header = WorkerTransportHeader(
        compatibility=image.startup.worker.compatibility,
        payload_sha256=hashlib.sha256(payload).hexdigest(),
    )
    context = AssignmentReplyContext(
        attempt=attempt,
        payload_sha256=header.payload_sha256,
        sensitive_values=sensitive_values,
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
        preserve_working=preserve_working,
    )


def _empty_boundary() -> BoundaryProjection:
    return BoundaryProjection(
        boundary_inputs=(),
        input_attribution=(),
        occurrences=(),
        exports=(),
    )


def _seed_empty_admission(
    volume: InMemoryVolume,
    attempt: AssignmentAttempt,
    *,
    unit_index: int = 0,
) -> AdmissionReference:
    plan = compile_definition(DataGenerator, params={"count": 1})
    boundary = _empty_boundary()
    record = AdmissionRecord(
        attempt=attempt,
        step_number=0,
        recipe=plan.recipe,
        boundary=boundary,
        tables=(),
    )
    encoded = canonical_json_bytes(record.model_dump(mode="json"))
    volume.files[f"/inputs/unit-{unit_index}/admission.json"] = encoded
    return AdmissionReference(
        attempt=attempt, record_digest=compute_content_digest(encoded)
    )


def _stage_synthetic_delivery(
    staged_root: Path, attempt: AssignmentAttempt, *, include_carrier: bool = True
) -> tuple[SealedDelivery, DeliveryDiagnostics, dict[str, bytes]]:
    delivery = DeliveryIdentity(attempt=attempt, delivery_id=uuid4().hex)
    delivery_dir = staged_root / delivery.delivery_id
    delivery_dir.mkdir(parents=True, exist_ok=True)
    table_bytes = b"synthetic-parquet-payload"
    table_path = delivery_dir / "exports.parquet"
    table_path.write_bytes(table_bytes)
    files = {"exports.parquet": table_bytes}
    carriers: tuple[ExternalCarrier, ...] = ()
    if include_carrier:
        carrier_bytes = b"external-carrier-content"
        carrier_digest = compute_content_digest(carrier_bytes)
        carrier_name = f"carrier-{carrier_digest}.bin"
        (delivery_dir / carrier_name).write_bytes(carrier_bytes)
        files[carrier_name] = carrier_bytes
        carriers = (
            ExternalCarrier(
                filename=carrier_name,
                digest=carrier_digest,
                size_bytes=len(carrier_bytes),
            ),
        )
    bindings = (
        ()
        if not carriers
        else ({"artifact_id": "a" * 32, "filename": carriers[0].filename},)
    )
    manifest = StagedResultManifest.model_validate(
        {
            "completion": SuccessfulDelivery(
                delivery=delivery,
                computation_complete=True,
                cleanup_complete=True,
                read_beyond_inputs=False,
            ),
            "projection_digest": "b" * 32,
            "tables": (
                RetainedTableFile(
                    table_path="exports",
                    filename="exports.parquet",
                    digest=compute_content_digest(table_bytes),
                    size_bytes=len(table_bytes),
                    row_count=1,
                ),
            ),
            "carriers": carriers,
            "external_bindings": bindings,
        }
    )
    seal_bytes = canonical_json_bytes(manifest.model_dump(mode="json"))
    (delivery_dir / RETAINED_SEAL_FILENAME).write_bytes(seal_bytes)
    files[RETAINED_SEAL_FILENAME] = seal_bytes
    seal_digest = compute_content_digest(seal_bytes)
    receipt = SealedDelivery(
        delivery=delivery,
        seal_uri=str(delivery_dir / RETAINED_SEAL_FILENAME),
        seal_digest=seal_digest,
    )
    diagnostics = DeliveryDiagnostics(
        delivery=delivery,
        timestamp_start=datetime(2026, 1, 1, tzinfo=UTC),
        seal_digest=seal_digest,
        outcome="success",
        cleanup="closed",
        duration_seconds=0.1,
        invocations=(),
        omitted_invocations=0,
        phase=None,
        call_path=(),
        error=None,
    )
    return receipt, diagnostics, files


def _make_attempt(recipe_digest: str, input_context_digest: str) -> AssignmentAttempt:
    return AssignmentAttempt.model_validate(
        {
            "assignment": {"step_run_id": "1" * 32, "unit_index": 0},
            "attempt": 0,
            "generation": 0,
            "recipe_digest": recipe_digest,
            "software_digest": "3" * 64,
            "input_context_digest": input_context_digest,
        }
    )


def test_modal_unit_call_rejects_curator_reply_context(
    prepared: tuple[PreparedModalImage, Environment, Environment],
) -> None:
    image, _, _ = prepared
    payload = b"curator payload"
    header = WorkerTransportHeader(
        compatibility=image.startup.worker.compatibility,
        payload_sha256=hashlib.sha256(payload).hexdigest(),
    )
    curator_context = CuratorReplyContext(
        admission=CuratorAdmissionReference(
            step_run_id="1" * 32, admission_digest="a" * 32
        ),
        payload_sha256=header.payload_sha256,
        sensitive_values=(),
    )
    call = ModalCall(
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
        reply_context=curator_context.model_dump_json().encode(),
    )
    with pytest.raises(ValidationError):
        ModalUnitCall(
            nonce=uuid4(),
            transfer_volume_id="vo-test",
            unit_index=0,
            call=call,
        )


@pytest.mark.usefixtures("unit_runtime")
@pytest.mark.parametrize("preserve_working", [False, True])
def test_invoke_unit_downloads_inputs_uploads_outputs_and_manages_unit_root(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    preserve_working: bool,
) -> None:
    from fsspec.implementations.local import LocalFileSystem

    from artisan.operations.examples.data_transformer import DataTransformer
    from artisan.schemas.provenance.projection import (
        BoundaryInputAttribution,
        ProjectedOccurrence,
        RoleOccurrences,
    )

    image, _, _ = prepared
    fs = LocalFileSystem()
    delta_root = str(tmp_path / "delta")
    files_root = str(tmp_path / "files")
    initialize_retained_store(delta_root, fs=fs)

    # Publish a real admission with a Parquet input table
    plan = compile_definition(DataTransformer)
    csv_artifact = CSVArtifact.draft(b"id,x,y,z,score\na,1,2,3,4\n", "in.csv")
    csv_artifact.finalize()

    addr_csv = OccurrenceAddress(invocation_id="boundary", role="dataset", index=0)
    boundary = BoundaryProjection(
        boundary_inputs=(RoleOccurrences(role="dataset", occurrences=(addr_csv,)),),
        occurrences=(
            ProjectedOccurrence(
                address=addr_csv,
                artifact_id=csv_artifact.artifact_id,
                artifact_type=csv_artifact.artifact_type,
            ),
        ),
        input_attribution=(BoundaryInputAttribution(boundary=addr_csv, producer=None),),
        exports=(),
    )
    attempt = _make_attempt(plan.recipe.digest, boundary.input_context_digest)
    ref = publish_admission(
        attempt,
        plan.recipe,
        boundary,
        {addr_csv: csv_artifact},
        step_number=1,
        delta_root=delta_root,
        files_root=files_root,
        fs=fs,
    )

    # Also test carrier + external-access download by adding them to the volume directly
    adm_dir = Path(admission_directory(delta_root, attempt))
    volume = InMemoryVolume("vo-transfer-1")
    for local_file in sorted(adm_dir.iterdir()):
        volume.files[f"/inputs/unit-2/{local_file.name}"] = local_file.read_bytes()

    nonce = uuid4()
    unit_root = transport.WORKING_ROOT / f"unit-{nonce}"
    uploaded_delivery_id: list[str] = []
    expected_outputs: dict[str, bytes] = {}

    def fake_execute_call(call: ModalCall, _control: object) -> InertCallResult:
        # Verify inputs were downloaded cleanly and pass load_staged_admission
        with load_staged_admission(
            ref,
            admission_dir=unit_root / "inputs",
            carriers_root=unit_root / "files",
        ) as captured:
            assert captured.artifacts[addr_csv].artifact_id == csv_artifact.artifact_id

        receipt, diagnostics, files = _stage_synthetic_delivery(
            unit_root / "staged", attempt, include_carrier=True
        )
        uploaded_delivery_id.append(receipt.delivery.delivery_id)
        expected_outputs.update(files)
        reply = AssignmentReply(
            attempt=attempt, kind="success", receipt=receipt, diagnostics=diagnostics
        )
        return InertCallResult(
            entry_id=uuid4(),
            ownership=OwnershipState.CLOSED,
            reply=reply.model_dump_json().encode(),
            retained_working=preserve_working,
        )

    monkeypatch.setattr(unit_worker, "_open_transfer_volume", lambda _vid: volume)
    monkeypatch.setattr(unit_worker, "execute_call", fake_execute_call)

    request = ModalUnitCall(
        nonce=nonce,
        transfer_volume_id=volume.object_id,
        unit_index=2,
        call=_make_call(image, attempt, preserve_working=preserve_working),
    )
    raw = invoke_unit(request.model_dump_json().encode())
    outcome = ModalUnitResult.model_validate_json(raw).outcome
    assert outcome.ownership == OwnershipState.CLOSED
    assert outcome.reply is not None
    reply = AssignmentReply.model_validate_json(outcome.reply)
    assert reply.kind == "success"

    # Verify every staged file was uploaded to /outputs/unit-2/{delivery_id}/{filename}
    delivery_id = uploaded_delivery_id[0]
    for name, content in expected_outputs.items():
        assert volume.files[f"/outputs/unit-2/{delivery_id}/{name}"] == content

    # Verify unit_root cleanup policy and lease release
    assert unit_root.exists() is preserve_working
    assert unit_worker._lease.acquire(blocking=False)
    unit_worker._lease.release()


@pytest.mark.usefixtures("unit_runtime")
def test_invoke_unit_downloads_sharded_carriers_and_external_access(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    from artisan.schemas.execution.admission import ManagedArtifactBinding

    image, _, _ = prepared
    plan = compile_definition(DataGenerator, params={"count": 1})
    boundary = _empty_boundary()
    attempt = _make_attempt(plan.recipe.digest, boundary.input_context_digest)
    carrier_bytes = b"sharded-carrier-data"
    carrier_digest = compute_content_digest(carrier_bytes)
    carrier = ManagedCarrier(digest=carrier_digest, size_bytes=len(carrier_bytes))

    # Build a synthetic AdmissionRecord with external access
    access = ExternalAccessRecord(
        attempt=attempt,
        provider="modal",
        mounts=(
            ExternalAccessMount(
                source_id="vo-weights", target=Path("/mnt/artisan-external/models")
            ),
        ),
        bindings=(
            ExternalAccessBinding(
                artifact_id="d" * 32,
                prepared=PreparedExternalFiles(
                    root=Path("/mnt/artisan-external/models/v1"),
                    descriptor=ExternalFilesDescriptor(
                        files=(
                            ExternalFile(
                                path="weights.bin",
                                content_hash="e" * 32,
                                size_bytes=4,
                            ),
                        )
                    ),
                    receipt_digest=expected_receipt_digest(
                        ExternalFilesDescriptor(
                            files=(
                                ExternalFile(
                                    path="weights.bin",
                                    content_hash="e" * 32,
                                    size_bytes=4,
                                ),
                            )
                        )
                    ),
                ),
            ),
        ),
    )
    access_bytes = canonical_json_bytes(access.model_dump(mode="json"))
    record = AdmissionRecord(
        attempt=attempt,
        step_number=0,
        recipe=plan.recipe,
        boundary=boundary,
        tables=(),
        carriers=(carrier,),
        external_bindings=(
            ManagedArtifactBinding(artifact_id="c" * 32, carrier_digest=carrier_digest),
        ),
        access_digest=access.digest,
        access_artifact_ids=("d" * 32,),
    )
    record_bytes = canonical_json_bytes(record.model_dump(mode="json"))

    volume = InMemoryVolume("vo-transfer-2")
    volume.files["/inputs/unit-0/admission.json"] = record_bytes
    volume.files["/inputs/unit-0/external-access.json"] = access_bytes
    volume.files[f"/inputs/carriers/{carrier_digest}.bin"] = carrier_bytes

    nonce = uuid4()
    unit_root = transport.WORKING_ROOT / f"unit-{nonce}"
    observed_files: dict[str, bytes] = {}

    def fake_execute_call(_call: ModalCall, _control: object) -> InertCallResult:
        observed_files["admission"] = (
            unit_root / "inputs" / "admission.json"
        ).read_bytes()
        observed_files["access"] = (
            unit_root / "inputs" / "external-access.json"
        ).read_bytes()
        observed_files["carrier"] = (
            unit_root / "files" / carrier.relative_path
        ).read_bytes()
        reply = AssignmentReply(
            attempt=attempt, kind="infrastructure", message="stop-after-check"
        )
        return InertCallResult(
            entry_id=uuid4(),
            ownership=OwnershipState.CLOSED,
            reply=reply.model_dump_json().encode(),
            retained_working=False,
        )

    monkeypatch.setattr(unit_worker, "_open_transfer_volume", lambda _vid: volume)
    monkeypatch.setattr(unit_worker, "execute_call", fake_execute_call)

    request = ModalUnitCall(
        nonce=nonce,
        transfer_volume_id=volume.object_id,
        unit_index=0,
        call=_make_call(image, attempt),
    )
    raw = invoke_unit(request.model_dump_json().encode())
    assert (
        ModalUnitResult.model_validate_json(raw).outcome.ownership
        == OwnershipState.CLOSED
    )
    assert observed_files["admission"] == record_bytes
    assert observed_files["access"] == access_bytes
    assert observed_files["carrier"] == carrier_bytes
    assert not unit_root.exists()


@pytest.mark.usefixtures("unit_runtime")
def test_invoke_unit_enforces_single_lease_and_poisons_on_unknown(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    image, _, _ = prepared
    plan = compile_definition(DataGenerator, params={"count": 1})
    attempt = _make_attempt(plan.recipe.digest, _empty_boundary().input_context_digest)
    volume = InMemoryVolume()
    _seed_empty_admission(volume, attempt)
    monkeypatch.setattr(unit_worker, "_open_transfer_volume", lambda _vid: volume)

    entered = threading.Event()
    release = threading.Event()

    def slow_unknown(_call: ModalCall, _control: object) -> InertCallResult:
        entered.set()
        assert release.wait(3)
        return InertCallResult(
            entry_id=uuid4(),
            ownership=OwnershipState.UNKNOWN,
            error="subprocess leaked",
            retained_working=True,
        )

    monkeypatch.setattr(unit_worker, "execute_call", slow_unknown)

    nonce_1 = uuid4()
    request_1 = ModalUnitCall(
        nonce=nonce_1,
        transfer_volume_id=volume.object_id,
        unit_index=0,
        call=_make_call(image, attempt),
    )
    results: list[bytes] = []
    worker_thread = threading.Thread(
        target=lambda: results.append(
            invoke_unit(request_1.model_dump_json().encode())
        ),
        daemon=True,
    )
    worker_thread.start()
    try:
        assert entered.wait(2)
        # Concurrent call while first is active MUST fail immediately with CommandOwnershipError
        request_2 = ModalUnitCall(
            nonce=uuid4(),
            transfer_volume_id=volume.object_id,
            unit_index=0,
            call=_make_call(image, attempt),
        )
        with pytest.raises(CommandOwnershipError, match="active or unresolved"):
            invoke_unit(request_2.model_dump_json().encode())
    finally:
        release.set()
        worker_thread.join(2)

    outcome = ModalUnitResult.model_validate_json(results[0]).outcome
    assert outcome.ownership == OwnershipState.UNKNOWN
    # unit_root retained on UNKNOWN
    assert (transport.WORKING_ROOT / f"unit-{nonce_1}").exists()
    # Container stays permanently poisoned after UNKNOWN
    with pytest.raises(CommandOwnershipError, match="active or unresolved"):
        invoke_unit(request_1.model_dump_json().encode())


@pytest.mark.usefixtures("unit_runtime")
def test_invoke_unit_converts_upload_failure_into_closed_infrastructure_reply(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    image, _, _ = prepared
    plan = compile_definition(DataGenerator, params={"count": 1})
    attempt = _make_attempt(plan.recipe.digest, _empty_boundary().input_context_digest)

    def fail_upload(remote_path: str) -> None:
        if remote_path.startswith("/outputs/"):
            msg = "volume quota exceeded secret-token"
            raise OSError(msg)

    volume = InMemoryVolume(on_upload=fail_upload)
    _seed_empty_admission(volume, attempt)
    monkeypatch.setattr(unit_worker, "_open_transfer_volume", lambda _vid: volume)

    nonce = uuid4()
    unit_root = transport.WORKING_ROOT / f"unit-{nonce}"

    def fake_execute_call(_call: ModalCall, _control: object) -> InertCallResult:
        receipt, diagnostics, _ = _stage_synthetic_delivery(
            unit_root / "staged", attempt
        )
        reply = AssignmentReply(
            attempt=attempt, kind="success", receipt=receipt, diagnostics=diagnostics
        )
        return InertCallResult(
            entry_id=uuid4(),
            ownership=OwnershipState.CLOSED,
            reply=reply.model_dump_json().encode(),
            retained_working=False,
        )

    monkeypatch.setattr(unit_worker, "execute_call", fake_execute_call)

    request = ModalUnitCall(
        nonce=nonce,
        transfer_volume_id=volume.object_id,
        unit_index=0,
        call=_make_call(image, attempt, sensitive_values=("secret-token",)),
    )
    raw = invoke_unit(request.model_dump_json().encode())
    outcome = ModalUnitResult.model_validate_json(raw).outcome
    assert outcome.ownership == OwnershipState.CLOSED
    assert outcome.reply is not None
    reply = AssignmentReply.model_validate_json(outcome.reply)
    assert reply.kind == "infrastructure"
    assert reply.receipt is None
    assert reply.diagnostics is None
    assert reply.message is not None
    assert "Modal output upload failed" in reply.message
    assert "secret-token" not in reply.message
    assert not unit_root.exists()
    assert unit_worker._lease.acquire(blocking=False)
    unit_worker._lease.release()


@pytest.mark.usefixtures("unit_runtime")
@pytest.mark.parametrize(
    "tamper_target", ["admission_digest", "admission_json", "parquet"]
)
def test_invoke_unit_detects_tampered_inputs_before_science(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    tamper_target: str,
) -> None:
    from fsspec.implementations.local import LocalFileSystem

    from artisan.operations.examples.data_transformer import DataTransformer
    from artisan.schemas.provenance.projection import (
        BoundaryInputAttribution,
        ProjectedOccurrence,
        RoleOccurrences,
    )

    image, _, _ = prepared
    fs = LocalFileSystem()
    delta_root = str(tmp_path / "delta")
    files_root = str(tmp_path / "files")
    initialize_retained_store(delta_root, fs=fs)

    plan = compile_definition(DataTransformer)
    csv_artifact = CSVArtifact.draft(b"id,x,y,z,score\na,1,2,3,4\n", "in.csv")
    csv_artifact.finalize()
    addr = OccurrenceAddress(invocation_id="boundary", role="dataset", index=0)
    boundary = BoundaryProjection(
        boundary_inputs=(RoleOccurrences(role="dataset", occurrences=(addr,)),),
        occurrences=(
            ProjectedOccurrence(
                address=addr,
                artifact_id=csv_artifact.artifact_id,
                artifact_type=csv_artifact.artifact_type,
            ),
        ),
        input_attribution=(BoundaryInputAttribution(boundary=addr, producer=None),),
        exports=(),
    )
    attempt = _make_attempt(plan.recipe.digest, boundary.input_context_digest)
    ref = publish_admission(
        attempt,
        plan.recipe,
        boundary,
        {addr: csv_artifact},
        step_number=1,
        delta_root=delta_root,
        files_root=files_root,
        fs=fs,
    )
    adm_dir = Path(admission_directory(delta_root, attempt))
    volume = InMemoryVolume()
    for local_file in sorted(adm_dir.iterdir()):
        volume.files[f"/inputs/unit-0/{local_file.name}"] = local_file.read_bytes()

    if tamper_target == "admission_digest":
        # Append trailing whitespace so JSON parses cleanly but digest fails
        volume.files["/inputs/unit-0/admission.json"] += b" "
    elif tamper_target == "admission_json":
        # Corrupt admission.json into invalid JSON to test pre-execution rejection too
        volume.files["/inputs/unit-0/admission.json"] = b"{not-valid-json"
    else:
        # Tamper the input parquet table bytes on the volume
        parquet_key = next(key for key in volume.files if key.endswith(".parquet"))
        volume.files[parquet_key] = b"corrupted-parquet-bytes"

    nonce = uuid4()
    unit_root = transport.WORKING_ROOT / f"unit-{nonce}"
    science_entered = Mock()

    def run_staged_loader(_call: ModalCall, _control: object) -> InertCallResult:
        try:
            with load_staged_admission(
                ref,
                admission_dir=unit_root / "inputs",
                carriers_root=unit_root / "files",
            ):
                science_entered()
        except Exception as error:
            reply = AssignmentReply.failed(attempt, error)
            return InertCallResult(
                entry_id=uuid4(),
                ownership=OwnershipState.CLOSED,
                reply=reply.model_dump_json().encode(),
                retained_working=False,
            )
        msg = "Expected tamper detection to fail"
        raise AssertionError(msg)

    monkeypatch.setattr(unit_worker, "_open_transfer_volume", lambda _vid: volume)
    monkeypatch.setattr(unit_worker, "execute_call", run_staged_loader)

    request = ModalUnitCall(
        nonce=nonce,
        transfer_volume_id=volume.object_id,
        unit_index=0,
        call=_make_call(image, attempt),
    )
    raw = invoke_unit(request.model_dump_json().encode())
    outcome = ModalUnitResult.model_validate_json(raw).outcome
    assert outcome.ownership == OwnershipState.CLOSED
    assert outcome.reply is not None
    reply = AssignmentReply.model_validate_json(outcome.reply)
    assert reply.kind == "infrastructure"
    science_entered.assert_not_called()
    assert not unit_root.exists()
    assert unit_worker._lease.acquire(blocking=False)
    unit_worker._lease.release()


@pytest.mark.usefixtures("unit_runtime")
@pytest.mark.parametrize("tamper_target", ["external_access", "carrier"])
def test_invoke_unit_detects_tampered_external_access_and_carrier_before_science(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    tamper_target: str,
) -> None:
    from fsspec.implementations.local import LocalFileSystem

    from artisan.operations.examples.data_transformer import DataTransformer
    from artisan.schemas.execution.admission import ManagedArtifactBinding
    from artisan.schemas.provenance.projection import (
        BoundaryInputAttribution,
        ProjectedOccurrence,
        RoleOccurrences,
    )

    image, _, _ = prepared
    fs = LocalFileSystem()
    delta_root = str(tmp_path / "delta")
    files_root = str(tmp_path / "files")
    initialize_retained_store(delta_root, fs=fs)

    plan = compile_definition(DataTransformer)
    csv_artifact = CSVArtifact.draft(b"id,x,y,z,score\na,1,2,3,4\n", "in.csv")
    csv_artifact.finalize()
    addr = OccurrenceAddress(invocation_id="boundary", role="dataset", index=0)
    boundary = BoundaryProjection(
        boundary_inputs=(RoleOccurrences(role="dataset", occurrences=(addr,)),),
        occurrences=(
            ProjectedOccurrence(
                address=addr,
                artifact_id=csv_artifact.artifact_id,
                artifact_type=csv_artifact.artifact_type,
            ),
        ),
        input_attribution=(BoundaryInputAttribution(boundary=addr, producer=None),),
        exports=(),
    )
    attempt = _make_attempt(plan.recipe.digest, boundary.input_context_digest)
    ref = publish_admission(
        attempt,
        plan.recipe,
        boundary,
        {addr: csv_artifact},
        step_number=1,
        delta_root=delta_root,
        files_root=files_root,
        fs=fs,
    )
    adm_dir = Path(admission_directory(delta_root, attempt))
    base_record = AdmissionRecord.model_validate_json(
        (adm_dir / "admission.json").read_bytes()
    )
    volume = InMemoryVolume()
    for local_file in sorted(adm_dir.iterdir()):
        if local_file.name != "admission.json":
            volume.files[f"/inputs/unit-0/{local_file.name}"] = local_file.read_bytes()

    if tamper_target == "external_access":
        descriptor = ExternalFilesDescriptor(
            files=(
                ExternalFile(path="weights.bin", content_hash="e" * 32, size_bytes=4),
            )
        )
        access = ExternalAccessRecord(
            attempt=attempt,
            provider="modal",
            mounts=(
                ExternalAccessMount(
                    source_id="vo-weights",
                    target=Path("/mnt/artisan-external/models"),
                ),
            ),
            bindings=(
                ExternalAccessBinding(
                    artifact_id="d" * 32,
                    prepared=PreparedExternalFiles(
                        root=Path("/mnt/artisan-external/models/v1"),
                        descriptor=descriptor,
                        receipt_digest=expected_receipt_digest(descriptor),
                    ),
                ),
            ),
        )
        access_bytes = canonical_json_bytes(access.model_dump(mode="json"))
        record = AdmissionRecord(
            **base_record.model_dump(exclude={"access_digest", "access_artifact_ids"}),
            access_digest=access.digest,
            access_artifact_ids=("d" * 32,),
        )
        encoded_record = canonical_json_bytes(record.model_dump(mode="json"))
        ref = AdmissionReference(
            attempt=attempt, record_digest=compute_content_digest(encoded_record)
        )
        volume.files["/inputs/unit-0/admission.json"] = encoded_record
        # Tamper external-access.json on the transfer volume
        volume.files["/inputs/unit-0/external-access.json"] = access_bytes + b" "
    else:
        carrier_bytes = b"authentic-managed-carrier"
        carrier_digest = compute_content_digest(carrier_bytes)
        carrier = ManagedCarrier(digest=carrier_digest, size_bytes=len(carrier_bytes))
        record = base_record.model_copy(
            update={
                "carriers": (carrier,),
                "external_bindings": (
                    ManagedArtifactBinding(
                        artifact_id="c" * 32, carrier_digest=carrier_digest
                    ),
                ),
            }
        )
        encoded_record = canonical_json_bytes(record.model_dump(mode="json"))
        ref = AdmissionReference(
            attempt=attempt, record_digest=compute_content_digest(encoded_record)
        )
        volume.files["/inputs/unit-0/admission.json"] = encoded_record
        # Tamper carrier bytes on the transfer volume
        volume.files[f"/inputs/carriers/{carrier_digest}.bin"] = (
            b"tampered-carrier-bytes"
        )

    nonce = uuid4()
    unit_root = transport.WORKING_ROOT / f"unit-{nonce}"
    science_entered = Mock()

    def run_staged_loader(_call: ModalCall, _control: object) -> InertCallResult:
        try:
            with load_staged_admission(
                ref,
                admission_dir=unit_root / "inputs",
                carriers_root=unit_root / "files",
            ):
                science_entered()
        except Exception as error:
            reply = AssignmentReply.failed(attempt, error)
            return InertCallResult(
                entry_id=uuid4(),
                ownership=OwnershipState.CLOSED,
                reply=reply.model_dump_json().encode(),
                retained_working=False,
            )
        msg = "Expected tamper detection to fail"
        raise AssertionError(msg)

    monkeypatch.setattr(unit_worker, "_open_transfer_volume", lambda _vid: volume)
    monkeypatch.setattr(unit_worker, "execute_call", run_staged_loader)

    request = ModalUnitCall(
        nonce=nonce,
        transfer_volume_id=volume.object_id,
        unit_index=0,
        call=_make_call(image, attempt),
    )
    raw = invoke_unit(request.model_dump_json().encode())
    outcome = ModalUnitResult.model_validate_json(raw).outcome
    assert outcome.ownership == OwnershipState.CLOSED
    assert outcome.reply is not None
    reply = AssignmentReply.model_validate_json(outcome.reply)
    assert reply.kind == "infrastructure"
    assert reply.message is not None
    if tamper_target == "external_access":
        assert "external access" in reply.message.lower()
    else:
        assert "carrier bytes changed" in reply.message.lower()
    science_entered.assert_not_called()
    assert not unit_root.exists()
    assert unit_worker._lease.acquire(blocking=False)
    unit_worker._lease.release()


@pytest.mark.parametrize(
    "bad_name", ["", ".", "..", "a/b", "a\\b", "../escape", "/abs"]
)
def test_worker_flat_filename_rejects_traversal_and_separators(bad_name: str) -> None:
    with pytest.raises(ValueError, match="single path segment"):
        unit_worker._validate_flat_filename(bad_name)


@pytest.mark.parametrize(
    "bad_rel",
    ["", ".", "..", "../escape.bin", "sub/../../escape.bin", "/etc/passwd", "a\\b.bin"],
)
def test_worker_confined_path_rejects_escaping_and_absolute_paths(
    tmp_path: Path, bad_rel: str
) -> None:
    with pytest.raises(ValueError, match="relative|escapes"):
        unit_worker._confined_path(tmp_path, bad_rel)


@pytest.mark.parametrize("symlink_kind", ["internal_dir", "external_dir", "file"])
def test_upload_outputs_rejects_symlinked_delivery_dirs_and_files(
    tmp_path: Path, symlink_kind: str
) -> None:
    staged_root = tmp_path / "staged"
    staged_root.mkdir()
    delivery_id = "a" * 32
    volume = InMemoryVolume()

    if symlink_kind == "internal_dir":
        real_dir = staged_root / "real"
        real_dir.mkdir()
        (real_dir / RETAINED_SEAL_FILENAME).write_bytes(b"{}")
        (staged_root / delivery_id).symlink_to(real_dir)
    elif symlink_kind == "external_dir":
        outside_dir = tmp_path / "outside"
        outside_dir.mkdir()
        (outside_dir / RETAINED_SEAL_FILENAME).write_bytes(b"{}")
        (staged_root / delivery_id).symlink_to(outside_dir)
    else:
        delivery_dir = staged_root / delivery_id
        delivery_dir.mkdir()
        (delivery_dir / RETAINED_SEAL_FILENAME).write_bytes(b"{}")
        outside_file = tmp_path / "secret.bin"
        outside_file.write_bytes(b"secret")
        (delivery_dir / "exports.parquet").symlink_to(outside_file)

    with pytest.raises(ValueError, match="symlink"):
        unit_worker._upload_outputs(volume, 0, staged_root, delivery_id)
    assert volume.files == {}


def test_modal_unit_result_round_trip_and_strict_validation() -> None:
    outcome = InertCallResult(
        entry_id=uuid4(),
        ownership=OwnershipState.CLOSED,
        reply=b"reply",
        retained_working=False,
    )
    with_task = ModalUnitResult(outcome=outcome, task_id="ta-01ABC123XYZ")
    assert ModalUnitResult.model_validate_json(with_task.model_dump_json()) == with_task

    without_task = ModalUnitResult(outcome=outcome, task_id=None)
    assert (
        ModalUnitResult.model_validate_json(without_task.model_dump_json())
        == without_task
    )

    host = ObservedGPUHost(
        device_count=1,
        driver_version="570.133.20",
        device_models=("NVIDIA A100-SXM4-80GB",),
        libcuda_sha256="a" * 64,
        nvidia_smi_sha256="b" * 64,
        ptxjit_sha256="c" * 64,
        shell_sha256="d" * 64,
    )
    with_host = ModalUnitResult(
        outcome=outcome, task_id="ta-01ABC123XYZ", gpu_host=host
    )
    assert ModalUnitResult.model_validate_json(with_host.model_dump_json()) == with_host

    for bad_task in ("", "fc-01ABC", "ta-bad_id!", "ta-" + "a" * 126):
        with pytest.raises(ValidationError):
            ModalUnitResult(outcome=outcome, task_id=bad_task)

    with pytest.raises(ValidationError, match="Extra inputs"):
        ModalUnitResult.model_validate(
            {
                "domain": "artisan.modal-unit-result",
                "schema_version": 1,
                "outcome": outcome.model_dump(),
                "task_id": None,
            }
        )


@pytest.mark.usefixtures("unit_runtime")
def test_invoke_unit_input_staging_failure_wraps_in_modal_unit_result_without_task_id(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    image, _, _ = prepared
    plan = compile_definition(DataGenerator, params={"count": 1})
    attempt = _make_attempt(plan.recipe.digest, _empty_boundary().input_context_digest)
    capture = Mock(side_effect=AssertionError("must not inspect SDK singleton"))
    monkeypatch.setattr(unit_worker, "try_capture_modal_task_id", capture)
    monkeypatch.setattr(
        unit_worker,
        "_open_transfer_volume",
        Mock(side_effect=OSError("volume unavailable")),
    )

    nonce = uuid4()
    unit_root = transport.WORKING_ROOT / f"unit-{nonce}"
    request = ModalUnitCall(
        nonce=nonce,
        transfer_volume_id="vo-missing",
        unit_index=0,
        call=_make_call(image, attempt),
    )
    raw = invoke_unit(request.model_dump_json().encode())
    result = ModalUnitResult.model_validate_json(raw)
    assert result.task_id is None
    assert result.outcome.ownership == OwnershipState.CLOSED
    assert result.outcome.reply is not None
    reply = AssignmentReply.model_validate_json(result.outcome.reply)
    assert reply.kind == "infrastructure"
    assert reply.message is not None
    assert "Modal input staging failed" in reply.message
    capture.assert_not_called()
    assert not unit_root.exists()
    assert unit_worker._lease.acquire(blocking=False)
    unit_worker._lease.release()


def _gpu_allocation() -> NativeGPUAllocation:
    return NativeGPUAllocation.model_validate(
        {
            "devices": ["GPU-00000000-0000-0000-0000-000000000001"],
            "driver": {
                "driver_version": "550.90.07",
                "device_models": ["NVIDIA A10G"],
                "libcuda_sha256": "a" * 64,
                "nvidia_smi_sha256": "b" * 64,
            },
            "libraries": [
                {
                    "name": "libcuda.so.1",
                    "path": "/driver/libcuda.so.1",
                    "sha256": "a" * 64,
                },
                {
                    "name": "libnvidia-ptxjitcompiler.so.1",
                    "path": "/driver/libnvidia-ptxjitcompiler.so.1",
                    "sha256": "c" * 64,
                },
            ],
            "shell_sha256": "d" * 64,
        }
    )


def _make_gpu_call(
    image: PreparedModalImage, attempt: AssignmentAttempt, gpu_type: str = "A10G"
) -> ModalCall:
    base = _make_call(image, attempt)
    return ModalCall.model_validate(
        {
            **base.model_dump(),
            "function": base.function.model_copy(
                update={"gpu_count": 1, "gpu_type": gpu_type}
            ),
        }
    )


@pytest.mark.usefixtures("unit_runtime")
def test_invoke_unit_gpu_profile_mismatch_returns_closed_infrastructure_and_releases_lease(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace

    from modal._runtime.container_io_manager import _ContainerIOManager

    image, _, _ = prepared
    plan = compile_definition(DataGenerator, params={"count": 1})
    attempt = _make_attempt(plan.recipe.digest, _empty_boundary().input_context_digest)
    volume = InMemoryVolume()
    _seed_empty_admission(volume, attempt)
    monkeypatch.setattr(unit_worker, "_open_transfer_volume", lambda _vid: volume)

    actual = _gpu_allocation()
    for name in (
        "verify_worker_activation",
        "verify_modal_runtime",
        "verify_modal_function",
        "verify_runtime_compatibility",
    ):
        monkeypatch.setattr(transport, name, Mock())
    monkeypatch.setattr(gpu, "capture_native_gpu", lambda _count: actual)
    loader = Mock()
    monkeypatch.setattr(gpu, "verify_native_gpu_loader", loader)
    execute_inert = Mock()
    monkeypatch.setattr(transport, "execute_inert_call", execute_inert)
    monkeypatch.setattr(runtime, "verify_modal_runtime", lambda _exp: None)
    monkeypatch.setattr(
        _ContainerIOManager,
        "_singleton",
        SimpleNamespace(task_id="ta-01GPUMISMATCH"),
    )

    nonce = uuid4()
    unit_root = transport.WORKING_ROOT / f"unit-{nonce}"
    request = ModalUnitCall(
        nonce=nonce,
        transfer_volume_id=volume.object_id,
        unit_index=0,
        call=_make_gpu_call(image, attempt, gpu_type="L4"),
    )
    raw = invoke_unit(request.model_dump_json().encode())
    result = ModalUnitResult.model_validate_json(raw)
    assert result.task_id == "ta-01GPUMISMATCH"
    assert result.gpu_host == actual.observed_host()
    assert "GPU-" not in raw.decode()
    assert "/driver/" not in raw.decode()
    assert result.outcome.ownership == OwnershipState.CLOSED
    assert result.outcome.reply is not None
    reply = AssignmentReply.model_validate_json(result.outcome.reply)
    assert reply.kind == "infrastructure"
    assert reply.message is not None
    assert "GPUProfileMismatchError" in reply.message
    assert "NVIDIA A10G" in reply.message
    assert "'L4'" in reply.message
    loader.assert_not_called()
    execute_inert.assert_not_called()
    assert not unit_root.exists()
    assert unit_worker._lease.acquire(blocking=False)
    unit_worker._lease.release()


@pytest.mark.usefixtures("unit_runtime")
@pytest.mark.parametrize(
    "failure_kind",
    [
        "verify_modal_function",
        "verify_native_gpu_loader",
        "base_exception",
        "keyboard_interrupt",
    ],
)
def test_invoke_unit_non_profile_preflight_and_base_exceptions_poison_lease(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
    failure_kind: str,
) -> None:
    class SyntheticCancellation(BaseException):
        pass

    image, _, _ = prepared
    plan = compile_definition(DataGenerator, params={"count": 1})
    attempt = _make_attempt(plan.recipe.digest, _empty_boundary().input_context_digest)
    volume = InMemoryVolume()
    _seed_empty_admission(volume, attempt)
    monkeypatch.setattr(unit_worker, "_open_transfer_volume", lambda _vid: volume)

    actual = _gpu_allocation()
    for name in (
        "verify_worker_activation",
        "verify_modal_runtime",
        "verify_modal_function",
        "verify_runtime_compatibility",
    ):
        monkeypatch.setattr(transport, name, Mock())
    monkeypatch.setattr(gpu, "capture_native_gpu", lambda _count: actual)
    monkeypatch.setattr(gpu, "verify_native_gpu_loader", Mock())

    expected_exc: type[BaseException]
    if failure_kind == "verify_modal_function":
        monkeypatch.setattr(
            transport,
            "verify_modal_function",
            Mock(side_effect=ValueError("wrong function")),
        )
        expected_exc = ValueError
    elif failure_kind == "verify_native_gpu_loader":
        monkeypatch.setattr(
            gpu,
            "verify_native_gpu_loader",
            Mock(side_effect=ValueError("foreign libcuda")),
        )
        expected_exc = ValueError
    elif failure_kind == "keyboard_interrupt":
        monkeypatch.setattr(
            transport,
            "execute_inert_call",
            Mock(side_effect=KeyboardInterrupt("preempted")),
        )
        expected_exc = KeyboardInterrupt
    else:
        monkeypatch.setattr(
            transport,
            "execute_inert_call",
            Mock(side_effect=SyntheticCancellation("cancelled")),
        )
        expected_exc = SyntheticCancellation

    nonce = uuid4()
    unit_root = transport.WORKING_ROOT / f"unit-{nonce}"
    request = ModalUnitCall(
        nonce=nonce,
        transfer_volume_id=volume.object_id,
        unit_index=0,
        call=_make_gpu_call(image, attempt, gpu_type="A10G"),
    )
    with pytest.raises(expected_exc):
        invoke_unit(request.model_dump_json().encode())
    assert unit_root.exists()
    assert not unit_worker._lease.acquire(blocking=False)


@pytest.mark.usefixtures("unit_runtime")
@pytest.mark.parametrize("phase", ["pre_execute", "executing_closed", "upload_outputs"])
def test_invoke_unit_input_cancellation_releases_lease_when_closed_and_allows_reuse(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
    phase: str,
) -> None:
    from modal.exception import InputCancellation

    from artisan.execution import inert_worker

    image, _, _ = prepared
    monkeypatch.setattr(inert_worker, "_lease", threading.Lock())
    monkeypatch.setattr(inert_worker, "_retained", [])
    plan = compile_definition(DataGenerator, params={"count": 1})
    attempt = _make_attempt(plan.recipe.digest, _empty_boundary().input_context_digest)
    volume = InMemoryVolume()
    _seed_empty_admission(volume, attempt)
    monkeypatch.setattr(unit_worker, "_open_transfer_volume", lambda _vid: volume)
    monkeypatch.setattr(runtime, "verify_modal_runtime", lambda _exp: None)
    for name in (
        "verify_worker_activation",
        "verify_modal_runtime",
        "verify_modal_function",
    ):
        monkeypatch.setattr(transport, name, Mock())

    cancelled_nonce = uuid4()
    cancelled_root = transport.WORKING_ROOT / f"unit-{cancelled_nonce}"
    real_download = unit_worker._download_inputs
    real_upload = unit_worker._upload_outputs
    should_cancel = True

    if phase == "pre_execute":

        def cancel_download(vol: object, req: ModalUnitCall, root: Path) -> None:
            if should_cancel:
                root.mkdir(parents=True, exist_ok=True)
                raise InputCancellation()
            real_download(vol, req, root)

        monkeypatch.setattr(unit_worker, "_download_inputs", cancel_download)
    elif phase == "executing_closed":

        def cancel_inner_dir(_directory: Path, *, attachment: object) -> bytes:
            del attachment
            raise InputCancellation()

        monkeypatch.setattr(inert_worker, "execute_call_directory", cancel_inner_dir)
    else:

        def fake_execute_call(_call: ModalCall, _control: object) -> InertCallResult:
            active_root = transport.WORKING_ROOT / f"unit-{active_nonce}"
            receipt, diagnostics, _ = _stage_synthetic_delivery(
                active_root / "staged", attempt, include_carrier=False
            )
            reply = AssignmentReply(
                attempt=attempt,
                kind="success",
                receipt=receipt,
                diagnostics=diagnostics,
            )
            return InertCallResult(
                entry_id=uuid4(),
                ownership=OwnershipState.CLOSED,
                reply=reply.model_dump_json().encode(),
                retained_working=False,
            )

        def cancel_upload(
            vol: object, unit_index: int, staged_root: Path, delivery_id: str
        ) -> None:
            if should_cancel:
                raise InputCancellation()
            real_upload(vol, unit_index, staged_root, delivery_id)

        monkeypatch.setattr(unit_worker, "execute_call", fake_execute_call)
        monkeypatch.setattr(unit_worker, "_upload_outputs", cancel_upload)

    active_nonce = cancelled_nonce
    cancelled_request = ModalUnitCall(
        nonce=cancelled_nonce,
        transfer_volume_id=volume.object_id,
        unit_index=0,
        call=_make_call(image, attempt),
    )
    with pytest.raises(InputCancellation):
        invoke_unit(cancelled_request.model_dump_json().encode())

    assert not cancelled_root.exists()
    assert not unit_worker._lease.locked()
    assert not inert_worker._lease.locked()

    # A subsequent healthy unit on the same warm worker succeeds cleanly.
    should_cancel = False
    healthy_nonce = uuid4()
    active_nonce = healthy_nonce
    healthy_root = transport.WORKING_ROOT / f"unit-{healthy_nonce}"

    def healthy_execute_call(_call: ModalCall, _control: object) -> InertCallResult:
        receipt, diagnostics, _ = _stage_synthetic_delivery(
            healthy_root / "staged", attempt, include_carrier=False
        )
        reply = AssignmentReply(
            attempt=attempt, kind="success", receipt=receipt, diagnostics=diagnostics
        )
        return InertCallResult(
            entry_id=uuid4(),
            ownership=OwnershipState.CLOSED,
            reply=reply.model_dump_json().encode(),
            retained_working=False,
        )

    monkeypatch.setattr(unit_worker, "execute_call", healthy_execute_call)
    healthy_request = ModalUnitCall(
        nonce=healthy_nonce,
        transfer_volume_id=volume.object_id,
        unit_index=0,
        call=_make_call(image, attempt),
    )
    raw = invoke_unit(healthy_request.model_dump_json().encode())
    result = ModalUnitResult.model_validate_json(raw)
    assert result.outcome.ownership == OwnershipState.CLOSED
    assert result.outcome.reply is not None
    assert AssignmentReply.model_validate_json(result.outcome.reply).kind == "success"
    assert not healthy_root.exists()
    assert not unit_worker._lease.locked()


@pytest.mark.usefixtures("unit_runtime")
def test_invoke_unit_input_cancellation_retains_lease_and_scratch_when_unknown(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from modal.exception import InputCancellation

    from artisan.execution import inert_worker

    image, _, _ = prepared
    monkeypatch.setattr(inert_worker, "_lease", threading.Lock())
    monkeypatch.setattr(inert_worker, "_retained", [])
    plan = compile_definition(DataGenerator, params={"count": 1})
    attempt = _make_attempt(plan.recipe.digest, _empty_boundary().input_context_digest)
    volume = InMemoryVolume()
    _seed_empty_admission(volume, attempt)
    monkeypatch.setattr(unit_worker, "_open_transfer_volume", lambda _vid: volume)
    for name in (
        "verify_worker_activation",
        "verify_modal_runtime",
        "verify_modal_function",
    ):
        monkeypatch.setattr(transport, name, Mock())
    monkeypatch.setattr(
        inert_worker,
        "execute_call_directory",
        Mock(side_effect=InputCancellation()),
    )
    monkeypatch.setattr(
        inert_worker,
        "_finish",
        lambda _owner, *, failed, deadline: (False, None),
    )

    nonce = uuid4()
    unit_root = transport.WORKING_ROOT / f"unit-{nonce}"
    request = ModalUnitCall(
        nonce=nonce,
        transfer_volume_id=volume.object_id,
        unit_index=0,
        call=_make_call(image, attempt),
    )
    with pytest.raises(InputCancellation):
        invoke_unit(request.model_dump_json().encode())

    assert unit_root.exists()
    assert unit_worker._lease.locked()
    with pytest.raises(CommandOwnershipError, match="active or unresolved"):
        invoke_unit(request.model_dump_json().encode())


@pytest.mark.usefixtures("unit_runtime")
@pytest.mark.parametrize(
    ("raw_task_id", "expected_task_id"),
    [
        ("ta-01VALIDTASK99", "ta-01VALIDTASK99"),
        ("malformed-task-id!", None),
        ("", None),
        (None, None),
    ],
)
def test_invoke_unit_captures_valid_task_id_and_ignores_malformed_without_failing(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
    raw_task_id: str | None,
    expected_task_id: str | None,
) -> None:
    from types import SimpleNamespace

    from modal._runtime.container_io_manager import _ContainerIOManager

    image, _, _ = prepared
    plan = compile_definition(DataGenerator, params={"count": 1})
    attempt = _make_attempt(plan.recipe.digest, _empty_boundary().input_context_digest)
    volume = InMemoryVolume()
    _seed_empty_admission(volume, attempt)
    monkeypatch.setattr(unit_worker, "_open_transfer_volume", lambda _vid: volume)
    monkeypatch.setattr(runtime, "verify_modal_runtime", lambda _exp: None)
    monkeypatch.setattr(
        _ContainerIOManager,
        "_singleton",
        SimpleNamespace(task_id=raw_task_id),
    )

    nonce = uuid4()
    unit_root = transport.WORKING_ROOT / f"unit-{nonce}"

    def fake_execute_call(_call: ModalCall, _control: object) -> InertCallResult:
        receipt, diagnostics, _ = _stage_synthetic_delivery(
            unit_root / "staged", attempt, include_carrier=False
        )
        reply = AssignmentReply(
            attempt=attempt, kind="success", receipt=receipt, diagnostics=diagnostics
        )
        return InertCallResult(
            entry_id=uuid4(),
            ownership=OwnershipState.CLOSED,
            reply=reply.model_dump_json().encode(),
            retained_working=False,
        )

    monkeypatch.setattr(unit_worker, "execute_call", fake_execute_call)
    request = ModalUnitCall(
        nonce=nonce,
        transfer_volume_id=volume.object_id,
        unit_index=0,
        call=_make_call(image, attempt),
    )
    raw = invoke_unit(request.model_dump_json().encode())
    result = ModalUnitResult.model_validate_json(raw)
    assert result.task_id == expected_task_id
    assert result.outcome.ownership == OwnershipState.CLOSED
    assert result.outcome.reply is not None
    assert AssignmentReply.model_validate_json(result.outcome.reply).kind == "success"
    assert not unit_root.exists()
    assert unit_worker._lease.acquire(blocking=False)
    unit_worker._lease.release()


@pytest.mark.usefixtures("unit_runtime")
@pytest.mark.parametrize("case", ["success", "upload_failure", "unknown_ownership"])
def test_invoke_unit_preserves_observed_gpu_host_across_outcomes(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
    case: str,
) -> None:
    image, _, _ = prepared
    plan = compile_definition(DataGenerator, params={"count": 1})
    attempt = _make_attempt(plan.recipe.digest, _empty_boundary().input_context_digest)
    volume = InMemoryVolume()
    _seed_empty_admission(volume, attempt)
    monkeypatch.setattr(unit_worker, "_open_transfer_volume", lambda _vid: volume)
    monkeypatch.setattr(runtime, "verify_modal_runtime", lambda _exp: None)

    host = _gpu_allocation().observed_host()
    nonce = uuid4()
    unit_root = transport.WORKING_ROOT / f"unit-{nonce}"

    def fake_execute_call(_call: ModalCall, _control: object) -> InertCallResult:
        receipt, diagnostics, _ = _stage_synthetic_delivery(
            unit_root / "staged", attempt, include_carrier=False
        )
        host_diag = diagnostics.model_copy(update={"gpu_host": host})
        if case == "unknown_ownership":
            unknown_diag = host_diag.model_copy(
                update={
                    "seal_digest": None,
                    "outcome": "ownership",
                    "cleanup": "unknown",
                    "error": "command ownership lost",
                }
            )
            return InertCallResult(
                entry_id=uuid4(),
                ownership=OwnershipState.UNKNOWN,
                error="Worker cleanup could not be confirmed",
                retained_working=True,
                diagnostics=unknown_diag,
            )
        reply = AssignmentReply(
            attempt=attempt, kind="success", receipt=receipt, diagnostics=host_diag
        )
        return InertCallResult(
            entry_id=uuid4(),
            ownership=OwnershipState.CLOSED,
            reply=reply.model_dump_json().encode(),
            retained_working=False,
        )

    monkeypatch.setattr(unit_worker, "execute_call", fake_execute_call)
    if case == "upload_failure":
        monkeypatch.setattr(
            unit_worker,
            "_upload_outputs",
            Mock(side_effect=OSError("volume upload failed")),
        )

    request = ModalUnitCall(
        nonce=nonce,
        transfer_volume_id=volume.object_id,
        unit_index=0,
        call=_make_call(image, attempt),
    )
    raw = invoke_unit(request.model_dump_json().encode())
    result = ModalUnitResult.model_validate_json(raw)
    assert result.gpu_host == host
    if case == "upload_failure":
        assert result.outcome.ownership == OwnershipState.CLOSED
        assert result.outcome.reply is not None
        reply = AssignmentReply.model_validate_json(result.outcome.reply)
        assert reply.kind == "infrastructure"
        assert reply.diagnostics is None
        assert unit_worker._lease.acquire(blocking=False)
        unit_worker._lease.release()
    elif case == "unknown_ownership":
        assert result.outcome.ownership == OwnershipState.UNKNOWN
        assert not unit_worker._lease.acquire(blocking=False)
    else:
        assert unit_worker._lease.acquire(blocking=False)
        unit_worker._lease.release()
