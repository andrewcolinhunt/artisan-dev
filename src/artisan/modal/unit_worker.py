"""Single-unit Modal worker with ephemeral volume transfer and process lease."""

from __future__ import annotations

import shutil
import threading
from pathlib import Path
from typing import Any, Literal, Self
from uuid import UUID, uuid4

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    model_validator,
)

from artisan.modal import transport
from artisan.modal.callbacks import modal_callback_transfer_scope
from artisan.modal.diagnostics import redacted_message
from artisan.modal.gpu import GPUProfileMismatchError
from artisan.modal.runtime import (
    is_modal_input_cancellation,
    try_capture_modal_task_id,
)
from artisan.modal.transport import ModalCall, execute_call
from artisan.orchestration.runner_api import (
    AssignmentReply,
    AssignmentReplyContext,
    CommandOwnershipError,
    InertCallControl,
    InertCallResult,
    ObservedGPUHost,
    OwnershipState,
)
from artisan.schemas.execution.admission import AdmissionRecord
from artisan.storage.io.retained_seal import RETAINED_SEAL_FILENAME

_lease = threading.Lock()


class ModalUnitCall(BaseModel):
    """One Modal invocation bound to a nonce-scoped container directory and transfer volume."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    domain: Literal["modal-unit"] = "modal-unit"
    nonce: UUID
    transfer_volume_id: str = Field(min_length=1, max_length=256)
    unit_index: int = Field(ge=0, strict=True)
    call: ModalCall

    @model_validator(mode="after")
    def _assignment_call_only(self) -> Self:
        AssignmentReplyContext.model_validate_json(self.call.reply_context)
        return self


class ModalUnitResult(BaseModel):
    """One Modal unit invocation outcome with optional worker-captured task identity."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    domain: Literal["artisan.modal-unit-result"] = "artisan.modal-unit-result"
    outcome: InertCallResult
    task_id: str | None = Field(
        default=None, pattern=r"^ta-[A-Za-z0-9]+$", max_length=128
    )
    gpu_host: ObservedGPUHost | None = None


def _open_transfer_volume(volume_id: str) -> Any:
    import modal

    return modal.Volume.from_id(volume_id)


def _validate_flat_filename(name: str) -> None:
    if (
        not name
        or name in {".", ".."}
        or "/" in name
        or "\\" in name
        or Path(name).name != name
    ):
        msg = f"Transfer filename must be a single path segment: {name!r}"
        raise ValueError(msg)


def _confined_path(root: Path, relative: str) -> Path:
    if not relative or relative.startswith("/") or "\\" in relative:
        msg = f"Transfer path must be relative: {relative!r}"
        raise ValueError(msg)
    parts = Path(relative).parts
    if not parts or any(part in {"", ".", ".."} for part in parts):
        msg = f"Transfer path escapes its target root: {relative!r}"
        raise ValueError(msg)
    resolved_root = root.resolve()
    candidate = (resolved_root / relative).resolve()
    if not candidate.is_relative_to(resolved_root) or candidate == resolved_root:
        msg = f"Transfer path escapes its target root: {relative!r}"
        raise ValueError(msg)
    return candidate


def _download_file(volume: Any, remote_path: str, local_path: Path) -> None:
    local_path.parent.mkdir(parents=True, exist_ok=True)
    with local_path.open("wb") as stream:
        volume.read_file_into_fileobj(remote_path, stream)


def _download_inputs(volume: Any, request: ModalUnitCall, unit_root: Path) -> None:
    inputs_dir = unit_root / "inputs"
    files_dir = unit_root / "files"
    staged_dir = unit_root / "staged"
    work_dir = unit_root / "work"
    for directory in (inputs_dir, files_dir, staged_dir, work_dir):
        directory.mkdir(parents=True, exist_ok=True)

    remote_unit_dir = f"/inputs/unit-{request.unit_index}"
    admission_path = inputs_dir / "admission.json"
    _download_file(volume, f"{remote_unit_dir}/admission.json", admission_path)
    record = AdmissionRecord.model_validate_json(admission_path.read_bytes())

    if record.access_digest is not None:
        _download_file(
            volume,
            f"{remote_unit_dir}/external-access.json",
            inputs_dir / "external-access.json",
        )

    for table in record.tables:
        _validate_flat_filename(table.filename)
        _download_file(
            volume,
            f"{remote_unit_dir}/{table.filename}",
            inputs_dir / table.filename,
        )

    for carrier in record.carriers:
        target = _confined_path(files_dir, carrier.relative_path)
        _download_file(volume, f"/inputs/carriers/{carrier.digest}.bin", target)


def _upload_outputs(
    volume: Any, unit_index: int, staged_root: Path, delivery_id: str
) -> None:
    _validate_flat_filename(delivery_id)
    raw_delivery_dir = staged_root / delivery_id
    if raw_delivery_dir.is_symlink():
        msg = f"Staged delivery directory must not be a symlink: {delivery_id}"
        raise ValueError(msg)
    delivery_dir = _confined_path(staged_root, delivery_id)
    if not delivery_dir.is_dir():
        msg = f"Staged delivery directory is missing: {delivery_id}"
        raise FileNotFoundError(msg)
    seal_path = delivery_dir / RETAINED_SEAL_FILENAME
    if not seal_path.is_file() or seal_path.is_symlink():
        msg = f"Staged delivery seal is missing: {delivery_id}"
        raise FileNotFoundError(msg)

    resolved_dir = delivery_dir.resolve()
    files: list[tuple[Path, str]] = []
    for candidate in sorted(delivery_dir.rglob("*")):
        if candidate.is_symlink():
            msg = f"Staged delivery contains a symlink: {candidate.name}"
            raise ValueError(msg)
        if candidate.is_dir():
            continue
        if not candidate.is_file() or not candidate.resolve().is_relative_to(
            resolved_dir
        ):
            msg = f"Staged delivery contains an invalid entry: {candidate.name}"
            raise ValueError(msg)
        rel = candidate.relative_to(delivery_dir).as_posix()
        files.append((candidate, rel))

    remote_prefix = f"/outputs/unit-{unit_index}/{delivery_id}"
    with volume.batch_upload(force=False) as batch:
        for file_path, rel in files:
            batch.put_file(str(file_path), f"{remote_prefix}/{rel}")


def _closed_infrastructure_outcome(
    reply_context: AssignmentReplyContext,
    message: str,
    *,
    entry_id: UUID | None = None,
    retained_working: bool = False,
) -> InertCallResult:
    failed_reply = AssignmentReply(
        attempt=reply_context.attempt,
        kind="infrastructure",
        message=redacted_message(message, reply_context.sensitive_values),
        diagnostics=None,
    )
    return InertCallResult(
        entry_id=entry_id or uuid4(),
        ownership=OwnershipState.CLOSED,
        reply=failed_reply.model_dump_json().encode(),
        error=None,
        retained_working=retained_working,
        cancelled=False,
    )


_UnitPhase = Literal[
    "pre_execute",
    "executing",
    "post_execute_closed",
    "post_execute_unknown",
]


def _input_cancellation_closed(phase: _UnitPhase, control: InertCallControl) -> bool:
    """Confirm whether Modal InputCancellation left no unresolved child work."""
    if phase == "pre_execute":
        return control.ownership_state() == OwnershipState.PENDING
    if phase == "executing":
        return control.ownership_state() == OwnershipState.CLOSED
    return phase == "post_execute_closed"


def invoke_unit(encoded: bytes) -> bytes:
    """Execute one Modal assignment unit under an exclusive container lease.

    If execution ends without confirmed cleanup, the process lease stays locked and
    container-local scratch is retained so a warm container is never reused after an
    unresolved call. Cooperative Modal ``InputCancellation`` releases the lease and
    scratch only when cleanup is confirmed ``CLOSED``, then re-raises so Modal's
    container I/O manager completes input cancellation natively.
    """
    request = ModalUnitCall.model_validate_json(encoded)
    if not _lease.acquire(blocking=False):
        msg = "Modal worker already has an active or unresolved unit"
        raise CommandOwnershipError(msg)
    closed = False
    unit_root: Path | None = None
    preserve_working = False
    control = InertCallControl()
    phase: _UnitPhase = "pre_execute"
    try:
        preserve_working = request.call.preserve_working
        reply_context = AssignmentReplyContext.model_validate_json(
            request.call.reply_context
        )
        unit_root = transport.WORKING_ROOT / f"unit-{request.nonce}"
        volume: Any = None
        try:
            volume = _open_transfer_volume(request.transfer_volume_id)
            _download_inputs(volume, request, unit_root)
        except Exception as error:
            outcome = _closed_infrastructure_outcome(
                reply_context,
                f"Modal input staging failed: {type(error).__name__}: {error}",
                retained_working=preserve_working,
            )
            closed = True
            return (
                ModalUnitResult(outcome=outcome, task_id=None)
                .model_dump_json()
                .encode()
            )

        phase = "executing"
        try:
            with modal_callback_transfer_scope(
                volume_id=request.transfer_volume_id,
                prefix=f"/callbacks/unit-{request.unit_index}",
            ):
                outcome = execute_call(request.call, control)
        except GPUProfileMismatchError as gpu_error:
            outcome = _closed_infrastructure_outcome(
                reply_context,
                f"{type(gpu_error).__name__}: {gpu_error}",
                retained_working=preserve_working,
            )
            phase = "post_execute_closed"
            closed = True
            task_id = try_capture_modal_task_id(request.call.runtime)
            return (
                ModalUnitResult(
                    outcome=outcome,
                    task_id=task_id,
                    gpu_host=gpu_error.observed_host,
                )
                .model_dump_json()
                .encode()
            )

        phase = (
            "post_execute_closed"
            if outcome.ownership == OwnershipState.CLOSED
            else "post_execute_unknown"
        )
        gpu_host = (
            outcome.diagnostics.gpu_host if outcome.diagnostics is not None else None
        )
        if outcome.ownership == OwnershipState.CLOSED and outcome.reply is not None:
            assignment_reply = AssignmentReply.model_validate_json(outcome.reply)
            if assignment_reply.diagnostics is not None:
                gpu_host = assignment_reply.diagnostics.gpu_host
            if assignment_reply.kind == "success":
                assert assignment_reply.receipt is not None
                try:
                    _upload_outputs(
                        volume,
                        request.unit_index,
                        unit_root / "staged",
                        assignment_reply.receipt.delivery.delivery_id,
                    )
                except Exception as upload_error:
                    outcome = _closed_infrastructure_outcome(
                        reply_context,
                        f"Modal output upload failed: {type(upload_error).__name__}: {upload_error}",
                        entry_id=outcome.entry_id,
                        retained_working=outcome.retained_working,
                    )
        closed = outcome.ownership == OwnershipState.CLOSED
        task_id = try_capture_modal_task_id(request.call.runtime)
        return (
            ModalUnitResult(
                outcome=outcome,
                task_id=task_id,
                gpu_host=gpu_host,
            )
            .model_dump_json()
            .encode()
        )
    except BaseException as error:
        if is_modal_input_cancellation(error):
            closed = _input_cancellation_closed(phase, control)
        raise
    finally:
        if unit_root is not None and closed and not preserve_working:
            try:
                if unit_root.exists():
                    shutil.rmtree(unit_root)
            except BaseException:
                closed = False
                raise
        if closed:
            _lease.release()
