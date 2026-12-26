"""One-call-per-unit Modal controller owner over an ephemeral transfer volume."""

from __future__ import annotations

import io
import logging
import math
import os
import re
import shutil
import tempfile
import threading
import time
from collections.abc import Callable
from concurrent.futures import CancelledError, Future, TimeoutError
from contextlib import AbstractContextManager, suppress
from pathlib import Path
from typing import Any, Literal, Protocol
from uuid import uuid4

from pydantic import ValidationError

from artisan.errors import StoreIntegrityError
from artisan.execution.exceptions import AssignmentInfrastructureError
from artisan.execution.recording.progress_diagnostics import parse_progress_bytes
from artisan.modal import transport
from artisan.modal._polling import (
    POLL_INITIAL_BACKOFF_SECONDS,
    POLL_MAX_BACKOFF_SECONDS,
    POLL_RETRY_BUDGET_SECONDS,
    _poll_call_result,
)
from artisan.modal.diagnostics import CallObservation, CallPhase, redacted_message
from artisan.modal.software import ModalSoftware
from artisan.modal.submission import prepare_call, sensitive_values
from artisan.modal.unit_worker import ModalUnitCall, ModalUnitResult
from artisan.orchestration.runner_api import (
    AdmittedAssignment,
    AssignmentDispatch,
    AssignmentReply,
    CancellationAcknowledgement,
    CancellationStatus,
    CommandOwnershipError,
    InertCallResult,
    ObservedGPUHost,
    OwnershipState,
    SealedDelivery,
    WorkerExecutionContext,
    WorkerOwner,
)
from artisan.schemas.execution.admission import AdmissionRecord
from artisan.schemas.execution.delivery_diagnostics import DeliveryDiagnostics
from artisan.schemas.execution.dispatch_receipt import DispatchEvent
from artisan.schemas.execution.progress import UnitProgress
from artisan.schemas.execution.retained_result import StagedResultManifest
from artisan.storage.io.retained_seal import RETAINED_SEAL_FILENAME
from artisan.utils.hashing import (
    canonical_json_bytes,
    compute_content_digest,
    compute_stream_digest,
)
from artisan.utils.logging import bind_run_log, run_log_context
from artisan.utils.path import uri_join

_LOGGER = logging.getLogger("artisan.modal.call_owner")
_UNKNOWN = "Modal unit ended without confirmed worker cleanup"
_CLEANUP_SECONDS = 5.0
_DOWNLOAD_ATTEMPTS = 3
_DOWNLOAD_BACKOFF_SECONDS = 0.1
_POLL_RETRY_BUDGET_SECONDS = POLL_RETRY_BUDGET_SECONDS
_POLL_INITIAL_BACKOFF_SECONDS = POLL_INITIAL_BACKOFF_SECONDS
_POLL_MAX_BACKOFF_SECONDS = POLL_MAX_BACKOFF_SECONDS
_PROGRESS_POLL_INTERVAL_SECONDS = 15.0
_PROGRESS_OBSERVER_JOIN_SECONDS = 1.0
_CALL_ID_PATTERN = re.compile(r"^fc-[A-Za-z0-9]+$")
_TASK_ID_PATTERN = re.compile(r"^ta-[A-Za-z0-9]+$")


class ModalFunctionCall(Protocol):
    def get(self) -> object: ...
    def cancel(self, *, terminate_containers: bool = False) -> None: ...


class ModalFunction(Protocol):
    def spawn(self, encoded: bytes) -> ModalFunctionCall: ...


def _default_volume_factory() -> AbstractContextManager[Any]:
    import modal

    return modal.Volume.ephemeral(version=2)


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


def _list_remote_files(volume: Any, remote_dir: str, temp_dir: Path) -> set[str]:
    prefix = remote_dir.lstrip("/") + "/"
    entries = volume.listdir(remote_dir, recursive=True)
    files: set[str] = set()
    for entry in entries:
        entry_type = getattr(entry.type, "value", entry.type)
        if entry_type == 2:  # FileEntryType.DIRECTORY
            continue
        if entry_type != 1:  # FileEntryType.FILE
            msg = f"Unexpected non-file entry in transfer volume output: {entry.path}"
            raise StoreIntegrityError(msg)
        normalized = str(entry.path).lstrip("/")
        if not normalized.startswith(prefix):
            msg = f"Transfer volume output entry escapes delivery prefix: {entry.path}"
            raise StoreIntegrityError(msg)
        rel = normalized[len(prefix) :]
        _confined_path(temp_dir, rel)
        files.add(rel)
    return files


def _clear_transfer_volume(volume: Any) -> None:
    for path in ("/inputs", "/outputs", "/callbacks", "/progress"):
        try:
            volume.remove_file(path, recursive=True)
        except FileNotFoundError:
            continue


class ModalUnitOwner:
    """Per-unit handle owner holding isolated call observations and delegating closure."""

    def __init__(
        self,
        group: ModalGroupOwner,
        index: int,
        *,
        sensitive_values: tuple[str, ...] = (),
    ) -> None:
        self._group = group
        self._index = index
        self._sensitive_values = sensitive_values
        self._owner_id = uuid4()
        self._started = time.monotonic()
        self._log_context = run_log_context()
        self._lock = threading.RLock()
        self._observations: list[CallObservation] = []
        self._call_id: str | None = None
        self._task_id: str | None = None
        self._gpu_host: ObservedGPUHost | None = None
        self._diagnostic_write_error: str | None = None
        self._future: Future[SealedDelivery] = Future()
        self._diagnostics: DeliveryDiagnostics | None = None
        self._latest_progress: UnitProgress | None = None
        self._status: Literal[
            "queued", "running", "downloading", "finished", "skipped"
        ] = "queued"
        self._cancel_requested = False
        self._cancel_status: CancellationStatus | None = None
        self._cancel_started = False
        self._force_cancel_started = False
        self._call: ModalFunctionCall | None = None
        self._stop_event = threading.Event()

    def result(self, timeout: float | None = None) -> SealedDelivery:
        return self._future.result(timeout)

    def done(self) -> bool:
        return self._future.done()

    def delivery_diagnostics(self) -> DeliveryDiagnostics | None:
        with self._lock:
            return self._diagnostics

    def latest_progress(self) -> UnitProgress | None:
        """Return the most recent bounded Layer B progress snapshot, if any."""
        with self._lock:
            return self._latest_progress

    def _set_progress(self, progress: UnitProgress) -> None:
        with self._lock:
            self._latest_progress = progress

    def ownership_state(self) -> OwnershipState:
        return self._group.ownership_state()

    def request_close(self, deadline: float) -> None:
        self._group.request_close(deadline)

    def cancel(self) -> CancellationAcknowledgement:
        return self._group.cancel_unit(self._index)

    @property
    def diagnostic_write_error(self) -> str | None:
        """Report observer failure without changing scientific/cleanup authority."""
        with self._lock:
            return self._diagnostic_write_error

    @property
    def observations(self) -> tuple[CallObservation, ...]:
        """Return redacted phase evidence independently of the result future."""
        with self._lock:
            return tuple(self._observations)

    def _set_log_context(self, context: tuple[Any, ...]) -> None:
        with self._lock:
            self._log_context = context

    def _set_diagnostics(self, diagnostics: DeliveryDiagnostics) -> None:
        with self._lock:
            self._diagnostics = diagnostics

    def _set_call_id(self, call_id: object) -> None:
        if (
            isinstance(call_id, str)
            and len(call_id) <= 128
            and _CALL_ID_PATTERN.fullmatch(call_id)
        ):
            with self._lock:
                self._call_id = call_id
            self._group._emit_dispatch_event(
                self._index,
                last_observed_phase="submit",
                ownership_state="pending",
                ended=False,
            )

    def _set_task_id(self, task_id: str | None) -> None:
        if (
            isinstance(task_id, str)
            and len(task_id) <= 128
            and _TASK_ID_PATTERN.fullmatch(task_id)
        ):
            with self._lock:
                self._task_id = task_id

    def _set_gpu_host(self, gpu_host: ObservedGPUHost | None) -> None:
        if isinstance(gpu_host, ObservedGPUHost):
            with self._lock:
                self._gpu_host = gpu_host

    def _observe(
        self,
        phase: CallPhase,
        *,
        error: BaseException | None = None,
        outcome: InertCallResult | None = None,
    ) -> None:
        try:
            self._record_observation(phase, error=error, outcome=outcome)
        except Exception:
            with self._lock:
                self._diagnostic_write_error = "Modal diagnostic observation failed"

    def _record_observation(
        self,
        phase: CallPhase,
        *,
        error: BaseException | None = None,
        outcome: InertCallResult | None = None,
    ) -> None:
        with self._lock:
            if len(self._observations) >= 64:
                return
            event = CallObservation(
                owner_id=self._owner_id,
                sequence=len(self._observations),
                phase=phase,
                elapsed_seconds=time.monotonic() - self._started,
                call_id=self._call_id,
                task_id=self._task_id,
                error_type=(
                    redacted_message(type(error).__name__, self._sensitive_values)[:128]
                    if error is not None
                    else None
                ),
                message=(
                    redacted_message(str(error), self._sensitive_values)
                    if error is not None
                    else redacted_message(outcome.error, self._sensitive_values)
                    if outcome is not None and outcome.error is not None
                    else None
                ),
                core_ownership=outcome.ownership if outcome is not None else None,
                core_entry_id=outcome.entry_id if outcome is not None else None,
                core_retained_working=outcome.retained_working
                if outcome is not None
                else None,
                gpu_host=self._gpu_host,
            )
            self._observations.append(event)
            log_context = self._log_context
        with bind_run_log(*log_context):
            _LOGGER.info("Modal call observation", extra={"modal_event": event})


class ModalGroupOwner:
    """Coordinate one sequential group of Modal unit calls over one ephemeral volume."""

    def __init__(
        self,
        assignments: tuple[AdmittedAssignment, ...],
        software: ModalSoftware,
        dispatch: AssignmentDispatch,
        function: ModalFunction,
        *,
        volume_factory: Callable[[], AbstractContextManager[Any]] | None = None,
        app_name: str | None = None,
        environment_name: str | None = None,
    ) -> None:
        if not assignments:
            msg = "Modal group must contain at least one assignment"
            raise ValueError(msg)
        self._assignments = assignments
        self._software = software
        self._dispatch = dispatch
        self._function = function
        self._app_name = app_name
        self._environment_name = environment_name
        raw_callees = getattr(software, "remote_callees", ())
        self._callback_apps: dict[str, str] = (
            {item.contract.key: item.app_name for item in raw_callees}
            if isinstance(raw_callees, (tuple, list))
            else {}
        )
        self._sensitive_values = sensitive_values(dispatch)
        self._volume_factory = volume_factory or _default_volume_factory
        self._lock = threading.RLock()
        self._units = tuple(
            ModalUnitOwner(self, index, sensitive_values=self._sensitive_values)
            for index in range(len(assignments))
        )
        self._state = OwnershipState.PENDING
        self._unknown = False
        self._group_stopped = False
        self._close_deadline: float | None = None
        self._active_index: int | None = None
        self._active_call: ModalFunctionCall | None = None
        self._cancel_threads: list[threading.Thread] = []
        self._finished = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    @property
    def units(self) -> tuple[ModalUnitOwner, ...]:
        return self._units

    @property
    def observations(self) -> tuple[CallObservation, ...]:
        """Return bounded observations across units in this group."""
        return tuple(event for unit in self._units for event in unit.observations)[:64]

    def start(self) -> None:
        context = run_log_context()
        for unit in self._units:
            unit._set_log_context(context)
            unit._observe("start")
        try:
            self._thread.start()
        except BaseException as error:
            with self._lock:
                self._unknown = True
                self._state = OwnershipState.UNKNOWN
                for unit in self._units:
                    unit._cancel_status = CancellationStatus.UNKNOWN
                    if not unit._future.done():
                        unit._future.set_exception(CommandOwnershipError(_UNKNOWN))
                self._finished.set()
            for unit in self._units:
                unit._observe("failed", error=error)
            msg = "Modal unit thread startup is unresolved"
            raise RuntimeError(msg) from error

    def ownership_state(self) -> OwnershipState:
        with self._lock:
            if self._unknown:
                return OwnershipState.UNKNOWN
            return self._state if self._finished.is_set() else OwnershipState.PENDING

    def cancel_unit(self, index: int) -> CancellationAcknowledgement:
        unit = self._units[index]
        call_to_cancel: ModalFunctionCall | None = None
        deadline: float | None = None
        with self._lock:
            if unit._status == "queued":
                unit._cancel_requested = True
                unit._status = "skipped"
                if self._unknown:
                    unit._cancel_status = CancellationStatus.UNKNOWN
                    if not unit._future.done():
                        unit._future.set_exception(CommandOwnershipError(_UNKNOWN))
                    return CancellationAcknowledgement(
                        CancellationStatus.UNKNOWN, _UNKNOWN
                    )
                unit._cancel_status = CancellationStatus.CONFIRMED
                if not unit._future.done():
                    unit._future.set_exception(CancelledError())
                return CancellationAcknowledgement(CancellationStatus.CONFIRMED)
            if unit._status == "skipped":
                if self._unknown or unit._cancel_status == CancellationStatus.UNKNOWN:
                    return CancellationAcknowledgement(
                        CancellationStatus.UNKNOWN, _UNKNOWN
                    )
                return CancellationAcknowledgement(CancellationStatus.CONFIRMED)
            if unit._status in {"downloading", "finished"}:
                if unit._cancel_status == CancellationStatus.UNKNOWN:
                    return CancellationAcknowledgement(
                        CancellationStatus.UNKNOWN, _UNKNOWN
                    )
                if unit._cancel_status == CancellationStatus.CONFIRMED:
                    return CancellationAcknowledgement(CancellationStatus.CONFIRMED)
                return CancellationAcknowledgement(CancellationStatus.REJECTED)
            # Active running unit
            unit._cancel_requested = True
            unit._stop_event.set()
            if self._active_index == index and self._active_call is not None:
                call_to_cancel = self._active_call
            deadline = (
                self._close_deadline
                if self._close_deadline is not None
                else time.monotonic() + _CLEANUP_SECONDS
            )

        if call_to_cancel is not None:
            self._start_sdk_cancel(unit, call_to_cancel)

        try:
            unit._future.result(max(0.0, deadline - time.monotonic()))
        except TimeoutError:
            force_call: ModalFunctionCall | None = None
            with self._lock:
                self._unknown = True
                self._state = OwnershipState.UNKNOWN
                unit._cancel_status = CancellationStatus.UNKNOWN
                if self._active_index == index and self._active_call is not None:
                    force_call = self._active_call
                else:
                    force_call = unit._call
            if force_call is not None:
                self._start_sdk_cancel(unit, force_call, terminate_containers=True)
            return CancellationAcknowledgement(CancellationStatus.UNKNOWN, _UNKNOWN)
        except BaseException:
            pass

        escalate_call: ModalFunctionCall | None = None
        with self._lock:
            if unit._cancel_status == CancellationStatus.CONFIRMED:
                return CancellationAcknowledgement(CancellationStatus.CONFIRMED)
            if unit._cancel_status == CancellationStatus.REJECTED and not self._unknown:
                return CancellationAcknowledgement(CancellationStatus.REJECTED)
            self._unknown = True
            self._state = OwnershipState.UNKNOWN
            escalate_call = unit._call
        if escalate_call is not None:
            self._start_sdk_cancel(unit, escalate_call, terminate_containers=True)
        return CancellationAcknowledgement(CancellationStatus.UNKNOWN, _UNKNOWN)

    def request_close(self, deadline: float) -> None:
        if not math.isfinite(deadline):
            msg = "Modal close requires a finite local deadline"
            raise ValueError(msg)
        active_unit: ModalUnitOwner | None = None
        active_call: ModalFunctionCall | None = None
        with self._lock:
            if self._finished.is_set() and self._state == OwnershipState.CLOSED:
                return
            self._group_stopped = True
            self._close_deadline = (
                min(self._close_deadline, deadline)
                if self._close_deadline is not None
                else deadline
            )
            deadline = self._close_deadline
            for unit in self._units:
                unit._stop_event.set()
            self._skip_queued_units_locked()
            if self._active_index is not None and self._active_call is not None:
                active_unit = self._units[self._active_index]
                active_call = self._active_call

        if active_unit is not None and active_call is not None:
            self._start_sdk_cancel(active_unit, active_call)

        self._finished.wait(max(0.0, deadline - time.monotonic()))

        late_unit: ModalUnitOwner | None = None
        late_call: ModalFunctionCall | None = None
        with self._lock:
            if (
                self._finished.is_set()
                and not self._unknown
                and self._state == OwnershipState.CLOSED
            ):
                return
            self._unknown = True
            self._state = OwnershipState.UNKNOWN
            if self._active_index is not None and self._active_call is not None:
                late_unit = self._units[self._active_index]
                late_call = self._active_call
            else:
                for unit in self._units:
                    if unit._call is not None and (
                        unit._cancel_status == CancellationStatus.UNKNOWN
                        or unit._status == "running"
                    ):
                        late_unit = unit
                        late_call = unit._call
                        break
        if late_unit is not None and late_call is not None:
            self._start_sdk_cancel(late_unit, late_call, terminate_containers=True)

    def _skip_queued_units_locked(self) -> None:
        for unit in self._units:
            if unit._status == "queued":
                unit._status = "skipped"
                unit._cancel_status = (
                    CancellationStatus.UNKNOWN
                    if self._unknown
                    else CancellationStatus.CONFIRMED
                )
                if not unit._future.done():
                    error: BaseException = (
                        CommandOwnershipError(_UNKNOWN)
                        if self._unknown
                        else CancelledError()
                    )
                    unit._future.set_exception(error)

    def _start_sdk_cancel(
        self,
        unit: ModalUnitOwner,
        call: ModalFunctionCall,
        *,
        terminate_containers: bool = False,
    ) -> None:
        with self._lock:
            if terminate_containers:
                if unit._force_cancel_started:
                    return
                unit._force_cancel_started = True
            else:
                if unit._cancel_started or unit._force_cancel_started:
                    return
                unit._cancel_started = True
            thread = threading.Thread(
                target=self._cancel_sdk,
                args=(unit, call),
                kwargs={"terminate_containers": terminate_containers},
                daemon=True,
            )
            self._cancel_threads.append(thread)
        try:
            thread.start()
        except BaseException as error:
            unit._observe("cancel_failed", error=error)
            with self._lock:
                self._unknown = True
                self._state = OwnershipState.UNKNOWN

    def _cancel_sdk(
        self,
        unit: ModalUnitOwner,
        call: ModalFunctionCall,
        *,
        terminate_containers: bool = False,
    ) -> None:
        unit._observe("cancel_requested")
        try:
            call.cancel(terminate_containers=terminate_containers)
        except BaseException as error:
            unit._observe("cancel_failed", error=error)
        else:
            unit._observe("cancel_returned")

    def _cleanup_deadline(self) -> float:
        with self._lock:
            ordinary = time.monotonic() + _CLEANUP_SECONDS
            return (
                min(ordinary, self._close_deadline)
                if self._close_deadline is not None
                else ordinary
            )

    def _current_close_deadline(self) -> float | None:
        with self._lock:
            return self._close_deadline

    def _join_cancel_threads(self) -> bool:
        deadline = self._cleanup_deadline()
        with self._lock:
            threads = tuple(self._cancel_threads)
        all_joined = True
        for thread in threads:
            if thread.ident is not None:
                thread.join(max(0.0, deadline - time.monotonic()))
                all_joined &= not thread.is_alive()
        return all_joined

    def _is_group_stopped_locked(self) -> bool:
        """Read mutable cross-thread stop flag without stale local narrowing."""
        return self._group_stopped

    def _is_unit_stop_requested_locked(self, unit: ModalUnitOwner) -> bool:
        """Read mutable cross-thread stop or unit-cancel flags."""
        return self._group_stopped or unit._cancel_requested

    def _is_force_cancel_required_locked(self) -> bool:
        """Read mutable cross-thread unknown/deadline state without stale narrowing."""
        return self._unknown or (
            self._close_deadline is not None
            and time.monotonic() >= self._close_deadline
        )

    def _run(self) -> None:
        closed = True
        submitted_any = False
        try:
            with self._lock:
                if self._is_group_stopped_locked():
                    self._skip_queued_units_locked()
                    return
            with self._volume_factory() as vol:
                with self._lock:
                    if self._is_group_stopped_locked():
                        self._skip_queued_units_locked()
                        return
                try:
                    self._upload_group_inputs(vol)
                except Exception as error:
                    message = redacted_message(
                        f"Modal input upload failed: {type(error).__name__}: {error}",
                        self._sensitive_values,
                    )
                    with self._lock:
                        for unit in self._units:
                            if unit._status == "queued":
                                unit._status = "finished"
                                unit._cancel_status = CancellationStatus.REJECTED
                                if not unit._future.done():
                                    unit._future.set_exception(
                                        AssignmentInfrastructureError(message)
                                    )
                    for unit in self._units:
                        unit._observe("failed", error=error)
                else:
                    for index, admitted in enumerate(self._assignments):
                        should_continue, unit_submitted = self._run_unit(
                            index, admitted, vol
                        )
                        submitted_any |= unit_submitted
                        if not should_continue:
                            break

                with self._lock:
                    self._skip_queued_units_locked()

                joined = self._join_cancel_threads()
                with self._lock:
                    deadline_expired = (
                        self._close_deadline is not None
                        and time.monotonic() >= self._close_deadline
                    )
                    can_clean = (
                        closed and joined and not self._unknown and not deadline_expired
                    )
                if can_clean:
                    try:
                        _clear_transfer_volume(vol)
                    except BaseException as error:
                        closed = False
                        self._units[0]._observe("failed", error=error)
                else:
                    closed = False
        except BaseException as error:
            closed = not submitted_any
            with self._lock:
                if not closed:
                    self._unknown = True
                failure: BaseException = (
                    CommandOwnershipError(_UNKNOWN)
                    if not closed
                    else CancelledError()
                    if isinstance(error, CancelledError)
                    else AssignmentInfrastructureError(
                        redacted_message(
                            f"Modal transfer volume setup failed: {type(error).__name__}: {error}",
                            self._sensitive_values,
                        )
                    )
                )
                for unit in self._units:
                    if not unit._future.done():
                        unit._cancel_status = (
                            CancellationStatus.UNKNOWN
                            if not closed
                            else CancellationStatus.REJECTED
                        )
                        unit._future.set_exception(failure)
            self._units[0]._observe("failed", error=error)
        finally:
            joined = self._join_cancel_threads() if closed else False
            with self._lock:
                if (
                    self._close_deadline is not None
                    and time.monotonic() >= self._close_deadline
                ):
                    self._unknown = True
                settled_closed = closed and joined and not self._unknown
                self._state = (
                    OwnershipState.CLOSED if settled_closed else OwnershipState.UNKNOWN
                )
                self._unknown |= self._state == OwnershipState.UNKNOWN
                self._skip_queued_units_locked()
                if self._unknown:
                    for unit in self._units:
                        if not unit._future.done():
                            unit._cancel_status = CancellationStatus.UNKNOWN
                            unit._future.set_exception(CommandOwnershipError(_UNKNOWN))
                self._finished.set()

    def _upload_group_inputs(self, volume: Any) -> None:
        carriers_by_digest: dict[str, Path] = {}
        unit_files: list[tuple[Path, str]] = []
        for index, admitted in enumerate(self._assignments):
            attempt = admitted.attempt
            admission_dir = (
                self._dispatch.admissions_root
                / attempt.assignment.assignment_id
                / str(attempt.generation)
            )
            admission_path = admission_dir / "admission.json"
            record = AdmissionRecord.model_validate_json(admission_path.read_bytes())
            unit_files.append((admission_path, f"/inputs/unit-{index}/admission.json"))
            if record.access_digest is not None:
                unit_files.append(
                    (
                        admission_dir / "external-access.json",
                        f"/inputs/unit-{index}/external-access.json",
                    )
                )
            for table in record.tables:
                _validate_flat_filename(table.filename)
                unit_files.append(
                    (
                        admission_dir / table.filename,
                        f"/inputs/unit-{index}/{table.filename}",
                    )
                )
            for carrier in record.carriers:
                if carrier.digest not in carriers_by_digest:
                    carriers_by_digest[carrier.digest] = (
                        self._dispatch.files_root / carrier.relative_path
                    )

        with volume.batch_upload(force=False) as batch:
            for digest, carrier_path in sorted(carriers_by_digest.items()):
                batch.put_file(str(carrier_path), f"/inputs/carriers/{digest}.bin")
            for local_path, remote_path in unit_files:
                batch.put_file(str(local_path), remote_path)

    def _run_unit(
        self, index: int, admitted: AdmittedAssignment, volume: Any
    ) -> tuple[bool, bool]:
        """Run one sequential unit; return (continue_group, submitted_to_sdk)."""
        unit = self._units[index]
        with self._lock:
            if self._group_stopped or self._unknown:
                return False, False
            if unit._status == "skipped" or unit._cancel_requested:
                unit._status = "skipped"
                unit._cancel_status = CancellationStatus.CONFIRMED
                if not unit._future.done():
                    unit._future.set_exception(CancelledError())
                return True, False
            unit._status = "running"
            self._active_index = index

        submitted = False
        try:
            unit._observe("prepare")
            unit_nonce = uuid4()
            unit_root = transport.WORKING_ROOT / f"unit-{unit_nonce}"
            context = WorkerExecutionContext(
                admission_dir=unit_root / "inputs",
                carriers_root=unit_root / "files",
                output_staging_root=unit_root / "staged",
                working_root=unit_root / "work",
                runtime_env=self._dispatch.runtime_env,
                public_runtime_env=self._dispatch.public_runtime_env,
                application_modules=self._dispatch.application_modules,
                preserve_working=self._dispatch.preserve_working,
            )
            modal_call = prepare_call(
                admitted,
                self._software,
                context,
                sensitive=self._sensitive_values,
            )
            unit_call = ModalUnitCall(
                nonce=unit_nonce,
                transfer_volume_id=volume.object_id,
                unit_index=index,
                call=modal_call,
            )
            encoded = unit_call.model_dump_json().encode()

            with self._lock:
                if self._is_unit_stop_requested_locked(unit):
                    unit._status = "skipped"
                    unit._cancel_status = CancellationStatus.CONFIRMED
                    self._active_index = None
                    if not unit._future.done():
                        unit._future.set_exception(CancelledError())
                    return not self._group_stopped, False

            unit._observe("submit")
            submitted = True
            call = self._function.spawn(encoded)
            with self._lock:
                self._active_call = call
                unit._call = call
                unit._set_call_id(getattr(call, "object_id", None))
                needs_cancel = self._is_unit_stop_requested_locked(unit)
                force_cancel = self._is_force_cancel_required_locked()
            if needs_cancel or force_cancel:
                self._start_sdk_cancel(unit, call, terminate_containers=force_cancel)

            unit._observe("receive")
            unit_done = threading.Event()
            progress_observer = threading.Thread(
                target=self._observe_unit_progress,
                args=(index, unit, admitted, volume, unit_done),
                name="artisan-modal-progress-observer",
                daemon=True,
            )
            progress_observer.start()
            try:
                received = _poll_call_result(
                    call,
                    stop_event=unit._stop_event,
                    deadline_fn=self._current_close_deadline,
                    observe=lambda retry_error: unit._observe(
                        "receive_retry", error=retry_error
                    ),
                    budget_seconds=_POLL_RETRY_BUDGET_SECONDS,
                    initial_backoff_seconds=_POLL_INITIAL_BACKOFF_SECONDS,
                    max_backoff_seconds=_POLL_MAX_BACKOFF_SECONDS,
                )
            finally:
                unit_done.set()
                progress_observer.join(timeout=_PROGRESS_OBSERVER_JOIN_SECONDS)

            unit._observe("decode")
            if not isinstance(received, bytes):
                msg = "Modal worker returned a non-bytes exchange"
                raise TypeError(msg)
            unit_result = ModalUnitResult.model_validate_json(received)
            outcome = unit_result.outcome
            unit._set_task_id(unit_result.task_id)
            unit._set_gpu_host(unit_result.gpu_host)
            unit._observe("core_result", outcome=outcome)
        except BaseException as error:
            unit._observe("failed", error=error)
            force_call: ModalFunctionCall | None = None
            with self._lock:
                self._active_call = None
                self._active_index = None
                if submitted:
                    self._unknown = True
                    unit._status = "finished"
                    unit._cancel_status = CancellationStatus.UNKNOWN
                    force_call = unit._call
                    if not unit._future.done():
                        unit._future.set_exception(CommandOwnershipError(_UNKNOWN))
                else:
                    unit._status = "finished"
                    unit._cancel_status = CancellationStatus.REJECTED
                    if not unit._future.done():
                        unit._future.set_exception(
                            AssignmentInfrastructureError(
                                redacted_message(
                                    f"Modal unit preparation failed: {type(error).__name__}: {error}",
                                    self._sensitive_values,
                                )
                            )
                        )
            if force_call is not None:
                self._start_sdk_cancel(unit, force_call, terminate_containers=True)
            self._emit_dispatch_event(
                index,
                last_observed_phase="failed",
                ownership_state="unknown" if submitted else "closed",
                ended=True,
            )
            return False, submitted

        return self._settle_unit_outcome(index, unit, admitted, outcome, volume), True

    def _settle_unit_outcome(
        self,
        index: int,
        unit: ModalUnitOwner,
        admitted: AdmittedAssignment,
        outcome: InertCallResult,
        volume: Any,
    ) -> bool:
        if outcome.ownership != OwnershipState.CLOSED or outcome.reply is None:
            if outcome.diagnostics is not None:
                unit._set_diagnostics(outcome.diagnostics)
            force_call: ModalFunctionCall | None = None
            with self._lock:
                self._active_call = None
                self._active_index = None
                unit._status = "finished"
                if outcome.ownership == OwnershipState.UNKNOWN:
                    self._unknown = True
                    unit._cancel_status = CancellationStatus.UNKNOWN
                    force_call = unit._call
                    if not unit._future.done():
                        unit._future.set_exception(
                            CommandOwnershipError(
                                redacted_message(
                                    outcome.error or _UNKNOWN,
                                    self._sensitive_values,
                                )
                            )
                        )
                elif outcome.cancelled:
                    unit._call = None
                    unit._cancel_status = CancellationStatus.CONFIRMED
                    if not unit._future.done():
                        unit._future.set_exception(CancelledError())
                    self._emit_dispatch_event(
                        index,
                        last_observed_phase="cancel_returned",
                        ownership_state="closed",
                        ended=True,
                    )
                    return not self._group_stopped
                else:
                    unit._call = None
                    unit._cancel_status = CancellationStatus.REJECTED
                    if not unit._future.done():
                        unit._future.set_exception(
                            AssignmentInfrastructureError(
                                redacted_message(
                                    outcome.error
                                    or "Modal worker infrastructure failed",
                                    self._sensitive_values,
                                )
                            )
                        )
                    self._emit_dispatch_event(
                        index,
                        last_observed_phase="failed",
                        ownership_state="closed",
                        ended=True,
                    )
                    return False
            if force_call is not None:
                self._start_sdk_cancel(unit, force_call, terminate_containers=True)
            self._emit_dispatch_event(
                index,
                last_observed_phase="failed",
                ownership_state="unknown",
                ended=True,
            )
            return False

        try:
            reply = AssignmentReply.model_validate_json(outcome.reply)
            if reply.attempt != admitted.attempt:
                msg = "Worker reply belongs to a different admitted attempt"
                raise ValueError(msg)
        except Exception as error:
            unit._observe("failed", error=error)
            with self._lock:
                self._active_call = None
                self._active_index = None
                unit._call = None
                unit._status = "finished"
                unit._cancel_status = CancellationStatus.REJECTED
                if not unit._future.done():
                    unit._future.set_exception(error)
            return False

        if reply.diagnostics is not None:
            unit._set_diagnostics(reply.diagnostics)

        if reply.kind == "success":
            assert reply.receipt is not None
            with self._lock:
                self._active_call = None
                unit._call = None
                unit._status = "downloading"
            try:
                local_receipt = self._download_and_publish(volume, index, reply.receipt)
            except Exception as error:
                unit._observe("failed", error=error)
                with self._lock:
                    self._active_index = None
                    unit._status = "finished"
                    unit._cancel_status = CancellationStatus.REJECTED
                    if not unit._future.done():
                        unit._future.set_exception(error)
                return False

            with self._lock:
                self._active_index = None
                unit._status = "finished"
                unit._cancel_status = CancellationStatus.REJECTED
                if not unit._future.done():
                    unit._future.set_result(local_receipt)
                stopped = self._group_stopped
            unit._observe("complete")
            self._emit_dispatch_event(
                index,
                last_observed_phase="complete",
                ownership_state="closed",
                ended=True,
            )
            return not stopped

        try:
            reply.result(admitted.attempt, sensitive_values=self._sensitive_values)
        except Exception as reply_error:
            failure = reply_error
        else:
            failure = RuntimeError("Failed worker reply did not raise an error")

        force_ownership_call: ModalFunctionCall | None = None
        with self._lock:
            self._active_call = None
            self._active_index = None
            unit._status = "finished"
            if reply.kind == "ownership":
                self._unknown = True
                unit._cancel_status = CancellationStatus.UNKNOWN
                force_ownership_call = unit._call
            else:
                unit._call = None
                unit._cancel_status = CancellationStatus.REJECTED
            if not unit._future.done():
                unit._future.set_exception(failure)
            stopped = self._group_stopped

        if force_ownership_call is not None:
            self._start_sdk_cancel(
                unit, force_ownership_call, terminate_containers=True
            )
        if reply.kind == "science":
            unit._observe("complete")
            self._emit_dispatch_event(
                index,
                last_observed_phase="complete",
                ownership_state="closed",
                ended=True,
            )
            return not stopped
        unit._observe("failed", error=failure)
        self._emit_dispatch_event(
            index,
            last_observed_phase="failed",
            ownership_state="unknown" if reply.kind == "ownership" else "closed",
            ended=True,
        )
        return False

    def _emit_dispatch_event(
        self,
        index: int,
        *,
        last_observed_phase: str | None = None,
        ownership_state: Literal["pending", "closed", "unknown"] | None = None,
        ended: bool = False,
    ) -> None:
        callback = self._dispatch.on_dispatch_event
        if callback is None:
            return
        admitted = self._assignments[index]
        unit = self._units[index]
        with unit._lock:
            call_id = unit._call_id
            task_id = unit._task_id
        event = DispatchEvent(
            attempt=admitted.attempt,
            provider="modal",
            remote_handle_id=call_id,
            task_id=task_id,
            app_name=self._app_name,
            environment_name=self._environment_name,
            callback_apps=dict(self._callback_apps),
            last_observed_phase=last_observed_phase,
            ownership_state=ownership_state,
            ended=ended,
        )
        with suppress(Exception):
            callback(event)

    def _observe_unit_progress(
        self,
        index: int,
        unit: ModalUnitOwner,
        admitted: AdmittedAssignment,
        volume: Any,
        stop_event: threading.Event,
    ) -> None:
        remote_path = f"/progress/unit-{index}.json"
        last_raw: bytes | None = None
        while not stop_event.wait(_PROGRESS_POLL_INTERVAL_SECONDS):
            try:
                buf = io.BytesIO()
                volume.read_file_into_fileobj(remote_path, buf)
                raw = buf.getvalue()
                if not raw or raw == last_raw:
                    continue
                last_raw = raw
                snapshot = parse_progress_bytes(
                    raw, sensitive_values=self._sensitive_values
                )
                if snapshot is None:
                    continue
                unit._set_progress(snapshot)
                sink = self._dispatch.on_unit_progress
                if sink is not None and isinstance(admitted, AdmittedAssignment):
                    with suppress(Exception):
                        sink(admitted.attempt, snapshot)
            except FileNotFoundError:
                continue
            except Exception:
                continue

    def _download_and_publish(
        self, volume: Any, unit_index: int, receipt: SealedDelivery
    ) -> SealedDelivery:
        delivery_id = receipt.delivery.delivery_id
        _validate_flat_filename(delivery_id)
        remote_dir = f"/outputs/unit-{unit_index}/{delivery_id}"
        staging_root = self._dispatch.staging_root
        staging_root.mkdir(parents=True, exist_ok=True)
        final_dir = staging_root / delivery_id
        if final_dir.exists() or final_dir.is_symlink():
            msg = f"Retained delivery already exists in staging root: {delivery_id}"
            raise StoreIntegrityError(msg)

        for attempt in range(_DOWNLOAD_ATTEMPTS):
            temp_dir = Path(
                tempfile.mkdtemp(prefix=f".download-{delivery_id}-", dir=staging_root)
            )
            try:
                seal_temp = temp_dir / RETAINED_SEAL_FILENAME
                _download_file(
                    volume, f"{remote_dir}/{RETAINED_SEAL_FILENAME}", seal_temp
                )
                seal_bytes = seal_temp.read_bytes()
                if compute_content_digest(seal_bytes) != receipt.seal_digest:
                    msg = (
                        "Downloaded retained seal digest does not match worker receipt"
                    )
                    raise StoreIntegrityError(msg)
                manifest = StagedResultManifest.model_validate_json(seal_bytes)
                if canonical_json_bytes(manifest.model_dump(mode="json")) != seal_bytes:
                    msg = "Downloaded retained seal encoding is not canonical"
                    raise StoreIntegrityError(msg)
                if manifest.completion.delivery != receipt.delivery:
                    msg = "Downloaded retained seal has different delivery ownership"
                    raise StoreIntegrityError(msg)

                expected_payloads: dict[str, tuple[str, int]] = {
                    table.filename: (table.digest, table.size_bytes)
                    for table in manifest.tables
                }
                for carrier in manifest.carriers:
                    expected_payloads[carrier.filename] = (
                        carrier.digest,
                        carrier.size_bytes,
                    )

                remote_files = _list_remote_files(volume, remote_dir, temp_dir)
                expected_files = set(expected_payloads) | {RETAINED_SEAL_FILENAME}
                if remote_files != expected_files:
                    msg = (
                        "Downloaded delivery files do not match retained seal manifest"
                    )
                    raise StoreIntegrityError(msg)

                for filename, (expected_digest, expected_size) in sorted(
                    expected_payloads.items()
                ):
                    target = _confined_path(temp_dir, filename)
                    _download_file(volume, f"{remote_dir}/{filename}", target)
                    with target.open("rb") as stream:
                        observed = compute_stream_digest(stream)
                    if observed != (expected_digest, expected_size):
                        msg = f"Downloaded output file digest mismatch: {filename}"
                        raise StoreIntegrityError(msg)

                final_dir.mkdir(parents=True, exist_ok=False)
                try:
                    for filename in sorted(expected_payloads):
                        os.replace(temp_dir / filename, final_dir / filename)
                    os.replace(
                        temp_dir / RETAINED_SEAL_FILENAME,
                        final_dir / RETAINED_SEAL_FILENAME,
                    )
                except BaseException:
                    if not (final_dir / RETAINED_SEAL_FILENAME).exists():
                        shutil.rmtree(final_dir, ignore_errors=True)
                    raise

                return SealedDelivery(
                    delivery=receipt.delivery,
                    seal_uri=uri_join(
                        str(staging_root), delivery_id, RETAINED_SEAL_FILENAME
                    ),
                    seal_digest=receipt.seal_digest,
                )
            except (StoreIntegrityError, ValueError, ValidationError):
                raise
            except Exception:
                if attempt + 1 >= _DOWNLOAD_ATTEMPTS:
                    raise
                time.sleep(_DOWNLOAD_BACKOFF_SECONDS * (attempt + 1))
            finally:
                if temp_dir.exists():
                    shutil.rmtree(temp_dir, ignore_errors=True)

        msg = "Modal output download exhausted retry attempts"
        raise RuntimeError(msg)


def modal_owner_observations(owner: WorkerOwner) -> tuple[CallObservation, ...]:
    """Read a Modal owner's bounded diagnostic snapshot without polling or waiting.

    Observations do not establish cleanup. Check the owner's ownership_state()
    separately; only CLOSED confirms that its required cleanup has finished.

    Args:
        owner: The worker owner returned by the Modal runner.

    Returns:
        Up to 64 frozen, redacted observations in their recorded order. Later
        observations do not change a previously returned tuple.

    Raises:
        TypeError: If the owner is not a Modal worker owner.
    """
    if isinstance(owner, (ModalUnitOwner, ModalGroupOwner)):
        return owner.observations
    msg = "Expected a Modal worker owner"
    raise TypeError(msg)
