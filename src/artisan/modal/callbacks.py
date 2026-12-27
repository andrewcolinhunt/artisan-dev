"""Remote Modal callback worker entrypoint and parent-container dispatcher."""

from __future__ import annotations

import shutil
import threading
import time
import traceback
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager, suppress
from contextvars import ContextVar
from dataclasses import dataclass, replace
from functools import partial
from pathlib import Path
from typing import Any, Literal, Self
from uuid import UUID, uuid4

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    model_validator,
)

from artisan.composites.base.called_operations import CapturedCalledOperation
from artisan.errors import ArtisanError
from artisan.execution.callback_client import CallbackExecutionError
from artisan.execution.callback_router import (
    _compile_in_process_plan,
    _invoke_callback_creator_partition,
    inside_callback_scope,
)
from artisan.execution.callback_wire import (
    collect_blob_paths,
    collect_response_blob_paths,
    confine_relative_path,
    hydrate_request_inputs,
    serialize_result_to_response,
)
from artisan.execution.inputs.local_context import capture_local_context
from artisan.execution.local_assignment import PreparedLocalBindings
from artisan.execution.local_execution import execute_local_call, local_inputs
from artisan.execution.progress import report_progress
from artisan.execution.unit_command_gate import UnitCommandGate
from artisan.execution.worker_bootstrap import PreparedProcessCall, execute_worker_call
from artisan.modal._polling import (
    POLL_INITIAL_BACKOFF_SECONDS,
    POLL_MAX_BACKOFF_SECONDS,
    POLL_RETRY_BUDGET_SECONDS,
    _poll_call_result,
)
from artisan.modal.bindings import (
    ModalFunctionRuntime,
    ModalRuntimePayload,
    RemoteModalCalledOperation,
)
from artisan.modal.diagnostics import redacted_message
from artisan.modal.gpu import capture_worker_gpu
from artisan.modal.runtime import (
    is_modal_input_cancellation,
    try_capture_modal_task_id,
    verify_modal_function,
    verify_modal_runtime,
)
from artisan.modal.worker import verify_worker_activation
from artisan.orchestration.runner_api import (
    CommandOwnershipError,
    OwnershipState,
    PreparedCalleePayload,
)
from artisan.schemas.execution.callback_wire import (
    CallbackError,
    CallbackResponse,
    CalleeInvocationRequest,
)
from artisan.schemas.specs.input_models import FrozenInputContext
from artisan.utils._command_supervisor import CLEANUP_SECONDS
from artisan.utils.command_supervisor import (
    attached_worker_unit,
    attachment_sensitive_values,
    close_command_scope,
    managed_invocation,
    mark_active_invocation_uncertain,
    reject_nested_native_scope,
)
from artisan.utils.configuration_secrets import sensitive_environment
from artisan.utils.external_tools import redact_values

CALLBACK_WORKING_ROOT = Path("/tmp/artisan-modal-callbacks")
_POLL_RETRY_BUDGET_SECONDS = POLL_RETRY_BUDGET_SECONDS
_POLL_INITIAL_BACKOFF_SECONDS = POLL_INITIAL_BACKOFF_SECONDS
_POLL_MAX_BACKOFF_SECONDS = POLL_MAX_BACKOFF_SECONDS
_lease = threading.Lock()
_retained_gates: list[tuple[UnitCommandGate, Path | None]] = []


@dataclass(frozen=True)
class _ModalCallbackTransfer:
    volume_id: str
    prefix: str


_transfer_scope: ContextVar[_ModalCallbackTransfer | None] = ContextVar(
    "artisan_modal_callback_transfer", default=None
)


@contextmanager
def modal_callback_transfer_scope(*, volume_id: str, prefix: str) -> Iterator[None]:
    """Bind the parent unit's ephemeral transfer volume for remote callbacks."""
    token = _transfer_scope.set(
        _ModalCallbackTransfer(volume_id=volume_id, prefix=prefix.rstrip("/"))
    )
    try:
        yield
    finally:
        _transfer_scope.reset(token)


class ModalCallbackCall(BaseModel):
    """One remote Modal callback invocation with sealed callee code and JSON request."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    domain: Literal["artisan.modal-callback-call"] = "artisan.modal-callback-call"
    nonce: UUID
    call_id: str = Field(min_length=1, pattern=r"^[A-Za-z0-9_.-]+$")
    transfer_volume_id: str = Field(min_length=1, max_length=256)
    transfer_prefix: str = Field(min_length=1)
    function: ModalFunctionRuntime
    runtime: ModalRuntimePayload
    callee_payload: PreparedCalleePayload
    request: CalleeInvocationRequest

    @model_validator(mode="after")
    def _validate_call_id(self) -> Self:
        if self.request.call_id != self.call_id:
            msg = "Modal callback call_id differs from its invocation request"
            raise ValueError(msg)
        return self


class ModalCallbackResult(BaseModel):
    """Closed result or ownership failure returned from a remote Modal callback."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    domain: Literal["artisan.modal-callback-result"] = "artisan.modal-callback-result"
    nonce: UUID
    call_id: str = Field(min_length=1)
    ownership: Literal[OwnershipState.CLOSED, OwnershipState.UNKNOWN]
    response: CallbackResponse | None = None
    error: CallbackError | None = None
    output_attempt_id: UUID | None = None
    task_id: str | None = Field(
        default=None, pattern=r"^ta-[A-Za-z0-9]+$", max_length=128
    )

    @model_validator(mode="after")
    def _validate_outcome(self) -> Self:
        if self.ownership == OwnershipState.UNKNOWN:
            if self.response is not None:
                msg = "Unknown callback ownership cannot carry a success response"
                raise ValueError(msg)
        elif (self.response is None) == (self.error is None):
            msg = "Closed callback result requires exactly one response or error"
            raise ValueError(msg)
        if self.response is None and self.output_attempt_id is not None:
            msg = "Callback result without a response cannot carry an output_attempt_id"
            raise ValueError(msg)
        return self


def _open_transfer_volume(volume_id: str) -> Any:
    import modal

    return modal.Volume.from_id(volume_id)


def _lookup_modal_cls(callee: RemoteModalCalledOperation) -> Any:
    from artisan.modal._cls_workers import bind_worker_cls

    return bind_worker_cls(
        callee.app_name,
        callee.cls_name,
        callee.method_name,
        callee.function,
        environment_name=callee.environment_name,
        max_containers=callee.max_containers,
    )


def _download_blobs(
    volume: Any,
    transfer_prefix: str,
    rel_paths: Sequence[str],
    call_dir: Path,
    *,
    required_prefix: str,
) -> None:
    for rel_path in rel_paths:
        local_path = confine_relative_path(
            call_dir, rel_path, required_prefix=required_prefix
        )
        local_path.parent.mkdir(parents=True, exist_ok=True)
        remote_path = f"{transfer_prefix.rstrip('/')}/{rel_path}"
        with local_path.open("wb") as stream:
            volume.read_file_into_fileobj(remote_path, stream)


def _upload_blobs(
    volume: Any,
    transfer_prefix: str,
    rel_paths: Sequence[str],
    call_dir: Path,
    *,
    required_prefix: str,
) -> None:
    if not rel_paths:
        return
    with volume.batch_upload(force=False) as batch:
        for rel_path in rel_paths:
            local_path = confine_relative_path(
                call_dir, rel_path, required_prefix=required_prefix
            )
            remote_path = f"{transfer_prefix.rstrip('/')}/{rel_path}"
            batch.put_file(str(local_path), remote_path)


def _finish_gate(gate: UnitCommandGate, *, failed: bool) -> bool:
    deadline = time.monotonic() + CLEANUP_SECONDS
    if failed:
        try:
            gate.request_close(deadline)
        except BaseException:
            return False
    try:
        return gate.finish(deadline).state == "closed"
    except BaseException:
        return False


_CallbackPhase = Literal[
    "pre_gate",
    "in_gate",
    "post_gate_closed",
    "post_gate_unknown",
]


def invoke_callback(encoded: bytes) -> bytes:
    """Execute one remote Modal callback under an exclusive lease.

    If command cleanup cannot be confirmed, the container lease remains locked
    and local scratch is retained so the warm container is never reused after an
    unresolved invocation. Cooperative Modal ``InputCancellation`` releases the
    lease and scratch only when gate cleanup is confirmed ``CLOSED``, then
    re-raises so Modal's container I/O manager completes cancellation natively.
    """
    request = ModalCallbackCall.model_validate_json(encoded)
    if not _lease.acquire(blocking=False):
        msg = "Modal callback worker already has an active or unresolved call"
        raise CommandOwnershipError(msg)
    closed = False
    call_dir: Path | None = None
    preserve_working = False
    gate: UnitCommandGate | None = None
    phase: _CallbackPhase = "pre_gate"
    try:
        reject_nested_native_scope()
        preserve_working = request.request.preserve_working
        call_dir = CALLBACK_WORKING_ROOT / f"call-{request.nonce}"
        call_dir.mkdir(parents=True, exist_ok=True)
        work_root = call_dir / "work"
        gate = UnitCommandGate()
        phase = "in_gate"
        unknown = False
        failed_for_gate = False
        invocation: Any = None
        response: CallbackResponse | None = None
        error_payload: CallbackError | None = None
        output_attempt_id: UUID | None = None
        sensitive = (
            *sensitive_environment(
                request.request.runtime_env, request.request.public_runtime_env
            ).values(),
            gate.secret,
        )

        try:
            verify_worker_activation()
            verify_modal_runtime(request.runtime)
            verify_modal_function(request.function)
            gpu_alloc = capture_worker_gpu(
                request.function.gpu_count,
                expected_gpu_type=request.function.gpu_type,
            )
            verified_mounts = tuple(
                mount.mount_path for mount in request.function.volumes
            )
            with attached_worker_unit(gate), managed_invocation() as invocation:
                captured, callee_bindings = execute_worker_call(
                    PreparedProcessCall[
                        tuple[CapturedCalledOperation, PreparedLocalBindings]
                    ](
                        request.callee_payload.header,
                        request.callee_payload.payload,
                    )
                )
                callee_bindings = replace(callee_bindings, native_gpu=gpu_alloc)
                plan = _compile_in_process_plan(captured, request.request.params)
                callee_bindings.verify(plan)

                input_blobs = collect_blob_paths(
                    request.request.inputs,
                    request.request.associations,
                    request.request.config_references,
                )
                volume: Any = None
                if input_blobs:
                    volume = _open_transfer_volume(request.transfer_volume_id)
                    _download_blobs(
                        volume,
                        request.transfer_prefix,
                        input_blobs,
                        call_dir,
                        required_prefix="in",
                    )

                live_inputs, live_assocs, live_refs = hydrate_request_inputs(
                    request.request.inputs,
                    call_dir=call_dir,
                    associations=request.request.associations,
                    config_references=request.request.config_references,
                    default_step_number=request.request.step_number,
                )
                identity = uuid4().hex
                selected = local_inputs(plan, live_inputs)
                context = FrozenInputContext(
                    identity,
                    selected,
                    live_assocs,
                    live_refs,
                )
                frozen_context, captured_ctx = capture_local_context(plan, context)
                work_root.mkdir(parents=True, exist_ok=True)
                with inside_callback_scope():
                    result = execute_local_call(
                        plan,
                        context.artifacts,
                        partial(_invoke_callback_creator_partition, root=work_root),
                        work_root,
                        identity=identity,
                        context=frozen_context,
                        captured=captured_ctx,
                        external_files=callee_bindings.external_files,
                        verified_mounts=verified_mounts,
                        adapter_factory=lambda: lambda op,
                        path: callee_bindings.adapter(
                            op,
                            path,
                            runtime_env=request.request.runtime_env,
                            public_runtime_env=request.request.public_runtime_env,
                            step_number=request.request.step_number,
                        ),
                        step_number=request.request.step_number,
                        isolate_inputs=True,
                    )
                if not close_command_scope():
                    raise CommandOwnershipError()
                response = serialize_result_to_response(
                    request.call_id, result, call_dir=call_dir
                )
                output_blobs = collect_response_blob_paths(response)
                if output_blobs:
                    if volume is None:
                        volume = _open_transfer_volume(request.transfer_volume_id)
                    output_attempt_id = uuid4()
                    output_prefix = (
                        f"{request.transfer_prefix.rstrip('/')}/out-{output_attempt_id}"
                    )
                    _upload_blobs(
                        volume,
                        output_prefix,
                        output_blobs,
                        call_dir,
                        required_prefix="out",
                    )
        except BaseException as exc:
            failed_for_gate = True
            output_attempt_id = None
            if isinstance(exc, CommandOwnershipError):
                unknown = True
            if not isinstance(exc, Exception):
                raise
            all_sensitive = (*sensitive, *attachment_sensitive_values())
            error_code = exc.code if isinstance(exc, ArtisanError) else None
            error_payload = CallbackError(
                call_id=request.call_id,
                error_type=type(exc).__name__,
                error_code=error_code,
                message=redacted_message(str(exc) or type(exc).__name__, all_sensitive),
                traceback=redact_values(
                    "".join(
                        traceback.format_exception(type(exc), exc, exc.__traceback__)
                    ),
                    all_sensitive,
                ),
            )
            response = None
        finally:
            if invocation is not None and invocation.uncertain:
                unknown = True
            gate_closed = _finish_gate(gate, failed=failed_for_gate or unknown)
            if not gate_closed:
                unknown = True
            phase = "post_gate_unknown" if unknown else "post_gate_closed"
            if unknown:
                _retained_gates.append((gate, call_dir))

        task_id = try_capture_modal_task_id(request.runtime)
        if unknown:
            return (
                ModalCallbackResult(
                    nonce=request.nonce,
                    call_id=request.call_id,
                    ownership=OwnershipState.UNKNOWN,
                    response=None,
                    error=error_payload
                    or CallbackError(
                        call_id=request.call_id,
                        error_type="CommandOwnershipError",
                        message="Remote Modal callback cleanup could not be confirmed",
                    ),
                    task_id=task_id,
                )
                .model_dump_json()
                .encode()
            )
        closed = True
        return (
            ModalCallbackResult(
                nonce=request.nonce,
                call_id=request.call_id,
                ownership=OwnershipState.CLOSED,
                response=response,
                error=error_payload,
                output_attempt_id=output_attempt_id,
                task_id=task_id,
            )
            .model_dump_json()
            .encode()
        )
    except BaseException as error:
        if is_modal_input_cancellation(error):
            closed = phase in {"pre_gate", "post_gate_closed"}
        raise
    finally:
        if call_dir is not None and closed and not preserve_working:
            try:
                if call_dir.exists():
                    shutil.rmtree(call_dir)
            except BaseException:
                closed = False
                raise
        if closed:
            _lease.release()


class RemoteModalCallbackDispatcher:
    """Dispatch remote Modal callbacks from Container 1 over the parent transfer volume."""

    def __init__(
        self,
        callees: Sequence[RemoteModalCalledOperation],
    ) -> None:
        self._callees: dict[str, RemoteModalCalledOperation] = {
            item.contract.key: item for item in callees
        }
        self._functions: dict[str, Any] = {}
        self._lock = threading.Lock()

    def _get_function(
        self, selection_key: str
    ) -> tuple[RemoteModalCalledOperation, Any]:
        callee = self._callees.get(selection_key)
        if callee is None:
            msg = f"No remote Modal callee bound for key {selection_key!r}"
            raise ValueError(msg)
        with self._lock:
            fn = self._functions.get(selection_key)
            if fn is None:
                fn = _lookup_modal_cls(callee)
                self._functions[selection_key] = fn
            return callee, fn

    def invoke(
        self,
        selection_key: str,
        request: CalleeInvocationRequest,
        *,
        call_dir: Path,
        cancel_callback: Callable[[Callable[[], None] | None], None],
    ) -> CallbackResponse:
        callee, fn = self._get_function(selection_key)
        scope = _transfer_scope.get()
        if scope is None:
            msg = "Remote Modal callback requires an active Modal unit transfer scope"
            raise RuntimeError(msg)
        transfer_prefix = f"{scope.prefix}/{request.call_id}"
        input_blobs = collect_blob_paths(
            request.inputs,
            request.associations,
            request.config_references,
        )
        volume: Any = None
        volume_touched = False
        try:
            if input_blobs:
                volume = _open_transfer_volume(scope.volume_id)
                _upload_blobs(
                    volume,
                    transfer_prefix,
                    input_blobs,
                    call_dir,
                    required_prefix="in",
                )
                volume_touched = True
            nonce = uuid4()
            modal_call = ModalCallbackCall(
                nonce=nonce,
                call_id=request.call_id,
                transfer_volume_id=scope.volume_id,
                transfer_prefix=transfer_prefix,
                function=callee.function,
                runtime=callee.runtime,
                callee_payload=callee.callee_payload,
                request=request,
            )
            call = fn.spawn(modal_call.model_dump_json().encode())
            remote_call_id = getattr(call, "object_id", None)
            if isinstance(remote_call_id, str) and remote_call_id:
                report_progress(
                    f"callback_running:{selection_key}",
                    message=f"Waiting on remote callback {selection_key}",
                    metrics={
                        "callback_key": selection_key,
                        "remote_call_id": remote_call_id,
                    },
                )
            stop_event = threading.Event()
            cancel_lock = threading.Lock()
            cancel_sent = False

            def _cancel_call() -> None:
                nonlocal cancel_sent
                stop_event.set()
                with cancel_lock:
                    if cancel_sent:
                        return
                    cancel_sent = True
                call.cancel(terminate_containers=False)

            cancel_callback(_cancel_call)
            try:
                raw_reply = _poll_call_result(
                    call,
                    stop_event=stop_event,
                    budget_seconds=_POLL_RETRY_BUDGET_SECONDS,
                    initial_backoff_seconds=_POLL_INITIAL_BACKOFF_SECONDS,
                    max_backoff_seconds=_POLL_MAX_BACKOFF_SECONDS,
                )
            except BaseException:
                with suppress(BaseException):
                    _cancel_call()
                raise
            finally:
                cancel_callback(None)
            if not isinstance(raw_reply, bytes):
                msg = "Modal callback worker returned a non-bytes exchange"
                raise TypeError(msg)
            result = ModalCallbackResult.model_validate_json(raw_reply)
            if result.nonce != nonce or result.call_id != request.call_id:
                msg = "Modal callback reply does not match its invocation request"
                raise ValueError(msg)
            if result.ownership == OwnershipState.UNKNOWN:
                mark_active_invocation_uncertain()
                detail = (
                    result.error.message
                    if result.error is not None
                    else "Remote Modal callback cleanup could not be confirmed"
                )
                raise CommandOwnershipError(detail)
            if result.error is not None:
                if result.error.error_type == "CommandOwnershipError":
                    mark_active_invocation_uncertain()
                    raise CommandOwnershipError(result.error.message)
                raise CallbackExecutionError(
                    error_type=result.error.error_type,
                    error_code=result.error.error_code,
                    message=result.error.message,
                    remote_traceback=result.error.traceback,
                )
            assert result.response is not None
            output_blobs = collect_response_blob_paths(result.response)
            if output_blobs:
                if result.output_attempt_id is None:
                    msg = "Modal callback output blobs require an output_attempt_id"
                    raise ValueError(msg)
                if volume is None:
                    volume = _open_transfer_volume(scope.volume_id)
                volume_touched = True
                output_prefix = f"{transfer_prefix}/out-{result.output_attempt_id}"
                _download_blobs(
                    volume,
                    output_prefix,
                    output_blobs,
                    call_dir,
                    required_prefix="out",
                )
            return result.response
        finally:
            if volume_touched and volume is not None:
                with suppress(Exception):
                    volume.remove_file(transfer_prefix, recursive=True)
