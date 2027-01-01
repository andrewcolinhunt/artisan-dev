"""Parent-worker callback routing, local isolated dispatch, and AF_UNIX IPC server."""

from __future__ import annotations

import hmac
import json
import os
import secrets
import shutil
import socket
import tempfile
import threading
import time
import traceback
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager, nullcontext, suppress
from contextvars import ContextVar, copy_context
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, Protocol
from uuid import uuid4

from fsspec import AbstractFileSystem
from pydantic import BaseModel

from artisan.composites.base.called_operations import (
    CapturedCalledOperation,
    request_parameters,
)
from artisan.composites.base.compiled import CompiledPlan
from artisan.composites.base.compiler import Definition, compile_definition
from artisan.composites.base.snapshots import execution_contract, invocation_policy
from artisan.errors import ArtisanError
from artisan.execution.callback_client import (
    CALLBACK_DIR_ENV,
    CALLBACK_ENV,
    CALLBACK_PROTOCOL_VERSION,
    CALLBACK_SOCKET_ENV,
    CALLBACK_TOKEN_ENV,
    receive_frame,
    send_frame,
)
from artisan.execution.callback_wire import (
    hydrate_request_inputs,
    hydrate_response_to_result,
    serialize_inputs_to_wire,
    serialize_result_to_response,
)
from artisan.execution.composition import ExecuteAdapter
from artisan.execution.compute.base import ExecuteRouter
from artisan.execution.compute.native_routing import native_router
from artisan.execution.environments.observed_worker import (
    ObservedWorker,
    write_observed_worker_config,
)
from artisan.execution.external_access import freeze_external_files
from artisan.execution.inputs.local_context import capture_local_context
from artisan.execution.invocation import InvocationPaths, invoke_operation
from artisan.execution.local_profile import LocalWorkerProfile
from artisan.execution.local_software import LocalSoftware
from artisan.execution.progress import PROGRESS_FILE_ENV, report_progress
from artisan.execution.recording.commands import operation_command_scope
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.external_descriptor import PreparedExternalFiles
from artisan.schemas.composites.plan import CalledOperationContract, DefinitionIdentity
from artisan.schemas.execution.artifact_result import ArtifactResult
from artisan.schemas.execution.callback_wire import (
    CallbackError,
    CallbackRequest,
    CallbackResponse,
    CalleeInvocationRequest,
    FileItem,
    TypedArtifactItem,
)
from artisan.schemas.execution.called_operations import (
    IsolatedLocalCalledOperation,
    PreparedCalledOperation,
)
from artisan.schemas.execution.gpu import NativeGPUAllocation
from artisan.schemas.execution.prepared_environment import PreparedNativeEnvironment
from artisan.schemas.specs.input_models import FrozenInputContext
from artisan.utils.command_supervisor import (
    CLEANUP_SECONDS,
    CommandOwnershipError,
    CommandScope,
    ManagedProcess,
    check_command_scope,
    command_scope,
    has_command_scope,
    managed_invocation,
    mark_active_invocation_uncertain,
    scoped_child_invocation,
)
from artisan.utils.external_tools import redact_values

if TYPE_CHECKING:
    from artisan.execution.compute.prepared import PreparedExecuteRouter
    from artisan.execution.recording.delivery_diagnostics import DeliveryRecorder

_inside_callback: ContextVar[bool] = ContextVar(
    "artisan_inside_callback", default=False
)
_active_router: ContextVar[CallbackRouter | None] = ContextVar(
    "artisan_callback_router", default=None
)


def is_inside_callback() -> bool:
    """Report whether the current execution context is already inside a callback."""
    return _inside_callback.get()


@contextmanager
def inside_callback_scope() -> Iterator[None]:
    """Enforce depth-1 callback nesting inside the current thread/context."""
    token = _inside_callback.set(True)
    try:
        yield
    finally:
        _inside_callback.reset(token)


def active_callback_router() -> CallbackRouter | None:
    """Return the bound Process-1 CallbackRouter, or None outside a caller phase."""
    return _active_router.get()


@contextmanager
def bind_callback_router(router: CallbackRouter) -> Iterator[None]:
    """Bind a Process-1 CallbackRouter for native phases of a calling operation."""
    current = _active_router.get()
    if current is not None and current is not router:
        msg = "Cannot replace an active callback router"
        raise ValueError(msg)
    token = _active_router.set(router)
    try:
        yield
    finally:
        _active_router.reset(token)


class IsolatedCallbackDispatcher(Protocol):
    """Dispatch an isolated or remote callback and return its wire response."""

    def invoke(
        self,
        selection_key: str,
        request: CalleeInvocationRequest,
        *,
        call_dir: Path,
        cancel_callback: Callable[[Callable[[], None] | None], None],
    ) -> CallbackResponse: ...


def _definition_identity(definition: Definition) -> DefinitionIdentity:
    kind: Literal["creator", "composite"] = (
        "creator" if issubclass(definition, OperationDefinition) else "composite"
    )
    return DefinitionIdentity(
        kind=kind,
        name=definition.name,
        version=definition.version,
        module=definition.__module__,
        qualname=definition.__qualname__,
    )


def _validate_request_params(
    contract: CalledOperationContract,
    params: Mapping[str, object] | BaseModel | None,
) -> dict[str, Any]:
    values = (
        params.model_dump(mode="json", exclude_unset=True, by_alias=False)
        if isinstance(params, BaseModel)
        else dict(params or {})
    )
    if contract.definition.kind == "composite":
        if values:
            msg = (
                "Composite callbacks are statically compiled and reject "
                "request parameters"
            )
            raise ValueError(msg)
        return {}
    fixed = json.loads(contract.fixed_params_json)
    if values.keys() & fixed.keys():
        msg = "Request parameters cannot override configured fixed settings"
        raise ValueError(msg)
    return values


def _compile_in_process_plan(
    captured: CapturedCalledOperation,
    params: Mapping[str, object] | BaseModel | None,
) -> CompiledPlan:
    if captured.compiled_plan is not None:
        request_parameters(captured, params)
        return captured.compiled_plan
    merged = request_parameters(captured, params)
    plan = compile_definition(captured.definition, params=merged)
    instance = plan.instantiate()
    if not isinstance(instance, OperationDefinition):
        msg = "Creator callback compiled to a non-creator instance"
        raise TypeError(msg)
    if (
        execution_contract(instance) != captured.contract.execution
        or invocation_policy(instance) != captured.contract.policy
        or instance.environment != captured.environment
    ):
        msg = "Request parameters changed the configured execution contract"
        raise ValueError(msg)
    return plan


def _invoke_callback_creator_partition(
    operation: OperationDefinition,
    context: FrozenInputContext,
    *,
    root: Path,
    execute_router: ExecuteRouter,
    batch_size: int,
    materialization_references: Mapping[str, Mapping[str, Artifact]],
    step_number: int | None = None,
    fs: AbstractFileSystem | None = None,
    call_path: tuple[str, ...] = (),
    timings: dict[str, float] | None = None,
) -> ArtifactResult:
    del call_path
    scope = (
        managed_invocation()
        if has_command_scope() or operation.is_command_op()
        else nullcontext()
    )
    partition_timings: dict[str, float] = {}
    with operation_command_scope(operation), scope:
        paths = InvocationPaths.create(root / uuid4().hex, files_enabled=True)
        try:
            return invoke_operation(
                operation,
                context,
                paths=paths,
                execute_router=execute_router,
                batch_size=batch_size,
                materialization_references=materialization_references,
                step_number=step_number,
                fs=fs,
                timings=partition_timings,
            )
        finally:
            if timings is not None:
                for phase, elapsed in partition_timings.items():
                    timings[phase] = timings.get(phase, 0.0) + elapsed


def _relocate_file_outputs(
    result: ArtifactResult,
    *,
    work_root: Path,
    out_dir: Path,
) -> ArtifactResult:
    """Move exported externally-backed files out of work_root before work cleanup."""
    resolved_work = work_root.resolve()
    relocated: dict[int, Artifact] = {}

    def _move(artifact: Artifact, label: str) -> Artifact:
        if id(artifact) in relocated:
            return relocated[id(artifact)]
        if not artifact.EXTERNALLY_BACKED:
            relocated[id(artifact)] = artifact
            return artifact
        location = artifact._managed_location
        if location is None:
            relocated[id(artifact)] = artifact
            return artifact
        src = Path(location).resolve()
        if not src.is_relative_to(resolved_work):
            relocated[id(artifact)] = artifact
            return artifact
        dest_dir = out_dir / label
        dest_dir.mkdir(parents=True, exist_ok=True)
        dest = dest_dir / src.name
        shutil.copy2(src, dest)
        updated = artifact._with_managed_location(str(dest))
        relocated[id(artifact)] = updated
        return updated

    new_artifacts: dict[str, list[Artifact]] = {}
    for role, items in result.artifacts.items():
        new_artifacts[role] = [
            _move(artifact, f"{role}_{idx}") for idx, artifact in enumerate(items)
        ]
    new_support = result.support
    if new_support is not None:
        from artisan.schemas.execution.result_support import ArtifactResultSupport

        new_support_map = {
            address: _move(artifact, f"support_{idx}")
            for idx, (address, artifact) in enumerate(new_support.artifacts.items())
        }
        new_support = ArtifactResultSupport(
            projection=new_support.projection,
            artifacts=new_support_map,
        )
    return ArtifactResult(
        success=result.success,
        error=result.error,
        artifacts=new_artifacts,
        lineage=result.lineage,
        metadata=result.metadata,
        support=new_support,
    )


def _cleanup_work_dir(work_root: Path, *, preserve_working: bool) -> None:
    if not preserve_working and work_root.exists():
        shutil.rmtree(work_root, ignore_errors=True)


@dataclass
class IsolatedLocalCallbackDispatcher:
    """Execute isolated local callees in a supervised child worker subprocess."""

    callees: Mapping[str, IsolatedLocalCalledOperation]
    worker_profile: LocalWorkerProfile
    runtime_env: Mapping[str, str]
    sensitive_values: tuple[str, ...] = ()

    def invoke(
        self,
        selection_key: str,
        request: CalleeInvocationRequest,
        *,
        call_dir: Path,
        cancel_callback: Callable[[Callable[[], None] | None], None],
    ) -> CallbackResponse:
        entry = self.callees.get(selection_key)
        if entry is None:
            msg = f"No isolated local callee bound for key {selection_key!r}"
            raise ValueError(msg)
        isolated_dir = call_dir / "isolated"
        isolated_dir.mkdir(parents=True, exist_ok=True)
        launcher_scratch = isolated_dir / "launcher"
        (isolated_dir / "header.json").write_text(
            entry.callee_payload.header.model_dump_json()
        )
        (isolated_dir / "payload.bin").write_bytes(entry.callee_payload.payload)
        (isolated_dir / "request.json").write_text(request.model_dump_json())

        command_env = self.worker_profile.environment(
            launcher_scratch, self.runtime_env
        )
        observed_config = write_observed_worker_config(
            isolated_dir, self.worker_profile.worker
        )
        raw_argv = [
            "python",
            "-I",
            "-m",
            "artisan.execution._isolated_callback_worker",
            str(isolated_dir),
        ]
        if observed_config is not None:
            raw_argv.extend(["--observed-config", str(observed_config)])
        argv = command_env.wrap_command(raw_argv, str(call_dir))
        env = command_env.prepare_env()
        for key in (*CALLBACK_ENV, PROGRESS_FILE_ENV):
            env.pop(key, None)

        try:
            with command_scope() as scope:
                command = ManagedProcess(
                    argv,
                    env,
                    str(call_dir),
                    merged=False,
                    external=False,
                    scope=scope,
                )
                try:
                    stdout, stderr = command.communicate()
                except BaseException as error:
                    command.interrupt(error)
                    raise
                finally:
                    command.dispose()
            response_path = isolated_dir / "response.json"
            if response_path.is_file():
                reply_data = json.loads(response_path.read_bytes())
                status = reply_data.get("status")
                if status == "ok":
                    return CallbackResponse.model_validate(reply_data)
                if status == "error":
                    error_payload = CallbackError.model_validate(reply_data)
                    if error_payload.error_type == "CommandOwnershipError":
                        mark_active_invocation_uncertain()
                        raise CommandOwnershipError(error_payload.message)
                    from artisan.execution.callback_client import CallbackExecutionError

                    raise CallbackExecutionError(
                        error_type=error_payload.error_type,
                        error_code=error_payload.error_code,
                        message=error_payload.message,
                        remote_traceback=error_payload.traceback,
                    )
            detail = redact_values(
                stderr.strip() or stdout.strip() or "no output",
                self.sensitive_values,
            )
            msg = (
                f"Isolated local callback worker exited with code "
                f"{command.returncode}: {detail}"
            )
            raise RuntimeError(msg)
        finally:
            cancel_callback(None)
            if not request.preserve_working and isolated_dir.exists():
                shutil.rmtree(isolated_dir, ignore_errors=True)


@dataclass
class CallbackRouter:
    """Process-1 router for in-process and isolated/remote configured callbacks."""

    prepared: Mapping[str, PreparedCalledOperation]
    in_process_targets: Mapping[str, CapturedCalledOperation]
    worker_target: PreparedNativeEnvironment | ObservedWorker
    pixi: Path
    system_env: Path
    runtime_env: Mapping[str, str]
    working_root: Path
    public_runtime_env: tuple[str, ...] = ()
    native_gpu: NativeGPUAllocation | None = None
    local_software: LocalSoftware | None = None
    external_files: Mapping[str, PreparedExternalFiles] = field(default_factory=dict)
    sensitive_values: tuple[str, ...] = ()
    step_number: int | None = None
    preserve_working: bool = False
    parent_artifacts: Mapping[str, Artifact] = field(default_factory=dict)
    isolated_dispatcher: IsolatedCallbackDispatcher | None = None
    diagnostics: DeliveryRecorder | None = field(
        default=None, repr=False, compare=False
    )
    _progress_lock: threading.Lock = field(
        default_factory=threading.Lock, init=False, repr=False, compare=False
    )
    _callbacks_completed: int = field(default=0, init=False, repr=False, compare=False)

    @contextmanager
    def _callback_progress_scope(self, selection_key: str) -> Iterator[None]:
        with self._progress_lock:
            completed = self._callbacks_completed
        report_progress(
            f"callback_running:{selection_key}",
            message=f"Running callback {selection_key}",
            current=completed,
            unit="callbacks",
            metrics={
                "callback_key": selection_key,
                "callbacks_completed": completed,
            },
        )
        succeeded = False
        try:
            yield
            succeeded = True
        finally:
            with self._progress_lock:
                if succeeded:
                    self._callbacks_completed += 1
                completed = self._callbacks_completed
            if succeeded:
                report_progress(
                    "callbacks_completed",
                    message=f"Completed callback {selection_key}",
                    current=completed,
                    unit="callbacks",
                    metrics={
                        "callback_key": selection_key,
                        "callbacks_completed": completed,
                    },
                )
            else:
                report_progress(
                    f"callback_failed:{selection_key}",
                    message=f"Callback {selection_key} failed",
                    current=completed,
                    unit="callbacks",
                    metrics={
                        "callback_key": selection_key,
                        "callbacks_completed": completed,
                    },
                )

    @contextmanager
    def _record_in_process_callback(
        self,
        call_id: str,
        selection_key: str,
        entry: PreparedCalledOperation,
    ) -> Iterator[dict[str, float]]:
        timings: dict[str, float] = {}
        started = time.perf_counter()
        failure: BaseException | None = None
        try:
            yield timings
        except BaseException as error:
            failure = error
            raise
        finally:
            if self.diagnostics is not None:
                self.diagnostics.record_callback(
                    call_id=call_id,
                    selection_key=selection_key,
                    operation_name=entry.contract.definition.name,
                    operation_version=entry.contract.definition.version,
                    duration_seconds=time.perf_counter() - started,
                    timings=timings,
                    failure=failure,
                )

    def _lookup_entry(
        self,
        selection_key: str,
        expected_identity: DefinitionIdentity | None = None,
    ) -> PreparedCalledOperation:
        if is_inside_callback():
            msg = "Nested callbacks are not allowed inside a called operation"
            raise ValueError(msg)
        entry = self.prepared.get(selection_key)
        if entry is None:
            msg = f"Unknown configured operation key {selection_key!r}"
            raise ValueError(msg)
        if (
            expected_identity is not None
            and expected_identity != entry.contract.definition
        ):
            msg = (
                f"Callback definition {expected_identity.name!r} does not match "
                f"configured operation {entry.contract.definition.name!r} "
                f"for key {selection_key!r}"
            )
            raise ValueError(msg)
        return entry

    def _in_process_adapter_factory(self) -> Callable[[], ExecuteAdapter]:
        def _build() -> ExecuteAdapter:
            router: PreparedExecuteRouter = native_router(
                self.worker_target,
                pixi=self.pixi,
                system_env=self.system_env,
                runtime_env=self.runtime_env,
                public_runtime_env=self.public_runtime_env,
                sensitive_values=self.sensitive_values,
                gpu=self.native_gpu,
                local_software=self.local_software,
                callback_router=None,
            )
            return lambda _operation, _path: router

        return _build

    def _execute_in_process(
        self,
        selection_key: str,
        *,
        params: Mapping[str, object] | BaseModel | None,
        inputs: Mapping[str, Sequence[Artifact]],
        associations: Mapping[tuple[str, int, str], Sequence[Artifact]],
        config_references: Mapping[tuple[str, int], Mapping[str, Artifact]],
        external_files: Mapping[str, PreparedExternalFiles] | None,
        work_root: Path,
        timings: dict[str, float] | None = None,
    ) -> ArtifactResult:
        from artisan.execution.local_execution import execute_local_call, local_inputs

        captured = self.in_process_targets.get(selection_key)
        if captured is None:
            msg = f"In-process callback target missing for key {selection_key!r}"
            raise ValueError(msg)
        plan = _compile_in_process_plan(captured, params)
        merged_external = freeze_external_files(
            {**self.external_files, **(external_files or {})}
        )
        identity = uuid4().hex
        selected = local_inputs(plan, inputs)
        context = FrozenInputContext(
            identity,
            selected,
            associations,
            config_references,
        )
        frozen_context, captured_ctx = capture_local_context(plan, context)
        work_root.mkdir(parents=True, exist_ok=True)
        with inside_callback_scope():
            return execute_local_call(
                plan,
                context.artifacts,
                partial(
                    _invoke_callback_creator_partition,
                    root=work_root,
                    timings=timings,
                ),
                work_root,
                identity=identity,
                context=frozen_context,
                captured=captured_ctx,
                external_files=merged_external,
                adapter_factory=self._in_process_adapter_factory(),
                step_number=self.step_number,
                isolate_inputs=True,
            )

    def invoke_live(
        self,
        selection_key: str,
        *,
        definition: Definition | None = None,
        inputs: Mapping[str, Sequence[Artifact]] | None = None,
        params: Mapping[str, object] | BaseModel | None = None,
        associations: Mapping[tuple[str, int, str], Sequence[Artifact]] | None = None,
        config_references: Mapping[tuple[str, int], Mapping[str, Artifact]]
        | None = None,
        external_files: Mapping[str, PreparedExternalFiles] | None = None,
    ) -> ArtifactResult:
        """Invoke a configured callback directly from Process 1 (native phases)."""
        expected_identity = (
            _definition_identity(definition) if definition is not None else None
        )
        entry = self._lookup_entry(selection_key, expected_identity)
        call_id = uuid4().hex
        call_dir = self.working_root / "callbacks" / call_id
        call_dir.mkdir(parents=True, exist_ok=True)
        if entry.route == "in_process":
            work_root = call_dir / "work"
            uncertain = False
            with (
                self._callback_progress_scope(selection_key),
                self._record_in_process_callback(
                    call_id, selection_key, entry
                ) as cb_timings,
            ):
                try:
                    result = self._execute_in_process(
                        selection_key,
                        params=params,
                        inputs=inputs or {},
                        associations=associations or {},
                        config_references=config_references or {},
                        external_files=external_files,
                        work_root=work_root,
                        timings=cb_timings,
                    )
                    return _relocate_file_outputs(
                        result, work_root=work_root, out_dir=call_dir / "out"
                    )
                except CommandOwnershipError:
                    uncertain = True
                    raise
                finally:
                    if not uncertain:
                        _cleanup_work_dir(
                            work_root, preserve_working=self.preserve_working
                        )
        if self.isolated_dispatcher is None:
            msg = (
                f"Isolated callback {selection_key!r} requires a configured "
                "isolated callback dispatcher"
            )
            raise RuntimeError(msg)
        validated_params = _validate_request_params(entry.contract, params)
        wire_inputs, wire_assocs, wire_refs = serialize_inputs_to_wire(
            inputs or {},
            call_dir=call_dir,
            associations=associations,
            config_references=config_references,
        )
        invocation_request = CalleeInvocationRequest(
            call_id=call_id,
            selection_key=selection_key,
            params=validated_params,
            inputs=wire_inputs,
            associations=wire_assocs,
            config_references=wire_refs,
            step_number=self.step_number,
            runtime_env=dict(self.runtime_env),
            public_runtime_env=self.public_runtime_env,
            preserve_working=self.preserve_working,
        )
        with self._callback_progress_scope(selection_key):
            response = self.isolated_dispatcher.invoke(
                selection_key,
                invocation_request,
                call_dir=call_dir,
                cancel_callback=lambda _hook: None,
            )
        return hydrate_response_to_result(response, call_dir=call_dir)

    def handle_wire_request(
        self,
        request: CallbackRequest,
        *,
        call_dir: Path,
        register_cancel: Callable[[Callable[[], None] | None], None],
    ) -> CallbackResponse:
        """Handle one authenticated request received by CallbackServer from Process 2."""
        entry = self._lookup_entry(request.selection_key, request.definition_identity)
        call_dir.mkdir(parents=True, exist_ok=True)
        if entry.route == "in_process":
            live_inputs, live_assocs, live_refs = hydrate_request_inputs(
                request.inputs,
                call_dir=call_dir,
                parent_artifacts=self.parent_artifacts,
                associations=request.associations,
                config_references=request.config_references,
                default_step_number=self.step_number,
            )
            work_root = call_dir / "work"
            uncertain = False
            with (
                self._callback_progress_scope(request.selection_key),
                self._record_in_process_callback(
                    request.call_id, request.selection_key, entry
                ) as cb_timings,
            ):
                try:
                    result = self._execute_in_process(
                        request.selection_key,
                        params=request.params,
                        inputs=live_inputs,
                        associations=live_assocs,
                        config_references=live_refs,
                        external_files=None,
                        work_root=work_root,
                        timings=cb_timings,
                    )
                    return serialize_result_to_response(
                        request.call_id, result, call_dir=call_dir
                    )
                except CommandOwnershipError:
                    uncertain = True
                    raise
                finally:
                    if not uncertain:
                        _cleanup_work_dir(
                            work_root, preserve_working=self.preserve_working
                        )
        if self.isolated_dispatcher is None:
            msg = (
                f"Isolated callback {request.selection_key!r} requires a configured "
                "isolated callback dispatcher"
            )
            raise RuntimeError(msg)
        validated_params = _validate_request_params(entry.contract, request.params)
        resolved_inputs, resolved_assocs, resolved_refs = (
            self._resolve_parent_refs_for_wire(request, call_dir=call_dir)
        )
        invocation_request = CalleeInvocationRequest(
            call_id=request.call_id,
            selection_key=request.selection_key,
            params=validated_params,
            inputs=resolved_inputs,
            associations=resolved_assocs,
            config_references=resolved_refs,
            step_number=self.step_number,
            runtime_env=dict(self.runtime_env),
            public_runtime_env=self.public_runtime_env,
            preserve_working=self.preserve_working,
        )
        with self._callback_progress_scope(request.selection_key):
            return self.isolated_dispatcher.invoke(
                request.selection_key,
                invocation_request,
                call_dir=call_dir,
                cancel_callback=register_cancel,
            )

    def _resolve_parent_refs_for_wire(
        self,
        request: CallbackRequest,
        *,
        call_dir: Path,
    ) -> tuple[
        dict[str, tuple[TypedArtifactItem | FileItem, ...]],
        tuple[Any, ...],
        tuple[Any, ...],
    ]:
        from artisan.execution.callback_wire import (
            confine_relative_path,
            serialize_artifact_to_wire,
        )
        from artisan.schemas.execution.callback_wire import (
            ArtifactWireItem,
            AssociationWireItem,
            ConfigReferenceWireItem,
            ParentRefItem,
        )

        counter = 0

        def _convert(item: ArtifactWireItem) -> TypedArtifactItem | FileItem:
            nonlocal counter
            if isinstance(item, ParentRefItem):
                artifact = self.parent_artifacts.get(item.artifact_id)
                if artifact is None:
                    msg = f"Unknown parent_ref artifact_id {item.artifact_id!r}"
                    raise ValueError(msg)
                counter += 1
                return serialize_artifact_to_wire(
                    artifact,
                    call_dir=call_dir,
                    subdir="in",
                    prefix=f"parent_ref_{counter}",
                )
            if isinstance(item, FileItem):
                confine_relative_path(call_dir, item.path, required_prefix="in")
                return item
            for rel_path in item.blobs.values():
                confine_relative_path(call_dir, rel_path, required_prefix="in")
            return item

        resolved_inputs: dict[str, tuple[TypedArtifactItem | FileItem, ...]] = {
            role: tuple(_convert(item) for item in items)
            for role, items in request.inputs.items()
        }
        resolved_assocs = tuple(
            AssociationWireItem(
                role=entry.role,
                index=entry.index,
                artifact_type=entry.artifact_type,
                items=tuple(_convert(item) for item in entry.items),
            )
            for entry in request.associations
        )
        resolved_refs = tuple(
            ConfigReferenceWireItem(
                role=entry.role,
                index=entry.index,
                items={ref_id: _convert(item) for ref_id, item in entry.items.items()},
            )
            for entry in request.config_references
        )
        return resolved_inputs, resolved_assocs, resolved_refs


class CallbackServer:
    """Sequential AF_UNIX IPC server hosted by Process 1 for one Process-2 launch."""

    def __init__(self, router: CallbackRouter, *, callback_dir: Path) -> None:
        self.router = router
        self.callback_dir = callback_dir
        self.token = secrets.token_hex(32)
        self._socket_dir: Path | None = None
        self.socket_path: Path | None = None
        self._listener: socket.socket | None = None
        self._thread: threading.Thread | None = None
        self._stop_event = threading.Event()
        self._state_lock = threading.Lock()
        self._active_child: CommandScope | None = None
        self._cancel_hook: Callable[[], None] | None = None
        self._uncertain = False

    def env_vars(self) -> dict[str, str]:
        """Return the ARTISAN_CALLBACK_* variables to inject into Process 2."""
        if self.socket_path is None:
            msg = "CallbackServer must be started before reading environment variables"
            raise RuntimeError(msg)
        return {
            CALLBACK_SOCKET_ENV: str(self.socket_path),
            CALLBACK_TOKEN_ENV: self.token,
            CALLBACK_DIR_ENV: str(self.callback_dir),
        }

    def start(self) -> CallbackServer:
        """Bind a short /tmp AF_UNIX socket and start the sequential server thread."""
        self.callback_dir.mkdir(parents=True, exist_ok=True)
        socket_dir = Path(
            tempfile.mkdtemp(prefix=f"artisan-cb-{secrets.token_hex(6)}-", dir="/tmp")
        )
        os.chmod(socket_dir, 0o700)
        socket_path = socket_dir / "cb.sock"
        listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            listener.bind(str(socket_path))
            os.chmod(socket_path, 0o600)
            listener.listen(8)
            listener.settimeout(0.2)
        except BaseException:
            listener.close()
            shutil.rmtree(socket_dir, ignore_errors=True)
            raise
        self._socket_dir = socket_dir
        self.socket_path = socket_path
        self._listener = listener
        ctx = copy_context()
        self._thread = threading.Thread(
            target=ctx.run,
            args=(self._serve,),
            name="artisan-callback-server",
            daemon=True,
        )
        self._thread.start()
        return self

    def _set_cancel_hook(self, hook: Callable[[], None] | None) -> None:
        with self._state_lock:
            self._cancel_hook = hook

    def _serve(self) -> None:
        assert self._listener is not None
        while not self._stop_event.is_set():
            try:
                connection, _ = self._listener.accept()
            except TimeoutError:
                continue
            except OSError:
                break
            with connection:
                self._handle_connection(connection)

    def _handle_connection(self, connection: socket.socket) -> None:
        call_id = "unknown"
        try:
            raw = receive_frame(connection)
            if isinstance(raw.get("call_id"), str) and raw["call_id"]:
                call_id = raw["call_id"]
            request = CallbackRequest.model_validate(raw)
            call_id = request.call_id
            if not hmac.compare_digest(request.token, self.token):
                msg = "Invalid callback authentication token"
                raise PermissionError(msg)
            check_command_scope()
            call_dir = self.callback_dir / request.call_id
            with scoped_child_invocation() as child_inv:
                with self._state_lock:
                    self._active_child = child_inv
                try:
                    response = self.router.handle_wire_request(
                        request,
                        call_dir=call_dir,
                        register_cancel=self._set_cancel_hook,
                    )
                finally:
                    with self._state_lock:
                        self._active_child = None
                        self._cancel_hook = None
            send_frame(connection, response.model_dump(mode="json"))
        except BaseException as error:
            if isinstance(error, CommandOwnershipError):
                with self._state_lock:
                    self._uncertain = True
                mark_active_invocation_uncertain()
            if not isinstance(error, Exception):
                raise
            reply = self._build_error_reply(call_id, error)
            with suppress(OSError):
                send_frame(connection, reply.model_dump(mode="json"))

    def _build_error_reply(self, call_id: str, error: Exception) -> CallbackError:
        from artisan.execution.callback_client import CallbackExecutionError

        sensitive = (
            *self.router.sensitive_values,
            self.token,
        )
        if isinstance(error, CallbackExecutionError):
            return CallbackError(
                call_id=call_id,
                error_type=error.error_type,
                error_code=error.error_code,
                message=redact_values(error.message, sensitive),
                traceback=redact_values(error.remote_traceback, sensitive),
            )
        error_code = error.code if isinstance(error, ArtisanError) else None
        raw_message = str(error) or type(error).__name__
        raw_tb = "".join(
            traceback.format_exception(type(error), error, error.__traceback__)
        )
        return CallbackError(
            call_id=call_id,
            error_type=type(error).__name__,
            error_code=error_code,
            message=redact_values(raw_message, sensitive),
            traceback=redact_values(raw_tb, sensitive),
        )

    def close(self) -> None:
        """Stop accepting requests, cancel any in-flight callback, and remove socket."""
        self._stop_event.set()
        if self._listener is not None:
            with suppress(OSError):
                self._listener.close()
            self._listener = None
        with self._state_lock:
            active_child = self._active_child
            cancel_hook = self._cancel_hook
        if cancel_hook is not None:
            try:
                cancel_hook()
            except BaseException:
                with self._state_lock:
                    self._uncertain = True
        if active_child is not None:
            active_child.request_close(time.monotonic() + CLEANUP_SECONDS)
        if self._thread is not None:
            self._thread.join(timeout=CLEANUP_SECONDS)
            if self._thread.is_alive():
                with self._state_lock:
                    self._uncertain = True
            self._thread = None
        if self._socket_dir is not None:
            shutil.rmtree(self._socket_dir, ignore_errors=True)
            self._socket_dir = None
            self.socket_path = None
        if self._uncertain:
            mark_active_invocation_uncertain()
            msg = "Callback server cleanup could not be confirmed; workspace retained"
            raise CommandOwnershipError(msg)

    def __enter__(self) -> CallbackServer:
        return self.start()

    def __exit__(self, *_exc: object) -> None:
        self.close()


def _callback_protocol_version() -> int:
    return CALLBACK_PROTOCOL_VERSION
