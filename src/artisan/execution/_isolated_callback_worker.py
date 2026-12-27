"""Child worker entrypoint for LocalRunner isolated foreign-env callbacks."""

from __future__ import annotations

import shutil
import sys
import tempfile
import traceback
from functools import partial
from pathlib import Path
from uuid import uuid4

from artisan.composites.base.called_operations import CapturedCalledOperation
from artisan.errors import ArtisanError
from artisan.execution.callback_router import (
    _compile_in_process_plan,
    _invoke_callback_creator_partition,
    inside_callback_scope,
)
from artisan.execution.callback_wire import (
    hydrate_request_inputs,
    serialize_result_to_response,
)
from artisan.execution.composition import ExecuteAdapter
from artisan.execution.environments.container_launch import validate_container_bind_path
from artisan.execution.environments.container_runtime import DockerRuntime
from artisan.execution.inputs.local_context import capture_local_context
from artisan.execution.local_assignment import (
    PreparedLocalBindings,
    container_external_files,
    container_input_files,
)
from artisan.execution.local_execution import execute_local_call, local_inputs
from artisan.execution.worker_bootstrap import PreparedProcessCall, execute_worker_call
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.external_descriptor import PreparedExternalFiles
from artisan.schemas.execution.callback_wire import (
    CallbackError,
    CalleeInvocationRequest,
)
from artisan.schemas.execution.worker_transport import WorkerTransportHeader
from artisan.schemas.specs.input_models import FrozenInputContext
from artisan.utils.command_supervisor import (
    CommandOwnershipError,
    attachment_sensitive_values,
    close_command_scope,
    managed_invocation,
)
from artisan.utils.configuration_secrets import sensitive_environment
from artisan.utils.external_tools import redact_values


def _write_atomic(path: Path, data: bytes) -> None:
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as handle:
        temp_path = Path(handle.name)
        handle.write(data)
    try:
        temp_path.replace(path)
    finally:
        temp_path.unlink(missing_ok=True)


def _callee_adapter_factory(
    bindings: PreparedLocalBindings,
    *,
    runtime_env: dict[str, str],
    public_runtime_env: tuple[str, ...],
    inventory: tuple[Artifact, ...],
    work_root: Path,
    step_number: int | None,
) -> ExecuteAdapter:
    input_files: tuple[Path, ...] = ()
    external_files: tuple[PreparedExternalFiles, ...] = ()
    if bindings.container_runtime is not None:
        input_files = container_input_files(inventory)
        external_files = container_external_files(inventory, bindings.external_files)
        if external_files and not isinstance(bindings.container_runtime, DockerRuntime):
            msg = "External artifact mounts are supported only by the Docker backend"
            raise ValueError(msg)
        for path in (
            work_root,
            *input_files,
            *(item.root for item in external_files),
        ):
            validate_container_bind_path(path, bindings.container_runtime)
    return lambda operation, path: bindings.adapter(
        operation,
        path,
        runtime_env=runtime_env,
        public_runtime_env=public_runtime_env,
        input_files=input_files,
        external_files=external_files,
        step_number=step_number,
    )


def execute_isolated_directory(isolated_dir: Path) -> None:
    """Execute one controller-sealed isolated callback and write response.json."""
    call_dir = isolated_dir.parent
    header = WorkerTransportHeader.model_validate_json(
        (isolated_dir / "header.json").read_bytes()
    )
    payload = (isolated_dir / "payload.bin").read_bytes()
    request = CalleeInvocationRequest.model_validate_json(
        (isolated_dir / "request.json").read_bytes()
    )
    response_path = isolated_dir / "response.json"
    work_root = call_dir / "work"
    uncertain = False
    try:
        with managed_invocation():
            captured, callee_bindings = execute_worker_call(
                PreparedProcessCall[
                    tuple[CapturedCalledOperation, PreparedLocalBindings]
                ](header, payload)
            )
            plan = _compile_in_process_plan(captured, request.params)
            callee_bindings.verify(plan)
            live_inputs, live_assocs, live_refs = hydrate_request_inputs(
                request.inputs,
                call_dir=call_dir,
                associations=request.associations,
                config_references=request.config_references,
                default_step_number=request.step_number,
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
            inventory = (
                *(
                    artifact
                    for values in context.artifacts.values()
                    for artifact in values
                ),
                *captured_ctx.values(),
            )
            work_root.mkdir(parents=True, exist_ok=True)
            adapter = _callee_adapter_factory(
                callee_bindings,
                runtime_env=request.runtime_env,
                public_runtime_env=request.public_runtime_env,
                inventory=inventory,
                work_root=work_root,
                step_number=request.step_number,
            )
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
                    adapter_factory=lambda: adapter,
                    step_number=request.step_number,
                    isolate_inputs=True,
                )
            if not close_command_scope():
                raise CommandOwnershipError()
            response = serialize_result_to_response(
                request.call_id, result, call_dir=call_dir
            )
            _write_atomic(response_path, response.model_dump_json().encode())
    except BaseException as error:
        if isinstance(error, CommandOwnershipError):
            uncertain = True
        try:
            if not close_command_scope(error):
                uncertain = True
        except CommandOwnershipError:
            uncertain = True
        if not isinstance(error, Exception):
            raise
        sensitive = (
            *sensitive_environment(
                request.runtime_env, request.public_runtime_env
            ).values(),
            *attachment_sensitive_values(),
        )
        error_type = "CommandOwnershipError" if uncertain else type(error).__name__
        error_code = error.code if isinstance(error, ArtisanError) else None
        message = redact_values(str(error) or error_type, sensitive)
        tb = redact_values(
            "".join(
                traceback.format_exception(type(error), error, error.__traceback__)
            ),
            sensitive,
        )
        reply = CallbackError(
            call_id=request.call_id,
            error_type=error_type,
            error_code=error_code,
            message=message,
            traceback=tb,
        )
        _write_atomic(response_path, reply.model_dump_json().encode())
    finally:
        if not uncertain and not request.preserve_working and work_root.exists():
            shutil.rmtree(work_root, ignore_errors=True)


def main(argv: list[str] | None = None) -> None:
    """Run one isolated local callback invocation from the command line."""
    args = sys.argv[1:] if argv is None else argv
    if len(args) != 1:
        msg = "Isolated callback worker requires exactly one invocation directory"
        raise ValueError(msg)
    execute_isolated_directory(Path(args[0]))


if __name__ == "__main__":
    main()
