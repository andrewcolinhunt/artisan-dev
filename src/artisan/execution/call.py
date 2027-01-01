"""Call definitions directly without an executor or durable lifecycle."""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager, nullcontext
from functools import partial
from pathlib import Path
from threading import RLock
from typing import Literal
from uuid import uuid4

from fsspec import AbstractFileSystem
from pydantic import BaseModel

from artisan.composites.base.compiler import Definition, Parameters, compile_definition
from artisan.execution.callback_client import CallbackClient
from artisan.execution.callback_router import (
    active_callback_router,
    is_inside_callback,
)
from artisan.execution.callback_wire import (
    hydrate_response_to_result,
    serialize_inputs_to_wire,
)
from artisan.execution.compute.base import ExecuteRouter
from artisan.execution.external_access import freeze_external_files
from artisan.execution.inputs.local_context import capture_local_context
from artisan.execution.invocation import InvocationPaths, invoke_operation
from artisan.execution.local_execution import execute_local_call, local_inputs
from artisan.execution.recording.commands import operation_command_scope
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.external_descriptor import PreparedExternalFiles
from artisan.schemas.composites.plan import DefinitionIdentity
from artisan.schemas.execution.artifact_result import ArtifactResult
from artisan.schemas.execution.callback_wire import CallbackResponse
from artisan.schemas.specs.input_models import FrozenInputContext
from artisan.utils.command_supervisor import (
    check_command_scope,
    has_command_scope,
    managed_invocation,
    observe_command_cleanup,
)

_call_lock = RLock()


def _definition_identity_dict(definition: Definition) -> dict[str, str]:
    kind: Literal["creator", "composite"] = (
        "creator" if issubclass(definition, OperationDefinition) else "composite"
    )
    return DefinitionIdentity(
        kind=kind,
        name=definition.name,
        version=definition.version,
        module=definition.__module__,
        qualname=definition.__qualname__,
    ).model_dump(mode="json")


def _params_to_json_dict(params: Parameters) -> dict[str, object]:
    if params is None:
        return {}
    if isinstance(params, BaseModel):
        return params.model_dump(mode="json", exclude_unset=True, by_alias=False)
    return dict(params)


def _invoke_via_ipc_client(
    selection_key: str,
    *,
    definition: Definition | None,
    inputs: Mapping[str, Sequence[Artifact]] | None,
    params: Parameters,
    associations: Mapping[tuple[str, int, str], Sequence[Artifact]] | None,
    config_references: Mapping[tuple[str, int], Mapping[str, Artifact]] | None,
    external_files: Mapping[str, PreparedExternalFiles] | None,
) -> ArtifactResult:
    if external_files:
        msg = "Process-2 IPC callbacks inherit external files from the parent worker"
        raise ValueError(msg)
    client = CallbackClient.from_env()
    call_id, call_dir, _in_dir = client.prepare_call_dir()
    wire_inputs, wire_assocs, wire_refs = serialize_inputs_to_wire(
        inputs or {},
        call_dir=call_dir,
        associations=associations,
        config_references=config_references,
    )
    raw_reply = client.call_operation(
        selection_key,
        inputs={
            role: [item.model_dump(mode="json") for item in items]
            for role, items in wire_inputs.items()
        },
        params=_params_to_json_dict(params),
        associations=[item.model_dump(mode="json") for item in wire_assocs],
        config_references=[item.model_dump(mode="json") for item in wire_refs],
        definition_identity=(
            _definition_identity_dict(definition) if definition is not None else None
        ),
        call_id=call_id,
    )
    response = CallbackResponse.model_validate(raw_reply)
    return hydrate_response_to_result(response, call_dir=call_dir)


def run_operation(
    definition: Definition | None = None,
    *,
    inputs: Mapping[str, Sequence[Artifact]] | None = None,
    params: Parameters = None,
    selection_key: str | None = None,
    work_dir: Path | None = None,
    associations: Mapping[tuple[str, int, str], Sequence[Artifact]] | None = None,
    config_references: Mapping[tuple[str, int], Mapping[str, Artifact]] | None = None,
    external_files: Mapping[str, PreparedExternalFiles] | None = None,
) -> ArtifactResult:
    """Run an operation or static composite directly or through callback routing.

    Inside a Process-1 callback caller, routes directly through the bound
    ``CallbackRouter`` (in-process or isolated/remote). Inside a Process-2 tool
    subprocess with ``ARTISAN_CALLBACK_*`` configured, invokes the parent worker
    over the local Unix domain socket. Outside any callback context, executes
    the supplied definition locally in the calling process.

    Args:
        definition: Creator operation or static composite class. Optional when
            ``selection_key`` is supplied inside a callback context.
        inputs: Finalized artifacts in ordered role streams. Omitted roles use
            their declared fixed artifact defaults.
        params: Definition parameters, validated against its Params model.
        selection_key: Configuration entry selected inside a managed callback.
        work_dir: Parent directory for files. Required by standalone
            materialization and command adapters.
        associations: Explicit association membership keyed by
            ``(role, index, artifact_type)`` mapping to a sequence of associated
            artifacts. Omitted membership differs from an empty sequence.
        config_references: Exact configuration referents by original input position.
        external_files: Explicit prepared installations keyed by artifact ID.
            External payloads remain in place and are never materialized.

    Returns:
        An ``ArtifactResult`` with finalized outputs in
        ``ArtifactResult.artifacts`` (keyed by output role), explicit lineage in
        ``ArtifactResult.lineage``, and retained reference support.

    Raises:
        RuntimeError: If a call on another thread is active in the process.
        ValueError: If required inputs, context, paths, or software are unavailable.
        CommandOwnershipError: If managed command cleanup cannot be confirmed.
    """
    if is_inside_callback():
        msg = "Nested callbacks are not allowed inside a called operation"
        raise ValueError(msg)

    router = active_callback_router()
    if router is not None:
        if selection_key is None:
            msg = "A configured callback requires its selection_key"
            raise ValueError(msg)
        with _operation_call():
            return router.invoke_live(
                selection_key,
                definition=definition,
                inputs=inputs,
                params=params,
                associations=associations,
                config_references=config_references,
                external_files=external_files,
            )

    if CallbackClient.is_configured():
        if selection_key is None:
            msg = "A configured callback requires its selection_key"
            raise ValueError(msg)
        return _invoke_via_ipc_client(
            selection_key,
            definition=definition,
            inputs=inputs,
            params=params,
            associations=associations,
            config_references=config_references,
            external_files=external_files,
        )

    if selection_key is not None:
        msg = "selection_key requires a configured callback context"
        raise ValueError(msg)
    if definition is None:
        msg = "Standalone run_operation() requires a definition class"
        raise ValueError(msg)

    with _operation_call():
        frozen_external = freeze_external_files(external_files)
        identity = uuid4().hex
        plan = compile_definition(definition, params=params)
        selected = local_inputs(plan, inputs or {})
        context = FrozenInputContext(
            identity,
            selected,
            associations or {},
            config_references or {},
        )
        root = (
            Path(work_dir).expanduser().absolute() / f"artisan-call-{identity}"
            if work_dir is not None
            else None
        )
        frozen_context, captured = capture_local_context(plan, context)
        return execute_local_call(
            plan,
            context.artifacts,
            partial(_invoke_creator_partition, root=root),
            root,
            identity=identity,
            context=frozen_context,
            captured=captured,
            external_files=frozen_external,
            adapter_factory=None,
            step_number=None,
            isolate_inputs=True,
        )


@contextmanager
def _operation_call() -> Iterator[None]:
    if not _call_lock.acquire(blocking=False):
        msg = "Operation calls cannot overlap across threads"
        raise RuntimeError(msg)
    try:
        with observe_command_cleanup():
            check_command_scope()
            yield
            check_command_scope()
    finally:
        _call_lock.release()


def _invoke_creator_partition(
    operation: OperationDefinition,
    context: FrozenInputContext,
    *,
    root: Path | None,
    execute_router: ExecuteRouter,
    batch_size: int,
    materialization_references: Mapping[str, Mapping[str, Artifact]],
    step_number: int | None = None,
    fs: AbstractFileSystem | None = None,
    call_path: tuple[str, ...] = (),
) -> ArtifactResult:
    del call_path
    scope = (
        managed_invocation()
        if has_command_scope() or operation.is_command_op()
        else nullcontext()
    )
    with operation_command_scope(operation), scope:
        paths = (
            InvocationPaths.create(root / uuid4().hex)
            if root is not None
            else InvocationPaths()
        )
        return invoke_operation(
            operation,
            context,
            paths=paths,
            execute_router=execute_router,
            batch_size=batch_size,
            materialization_references=materialization_references,
            step_number=step_number,
            fs=fs,
        )
