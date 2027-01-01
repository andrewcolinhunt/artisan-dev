"""Replay a recorded outer boundary through the ordinary pipeline controller."""

from __future__ import annotations

import json
import posixpath
from collections.abc import Mapping, Sequence
from dataclasses import replace
from pathlib import Path
from tempfile import gettempdir
from typing import Literal
from uuid import uuid4

from fsspec.utils import get_protocol

from artisan.composites.base.composite_definition import CompositeDefinition
from artisan.errors import ArtisanError, ErrorCode, StoreIntegrityError
from artisan.execution.assignment_transport import PipelineDispatch
from artisan.execution.recording.retained_replay import read_replay_diagnostic
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.orchestration._unit_step import UnitStep
from artisan.orchestration.engine.retained_execution_query import (
    read_retained_execution_membership,
)
from artisan.orchestration.pipeline_manager import PipelineManager
from artisan.orchestration.retained_replay import Definition, prepare_retained_replay
from artisan.orchestration.runners.assignment import AssignmentRunner
from artisan.orchestration.runners.curator import CuratorRunner
from artisan.orchestration.runners.local import LocalRunner
from artisan.schemas.artifact.external import validate_persistable_uri
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.execution.worker_ownership import OwnershipState
from artisan.schemas.operation_config.runner_resources import RunnerResources
from artisan.schemas.orchestration.pipeline_config import PipelineConfig
from artisan.schemas.orchestration.replay_result import ReplayResult
from artisan.storage.core.execution_source import (
    UnitExecutionSource,
    read_execution_source,
)
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_store import open_configured_store
from artisan.utils.path import uri_join, uri_parent

_unresolved_replays: list[PipelineManager] = []


def replay_execution(
    execution_run_id: str,
    *,
    delta_root: str,
    operation: Definition | None = None,
    definitions: Sequence[Definition] = (),
    application_modules: Sequence[str] = (),
    files_root: str | None = None,
    storage: StorageConfig | None = None,
    step_runner: AssignmentRunner | None = None,
    runtime_replacements: Mapping[str, str] | None = None,
    allow_code_change: bool = False,
    working_root: Path | None = None,
    staging_root: str | None = None,
    runner_resources: RunnerResources | None = None,
) -> ReplayResult:
    """Rerun one captured operation or composite with fresh diagnostic ownership.

    Explicit inputs and their associations are frozen. Authored reads of stores,
    files, environment and network observe their current state. Replay bypasses
    ordinary caches and its outputs never become ordinary cache sources.

    Args:
        execution_run_id: Original successful or closed failed execution ID.
        delta_root: Existing supported store, opened without recovery.
        operation: Optional root operation or composite class override. When
            omitted, resolves from active registries or imports the recorded
            ``module:qualname``.
        definitions: Optional nested operation or composite class overrides.
            Omitted definitions resolve from active registries or recorded
            ``module:qualname``.
        application_modules: Explicit trusted modules that register application
            artifact types on the controller and workers.
        files_root: Managed carrier root; required for nonlocal or custom layouts.
        storage: Storage configuration; defaults to local files.
        step_runner: Configured provider. Omission selects local only for a source
            whose recorded lifecycle provider was local.
        runtime_replacements: Values for exactly the captured runtime keys.
        allow_code_change: Explicitly allow different code or resolved software.
        working_root: Absolute parent for fresh, preserved worker diagnostics.
        staging_root: Parent for fresh, preserved staging on the store backend.
        runner_resources: Resources for this diagnostic execution.

    Returns:
        The actual terminal result and persisted diagnostic coverage. An execution
        ID remains available when optional diagnostic evidence is missing.

    Raises:
        ArtisanError: Source, trusted definitions or replacements fail preflight.
        StoreInUseError: Another process is writing to the store.
        StoreIntegrityError: Required store evidence is inconsistent.
        ValueError: Root configuration or definition selection is invalid.
    """
    from artisan.registry.discovery import bootstrap_applications
    from artisan.utils.application_modules import validate_application_modules

    registered = _registered_definitions(operation, definitions)
    modules = validate_application_modules(application_modules)
    bootstrap_applications(modules, purpose="replay")
    storage = StorageConfig() if storage is None else storage
    committer = open_configured_store(
        delta_root,
        files_root=files_root,
        storage=storage,
        writer=f"a replay of execution {execution_run_id!r}",
    )
    with committer.close_on_failure():
        source = read_execution_source(committer, execution_run_id)
        if source is None:
            raise _error(
                ErrorCode.REPLAY_EXECUTION_NOT_FOUND, "Unknown completed execution ID"
            )
        runner = _select_runner(committer, source, step_runner)
        dispatch = _diagnostic_dispatch(
            committer,
            storage,
            runtime_replacements or {},
            working_root,
            staging_root,
            modules,
        )
        resources = runner_resources or RunnerResources.model_validate({})
        captured = prepare_retained_replay(
            committer,
            execution_run_id,
            registered_definitions=registered,
            runtime_replacements=dispatch.runtime_env,
            allow_code_change=allow_code_change,
        )
        if captured.plan.recipe.definition.kind == "curator" and not isinstance(
            runner, CuratorRunner
        ):
            msg = (
                f"Curator replay requires a CuratorRunner; got {type(runner).__name__}"
            )
            raise TypeError(msg)
        if operation is not None and captured.plan.definition is not operation:
            raise _error(
                ErrorCode.REPLAY_DEPENDENCY_UNAVAILABLE,
                "Supplied root operation differs from the captured root",
            )
        execution = UnitStep.from_replay(
            captured,
            committer=committer,
            runner=runner,
            dispatch=dispatch.for_assignments(),
            storage=storage,
            runner_resources=resources,
        )
        manager = _open_manager(
            committer,
            execution,
            replace(dispatch, runtime_env=captured.runtime_env),
            runner,
        )
    try:
        with manager:
            result = manager._queue_step(execution).result()
    finally:
        if manager.ownership_state() != OwnershipState.CLOSED:
            _unresolved_replays.append(manager)
    members = read_retained_execution_membership(
        committer, pipeline_run_id=manager.config.pipeline_run_id
    )
    if len(members) > 1:
        msg = "Single-boundary replay selected multiple executions"
        raise StoreIntegrityError(msg)
    selected = members[0].source if members else None
    status, errors = _diagnostic_coverage(committer, selected)
    return ReplayResult(
        source_execution_run_id=execution_run_id,
        pipeline_run_id=manager.config.pipeline_run_id,
        step_run_id=execution.record.step_run_id,
        execution_run_id=_execution_id(selected),
        step_result=result,
        diagnostic_roots={
            "delta_root": dispatch.delta_root,
            "files_root": dispatch.files_root,
            "staging_root": dispatch.staging_root,
            "working_root": str(dispatch.working_root),
        },
        diagnostic_status=status,
        diagnostic_errors=errors,
        reproducibility_notes=[
            "Explicit inputs and associations are frozen; authored reads observe "
            "current store, files, environment and network state.",
            "The selected provider and software are resolved for this diagnostic run.",
        ],
    )


def prepare_local_replay_runner(
    execution_run_id: str,
    *,
    delta_root: str,
    runner: LocalRunner,
    operation: Definition | None = None,
    definitions: Sequence[Definition] = (),
    application_modules: Sequence[str] = (),
    files_root: str | None = None,
    storage: StorageConfig | None = None,
) -> LocalRunner:
    """Prepare ``runner`` for a recorded execution's definition with CPU resources.

    Opens the store read-only to resolve the recorded plan, then calls
    ``runner.prepare(...)`` with explicit ``RunnerResources(gpus=0)`` so
    preparation matches CLI replay defaults.
    """
    from artisan.composites.base.called_operations import CalledOperation
    from artisan.composites.base.snapshots import parameter_class
    from artisan.orchestration.retained_replay import _registered_plan
    from artisan.registry.discovery import bootstrap_applications
    from artisan.utils.application_modules import validate_application_modules

    registered = _registered_definitions(operation, definitions)
    modules = validate_application_modules(application_modules)
    bootstrap_applications(modules, purpose="replay")
    storage = StorageConfig() if storage is None else storage
    committer = open_configured_store(
        delta_root,
        files_root=files_root,
        storage=storage,
    )
    if not execution_run_id or not execution_run_id.strip():
        raise _error(
            ErrorCode.REPLAY_EXECUTION_NOT_FOUND, "Unknown completed execution ID"
        )
    source = read_execution_source(committer, execution_run_id)
    if source is None:
        raise _error(
            ErrorCode.REPLAY_EXECUTION_NOT_FOUND, "Unknown completed execution ID"
        )
    plan = _registered_plan(
        source.recipe, registered, committer=committer, source=source
    )
    if operation is not None and plan.definition is not operation:
        raise _error(
            ErrorCode.REPLAY_DEPENDENCY_UNAVAILABLE,
            "Supplied root operation differs from the captured root",
        )
    params_class = parameter_class(plan.definition)
    params = (
        params_class.model_validate_json(
            plan.recipe.params_json, extra="forbid", by_name=True
        )
        if params_class is not None
        else None
    )
    called_operations = {
        item.contract.key: CalledOperation(
            item.definition,
            json.loads(item.contract.fixed_params_json) or None,
        )
        for item in plan.called_operations
    } or None
    try:
        runner.prepare(
            plan.definition,
            params=params,
            called_operations=called_operations,
            runner_resources=RunnerResources.model_validate({"gpus": 0}),
            application_modules=modules,
        )
    except (FileNotFoundError, ValueError) as exc:
        raise ArtisanError(
            ErrorCode.REPLAY_CONFIGURATION_INVALID,
            str(exc),
            error_type="config",
        ) from exc
    return runner


def _open_manager(
    committer: RetainedCommitter,
    execution: UnitStep,
    dispatch: PipelineDispatch,
    runner: AssignmentRunner,
) -> PipelineManager:
    """Open the run that executes only this replay."""
    run_id = execution.tracker._pipeline_run_id
    config = PipelineConfig(
        name=run_id,
        pipeline_run_id=run_id,
        delta_root=dispatch.delta_root,
        files_root=dispatch.files_root,
        staging_root=dispatch.staging_root,
        working_root=str(dispatch.working_root),
        storage=dispatch.storage,
        application_modules=dispatch.application_modules,
        default_step_runner=runner.name,
        skip_cache=True,
        recover_staging=False,
        preserve_staging=dispatch.preserve_staging,
        preserve_working=dispatch.preserve_working,
    )
    return PipelineManager._open_run(committer, dispatch, config, runner)


def _registered_definitions(
    operation: Definition | None, definitions: Sequence[Definition]
) -> dict[tuple[str, str], Definition]:
    registered: dict[tuple[str, str], Definition] = {}
    values = definitions if operation is None else (operation, *definitions)
    for value in values:
        definition: object = value
        if not isinstance(definition, type) or not issubclass(
            definition, (OperationDefinition, CompositeDefinition)
        ):
            raise _error(
                ErrorCode.REPLAY_DEPENDENCY_UNAVAILABLE,
                "Replay requires already imported operation or composite classes",
            )
        key = definition.__module__, definition.__qualname__
        if key in registered and registered[key] is not definition:
            msg = "Conflicting replay definition identities"
            raise ValueError(msg)
        registered[key] = definition
    return registered


def _select_runner(
    committer: RetainedCommitter,
    source: UnitExecutionSource,
    supplied: object | None,
) -> AssignmentRunner:
    if supplied is not None:
        if isinstance(supplied, str):
            msg = "Replay providers require an explicit configured instance"
            raise ValueError(msg)
        if not isinstance(supplied, AssignmentRunner):
            msg = f"Replay requires an AssignmentRunner; got {type(supplied).__name__}"
            raise TypeError(msg)
        if not supplied.name.strip():
            msg = "Replay providers require an explicit configured instance"
            raise ValueError(msg)
        return supplied
    if source.step_state.compute_backend != "local":
        raise _error(
            ErrorCode.REPLAY_DEPENDENCY_UNAVAILABLE,
            "Supply a configured provider or explicitly select LocalRunner()",
        )
    return LocalRunner()


def _diagnostic_dispatch(
    committer: RetainedCommitter,
    storage: StorageConfig,
    runtime_env: Mapping[str, str],
    working_root: Path | None,
    staging_root: str | None,
    application_modules: tuple[str, ...],
) -> PipelineDispatch:
    identity = f"replay-{uuid4().hex}"
    parent = (
        working_root if working_root is not None else Path(gettempdir()) / "artisan"
    )
    if not parent.is_absolute():
        msg = "Replay working_root must be absolute"
        raise ValueError(msg)
    working = parent / identity
    staging = uri_join(
        staging_root
        if staging_root is not None
        else uri_join(uri_parent(committer.delta_root), "staging"),
        identity,
    )
    validate_persistable_uri(staging)
    protocols = committer.fs.protocol
    protocols = (protocols,) if isinstance(protocols, str) else protocols
    if get_protocol(staging) not in protocols:
        msg = "Replay staging protocol differs from the configured backend"
        raise ValueError(msg)
    protected = (committer.delta_root, committer.files_root)
    _require_separate_root(staging, protected, committer)
    if storage.is_local:
        _require_separate_root(str(working), (*protected, staging), committer)
    if working.exists() or committer.fs.exists(staging):
        msg = "Replay diagnostics require fresh scratch and staging paths"
        raise ValueError(msg)
    return PipelineDispatch(
        committer.delta_root,
        committer.files_root,
        staging,
        storage,
        working,
        runtime_env=runtime_env,
        application_modules=application_modules,
        preserve_working=True,
        preserve_staging=True,
    )


def _require_separate_root(
    root: str, protected: Sequence[str], committer: RetainedCommitter
) -> None:
    def normalize(value: str) -> str:
        path = committer.fs._strip_protocol(value)
        return (
            str(Path(path).resolve())
            if get_protocol(value) in {"file", "local"}
            else posixpath.normpath(path)
        ).rstrip("/")

    path = normalize(root)
    for other in protected:
        source = normalize(other)
        if (
            path == source
            or path.startswith(source + "/")
            or source.startswith(path + "/")
        ):
            msg = "Replay scratch and staging must be separate from store roots"
            raise ValueError(msg)


def _execution_id(source: UnitExecutionSource | None) -> str | None:
    return source.unit_id if source is not None else None


def _diagnostic_coverage(
    committer: RetainedCommitter, source: UnitExecutionSource | None
) -> tuple[Literal["complete", "incomplete", "unavailable"], list[str]]:
    try:
        if source is not None:
            diagnostic = read_replay_diagnostic(
                source.unit_id, delta_root=committer.delta_root, fs=committer.fs
            )
            if diagnostic is not None:
                return "complete", []
    except (OSError, ValueError, StoreIntegrityError):
        return "incomplete", ["Persisted replay diagnostics could not be verified"]
    return "unavailable", ["No persisted replay diagnostic is available"]


def _error(code: str, message: str) -> ArtisanError:
    return ArtisanError(code, message, error_type="validation")
