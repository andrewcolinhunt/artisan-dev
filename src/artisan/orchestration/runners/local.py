"""Local preparation and exact admitted assignment dispatch."""

from __future__ import annotations

import logging
from collections.abc import Mapping, Sequence
from copy import deepcopy
from dataclasses import dataclass, field, replace
from functools import partial
from pathlib import Path
from typing import ClassVar, Literal, cast

from pydantic import ValidationError

from artisan.composites.base.called_operations import (
    CalledOperation,
    capture_called_operations,
)
from artisan.composites.base.compiled import CompiledPlan
from artisan.composites.base.compiler import Definition, Parameters, compile_definition
from artisan.composites.base.snapshots import parameter_class
from artisan.execution.admitted_worker import execute_staged_assignment
from artisan.execution.application_bootstrap import validate_worker_applications
from artisan.execution.assignment import verify_assignment
from artisan.execution.assignment_transport import (
    AdmittedAssignment,
    AssignmentDispatch,
    WorkerExecutionContext,
)
from artisan.execution.environments.cache_cleanup import remove_unused_environments
from artisan.execution.environments.called_operations import (
    ClassifiedCalledOperation,
    callee_definitions,
    classify_called_operations,
    classify_captured_operations,
    strip_isolated_called_operations,
)
from artisan.execution.environments.container_runtime import (
    ApptainerRuntime,
    DockerRuntime,
)
from artisan.execution.environments.native import (
    lookup_native_environment,
    prepare_native_environment,
)
from artisan.execution.environments.native_gpu import capture_native_gpu
from artisan.execution.environments.observed_worker import (
    ObservedWorker,
    capture_observed_sys_path,
    qualify_observed_worker,
)
from artisan.execution.environments.prepared_oci import prepare_oci_environment
from artisan.execution.environments.prepared_sif import prepare_sif_environment
from artisan.execution.environments.requirements import (
    ToolEnvironmentSelection,
    select_tool_environments,
)
from artisan.execution.environments.worker_qualification import (
    controller_definition_sources,
    controller_worker_sources,
    lookup_worker_qualification,
    prepare_worker_qualification,
)
from artisan.execution.external_access import freeze_external_files
from artisan.execution.local_assignment import (
    PreparedLocalBindings,
    bind_local_software,
)
from artisan.execution.local_packing import (
    LocalPackStartupError,
    launch_local_assignments,
)
from artisan.execution.local_pool import _LocalWorkerPool
from artisan.execution.local_software import default_cache_root
from artisan.execution.local_worker import LocalAssignmentHandle, LocalAssignmentRequest
from artisan.execution.runtime_compatibility import (
    overlay_package_versions,
    verify_runtime_compatibility,
)
from artisan.execution.worker_requirements import (
    observed_controller_sources,
    observed_definition_sources,
    unpackaged_controller_search_roots,
    unpackaged_definition_search_roots,
)
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.orchestration.runners.assignment import (
    AssignmentHandle,
    AssignmentLaunchError,
    AssignmentSoftware,
    RunnerSession,
    active_runner_session,
)
from artisan.registry import bootstrap_applications
from artisan.schemas.artifact.external_descriptor import PreparedExternalFiles
from artisan.schemas.execution.container_environment import (
    PreparedOCIEnvironment,
    PreparedSIFEnvironment,
)
from artisan.schemas.execution.prepared_environment import PreparedNativeEnvironment
from artisan.schemas.execution.worker_ownership import OwnershipState
from artisan.schemas.operation_config.environment import Environment
from artisan.schemas.operation_config.runner_resources import (
    RunnerResources,
    merge_runner_resources,
)
from artisan.schemas.operation_config.tool_spec import ToolSpec
from artisan.schemas.orchestration.step_lifecycle import (
    CancellationAcknowledgement,
    CancellationStatus,
)
from artisan.utils.application_modules import validate_application_modules

logger = logging.getLogger(__name__)


class _LocalRunnerSession:
    """Pipeline-scoped session owning a warm local worker pool."""

    def __init__(self, pool: _LocalWorkerPool) -> None:
        self.pool = pool

    def ownership_state(self) -> OwnershipState:
        return self.pool.ownership_state()

    def close_idle(self) -> OwnershipState:
        return self.pool.close_idle()

    def close(self) -> OwnershipState:
        return self.pool.close()


@dataclass(frozen=True)
class LocalRunner:
    """Store explicit software/launcher declarations without provisioning.

    This local runner does not reserve CPU or memory. Worker GPU qualification
    remains separate from observed-current-interpreter qualification.
    """

    environment: Environment | None = None
    cache_root: Path = field(default_factory=default_cache_root)
    tool_backend: Literal["pixi", "docker", "apptainer"] = "pixi"
    pixi: Path = Path.home() / ".pixi/bin/pixi"
    system_env: Path = Path("/usr/bin/env")
    docker: DockerRuntime | None = None
    apptainer: ApptainerRuntime | None = None
    base_image: str | None = None
    external_files: Mapping[str, PreparedExternalFiles] = field(default_factory=dict)
    name: ClassVar[str] = "local"
    supports_curators: ClassVar[Literal[True]] = True

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "external_files", freeze_external_files(self.external_files)
        )
        if (
            not self.cache_root.is_absolute()
            or not self.pixi.is_absolute()
            or not self.system_env.is_absolute()
        ):
            msg = "Local runner configuration requires explicit absolute paths"
            raise ValueError(msg)
        if self.tool_backend not in {"pixi", "docker", "apptainer"}:
            msg = "Unsupported local tool backend"
            raise ValueError(msg)

    def worker_code_roots(self) -> tuple[type, ...]:
        """Select trusted provider code, including SDK entry types used by subclasses.

        These live types extend measured import coverage; they are not authored
        package requirements or recorded names to import on a worker.
        """
        return (type(self),)

    def _trusted_code_roots(self) -> tuple[type, ...]:
        return tuple(dict.fromkeys((type(self), *self.worker_code_roots())))

    def prepare(
        self,
        definition: Definition,
        *,
        params: Parameters = None,
        called_operations: Mapping[str, CalledOperation] | None = None,
        runner_resources: RunnerResources | None = None,
        application_modules: tuple[str, ...] = (),
    ) -> None:
        """Compile and explicitly provision unique worker/tool software requirements.

        Non-composite operations whose ``Params`` model has required fields may
        be prepared with ``params=None`` when their execution environment and
        resources do not depend on runtime parameters.

        Afterwards, environments in this cache that nothing has used for 14 days are
        removed.
        """
        application_modules = validate_application_modules(application_modules)
        bootstrap_applications(application_modules, purpose="worker preparation")
        plan: CompiledPlan | None = None
        try:
            plan = compile_definition(
                definition,
                params=params,
                called_operations=called_operations,
                allow_curator=True,
            )
        except ValidationError as exc:
            if not _can_prepare_without_params(definition, params, exc):
                raise
        if plan is not None:
            resources = merge_runner_resources(
                plan.instantiate().runner_resources, runner_resources
            )
            _validate_resources(resources)
            classified = classify_called_operations(
                plan, self.environment, parent_resources=resources
            )
            selections = select_tool_environments(plan)
            has_called_operations = bool(plan.called_operations)
        else:
            assert isinstance(definition, type)
            assert issubclass(definition, OperationDefinition)
            resources = merge_runner_resources(
                _static_runner_resources(definition), runner_resources
            )
            _validate_resources(resources)
            captured_called = capture_called_operations(called_operations)
            classified = classify_captured_operations(
                captured_called, self.environment, parent_resources=resources
            )
            selections = _static_tool_environments(definition)
            has_called_operations = bool(captured_called)
        if (
            has_called_operations
            and self.tool_backend != "pixi"
            and any(selection.declaration is not None for selection in selections)
        ):
            msg = "Configured callbacks require native parent commands"
            raise ValueError(msg)
        for item in classified:
            if item.route == "isolated":
                _validate_resources(item.callee_resources)
                capture_native_gpu(item.callee_resources.gpus)
        capture_native_gpu(resources.gpus)
        declarations: list[Environment] = []
        for selection in selections:
            declaration = selection.declaration
            if declaration is not None and declaration not in declarations:
                declarations.append(declaration)
        for item in classified:
            for declaration in item.tool_environments:
                if declaration not in declarations:
                    declarations.append(declaration)
        if declarations and self.tool_backend != "pixi":
            self._validate_container_preparation()
        if self.environment is not None or declarations:
            self._validate_worker_packages(
                plan,
                definition,
                classified,
                application_modules=application_modules,
            )
        logger.info("Preparing local software for %s", definition.name)
        base_worker: PreparedNativeEnvironment | None = None
        prepared_worker: PreparedNativeEnvironment | None = None
        prepared_callees: dict[str, PreparedNativeEnvironment] = {}
        if self.environment is not None:
            base_worker = prepare_native_environment(
                self.environment,
                cache_root=self.cache_root,
                pixi=self.pixi,
                system_env=self.system_env,
            )
            if plan is not None:
                names, _ = controller_worker_sources(
                    plan,
                    self._trusted_code_roots(),
                    self.environment,
                    base_worker,
                    application_modules=application_modules,
                )
            else:
                names, _ = controller_definition_sources(
                    _unparameterized_worker_definitions(definition, classified),
                    self._trusted_code_roots(),
                    self.environment,
                    base_worker,
                    application_modules=application_modules,
                )
            logger.info(
                "Qualifying worker environment %r for %s",
                self.environment.name,
                definition.name,
            )
            prepared_worker = prepare_worker_qualification(
                base_worker,
                names,
                pixi=self.pixi,
                system_env=self.system_env,
            )
            for item in classified:
                if item.route != "isolated":
                    continue
                callee_names, _ = controller_definition_sources(
                    callee_definitions(item.captured),
                    self._trusted_code_roots(),
                    self.environment,
                    base_worker,
                    application_modules=application_modules,
                )
                logger.info(
                    "Qualifying isolated callee %r in worker environment %r",
                    item.captured.contract.key,
                    self.environment.name,
                )
                prepared_callees[item.captured.contract.key] = (
                    prepare_worker_qualification(
                        base_worker,
                        callee_names,
                        pixi=self.pixi,
                        system_env=self.system_env,
                    )
                )
        prepared_tools: dict[
            Environment,
            PreparedNativeEnvironment | PreparedOCIEnvironment | PreparedSIFEnvironment,
        ] = {}
        for declaration in declarations:
            prepared_tools[declaration] = self._prepare_tool(
                declaration, prepared_worker=base_worker
            )
        if plan is not None:
            self._resolve_prepared(
                plan,
                resources,
                application_modules=application_modules,
                prepared_worker=prepared_worker,
                prepared_tools=prepared_tools,
                prepared_callees=prepared_callees,
            )
        else:
            self._verify_unparameterized(
                definition,
                classified,
                declarations,
                application_modules=application_modules,
                prepared_worker=prepared_worker,
                prepared_tools=prepared_tools,
            )
        remove_unused_environments(self.cache_root)

    def _validate_worker_packages(
        self,
        plan: CompiledPlan | None,
        definition: Definition,
        classified: Sequence[ClassifiedCalledOperation],
        *,
        application_modules: tuple[str, ...],
    ) -> None:
        """Fail fast on unpackaged or __main__ definitions before provisioning."""
        trusted = self._trusted_code_roots()
        allow_unpackaged = self.environment is None
        if plan is not None:
            observed_controller_sources(
                plan,
                trusted,
                application_modules=application_modules,
                worker_environment=self.environment,
                allow_unpackaged=allow_unpackaged,
            )
        else:
            observed_definition_sources(
                _unparameterized_worker_definitions(definition, classified),
                trusted,
                application_modules=application_modules,
                worker_environment=self.environment,
                allow_unpackaged=allow_unpackaged,
            )
        for item in classified:
            if item.route != "isolated":
                continue
            observed_definition_sources(
                callee_definitions(item.captured),
                trusted,
                application_modules=application_modules,
                worker_environment=self.environment,
                allow_unpackaged=allow_unpackaged,
            )

    def _verify_unparameterized(
        self,
        definition: Definition,
        classified: Sequence[ClassifiedCalledOperation],
        declarations: Sequence[Environment],
        *,
        application_modules: tuple[str, ...],
        prepared_worker: PreparedNativeEnvironment | None = None,
        prepared_tools: Mapping[
            Environment,
            PreparedNativeEnvironment | PreparedOCIEnvironment | PreparedSIFEnvironment,
        ]
        | None = None,
    ) -> None:
        definitions = _unparameterized_worker_definitions(definition, classified)
        if self.environment is None:
            names, _ = observed_definition_sources(
                definitions,
                self._trusted_code_roots(),
                application_modules=application_modules,
                allow_unpackaged=True,
            )
            present = set(capture_observed_sys_path())
            missing_roots = tuple(
                root
                for root in unpackaged_definition_search_roots(
                    definitions,
                    self._trusted_code_roots(),
                    application_modules=application_modules,
                )
                if root not in present
            )
            if missing_roots:
                qualify_observed_worker(names, extra_roots=missing_roots)
            else:
                qualify_observed_worker(names)
        elif prepared_worker is None:
            worker = lookup_native_environment(
                self.environment, cache_root=self.cache_root
            )
            names, _ = controller_definition_sources(
                definitions,
                self._trusted_code_roots(),
                self.environment,
                worker,
                application_modules=application_modules,
            )
            lookup_worker_qualification(worker, names)
        for declaration in declarations:
            if self.tool_backend == "pixi" and (
                prepared_tools is None or declaration not in prepared_tools
            ):
                lookup_native_environment(declaration, cache_root=self.cache_root)

    def _validate_container_preparation(self) -> None:
        if self.docker is None or self.base_image is None:
            msg = "Container preparation requires an explicit local Docker builder and existing base image"
            raise ValueError(msg)
        if self.tool_backend == "apptainer" and self.apptainer is None:
            msg = "SIF preparation requires an explicit Apptainer launcher"
            raise ValueError(msg)

    def _prepare_tool(
        self,
        declaration: Environment,
        *,
        prepared_worker: PreparedNativeEnvironment | None = None,
    ) -> PreparedNativeEnvironment | PreparedOCIEnvironment | PreparedSIFEnvironment:
        if self.tool_backend == "pixi":
            if declaration == self.environment and prepared_worker is not None:
                return prepared_worker
            logger.info("Preparing tool environment %r (pixi)", declaration.name)
            return prepare_native_environment(
                declaration,
                cache_root=self.cache_root,
                pixi=self.pixi,
                system_env=self.system_env,
            )
        logger.info(
            "Preparing tool environment %r (%s)", declaration.name, self.tool_backend
        )
        assert self.docker is not None
        assert self.base_image is not None
        oci = prepare_oci_environment(
            declaration,
            cache_root=self.cache_root,
            docker=self.docker,
            base_image=self.base_image,
        )
        if self.tool_backend == "apptainer":
            assert self.apptainer is not None
            return prepare_sif_environment(
                oci,
                cache_root=self.cache_root,
                docker=self.docker,
                apptainer=self.apptainer,
            )
        return oci

    def resolve(
        self,
        plan: CompiledPlan,
        runner_resources: RunnerResources,
        *,
        application_modules: tuple[str, ...] = (),
    ) -> AssignmentSoftware:
        """Resolve prepared targets and compatibility without provisioning software."""
        return self._resolve_prepared(
            plan,
            runner_resources,
            application_modules=application_modules,
        )

    def _resolve_prepared(
        self,
        plan: CompiledPlan,
        runner_resources: RunnerResources,
        *,
        application_modules: tuple[str, ...] = (),
        prepared_worker: PreparedNativeEnvironment | None = None,
        prepared_tools: Mapping[
            Environment,
            PreparedNativeEnvironment | PreparedOCIEnvironment | PreparedSIFEnvironment,
        ]
        | None = None,
        prepared_callees: Mapping[str, PreparedNativeEnvironment] | None = None,
    ) -> AssignmentSoftware:
        _validate_resources(runner_resources)
        application_modules = validate_application_modules(application_modules)
        allocation = capture_native_gpu(runner_resources.gpus)
        worker: PreparedNativeEnvironment | ObservedWorker
        if self.environment is None:
            names, _ = observed_controller_sources(
                plan,
                self._trusted_code_roots(),
                application_modules=application_modules,
                allow_unpackaged=True,
            )
            present = set(capture_observed_sys_path())
            missing_roots = tuple(
                root
                for root in unpackaged_controller_search_roots(
                    plan,
                    self._trusted_code_roots(),
                    application_modules=application_modules,
                )
                if root not in present
            )
            worker = (
                qualify_observed_worker(names, extra_roots=missing_roots)
                if missing_roots
                else qualify_observed_worker(names)
            )
        elif prepared_worker is not None:
            worker = prepared_worker
        else:
            worker = lookup_native_environment(
                self.environment, cache_root=self.cache_root
            )
            names, _ = controller_worker_sources(
                plan,
                self._trusted_code_roots(),
                self.environment,
                worker,
                application_modules=application_modules,
            )
            worker = lookup_worker_qualification(worker, names)
        return bind_local_software(
            plan,
            worker,
            cache_root=self.cache_root,
            pixi=self.pixi,
            system_env=self.system_env,
            worker_environment=self.environment,
            tool_backend=self.tool_backend,
            docker=self.docker,
            apptainer=self.apptainer,
            native_gpu=allocation,
            application_modules=application_modules,
            external_files=self.external_files,
            parent_resources=runner_resources,
            worker_code_roots=self._trusted_code_roots(),
            pre_resolved=prepared_tools,
            pre_resolved_callees=prepared_callees,
        )

    def create_pipeline_session(self) -> RunnerSession:
        """Create a pipeline-scoped warm local worker pool session."""
        return _LocalRunnerSession(_LocalWorkerPool())

    def launch(
        self,
        assignments: Sequence[AdmittedAssignment],
        *,
        software: AssignmentSoftware,
        dispatch: AssignmentDispatch,
    ) -> tuple[AssignmentHandle, ...]:
        """Launch exactly one ordered pack and preserve any partially started handles."""
        if not isinstance(software, PreparedLocalBindings):
            msg = "Local dispatch requires resolved local software"
            raise ValueError(msg)
        if not all(isinstance(unit, AdmittedAssignment) for unit in assignments):
            msg = (
                "Local pipeline dispatch requires a persisted admission for every unit"
            )
            raise ValueError(msg)
        for assignment in assignments:
            verify_assignment(assignment, software)
        overlay_packages = overlay_package_versions(getattr(software, "worker", None))
        if overlay_packages:
            verify_runtime_compatibility(
                software.compatibility, overlay_packages=overlay_packages
            )
        else:
            verify_runtime_compatibility(software.compatibility)
        validate_worker_applications(
            dispatch.application_modules,
            qualified_modules=software.application_modules,
        )
        if not assignments:
            return ()
        prepared_callbacks = getattr(software, "called_operations", ())
        stripped_assignments = (
            tuple(
                replace(
                    assignment,
                    plan=strip_isolated_called_operations(
                        assignment.plan, prepared_callbacks
                    ),
                )
                for assignment in assignments
            )
            if prepared_callbacks
            else tuple(assignments)
        )
        requests = tuple(
            LocalAssignmentRequest(
                assignment=assignment,
                bindings=software,
                worker_call=partial(
                    execute_staged_assignment,
                    assignment,
                    software,
                    WorkerExecutionContext.from_dispatch(assignment, dispatch),
                ),
                runtime_env=dispatch.runtime_env,
                public_runtime_env=dispatch.public_runtime_env,
                preserve_working=dispatch.preserve_working,
            )
            for assignment in stripped_assignments
        )
        try:
            session = active_runner_session()
            if isinstance(session, _LocalRunnerSession):
                return session.pool.launch_local_assignments(
                    requests,
                    working_root=dispatch.working_root,
                    units_per_worker=len(requests),
                )
            return launch_local_assignments(
                requests,
                working_root=dispatch.working_root,
                units_per_worker=len(requests),
            )
        except LocalPackStartupError as error:
            message = "Local assignment pack startup failed"
            raise AssignmentLaunchError(
                message,
                handles=cast(tuple[LocalAssignmentHandle, ...], error.handles),
                cancellation=_startup_cancellation(error),
                worker_owners=error.worker_owners,
            ) from error


def _can_prepare_without_params(
    definition: object,
    params: Parameters,
    exc: ValidationError,
) -> bool:
    """Return whether a non-composite operation can be prepared without runtime params."""
    if (
        params is not None
        or not isinstance(definition, type)
        or not issubclass(definition, OperationDefinition)
    ):
        return False
    if not all(err["type"] == "missing" for err in exc.errors()):
        return False
    if parameter_class(definition) is None:
        return False
    if isinstance(getattr(definition, "environment", None), property):
        return False
    if definition.__pydantic_decorators__.model_validators:
        return False
    for field_name, allowed in (
        ("environment", (Environment, type(None))),
        ("tool", (ToolSpec, type(None))),
    ):
        info = definition.model_fields[field_name]
        if (
            info.is_required()
            or info.default_factory is not None
            or not isinstance(info.default, allowed)
        ):
            return False
    resources_info = definition.model_fields["runner_resources"]
    return not (resources_info.is_required() and resources_info.default_factory is None)


def _static_runner_resources(definition: type[OperationDefinition]) -> RunnerResources:
    info = definition.model_fields["runner_resources"]
    raw = info.get_default(call_default_factory=True)
    if isinstance(raw, RunnerResources):
        return RunnerResources.model_validate(deepcopy(raw.model_dump()))
    return RunnerResources.model_validate(deepcopy(raw))


def _static_tool_environments(
    definition: type[OperationDefinition],
) -> tuple[ToolEnvironmentSelection, ...]:
    declaration = cast(
        "Environment | None", definition.model_fields["environment"].default
    )
    if not definition.declares_command_execute():
        if declaration is not None:
            msg = "Native operations cannot declare command environments; use the explicit command adapter"
            raise ValueError(msg)
        return ()
    mode: Literal["command", "python_adapter"] = (
        "python_adapter" if definition.run_function_as_command else "command"
    )
    return (ToolEnvironmentSelection(call_path=(), mode=mode, declaration=declaration),)


def _unparameterized_worker_definitions(
    definition: Definition,
    classified: Sequence[ClassifiedCalledOperation],
) -> tuple[Definition, ...]:
    return (
        definition,
        *(
            callee_def
            for item in classified
            if item.route == "in_process"
            for callee_def in callee_definitions(item.captured)
        ),
    )


def _validate_resources(resources: RunnerResources) -> None:
    if resources.extra:
        msg = "This local adapter does not support provider-specific resource options"
        raise ValueError(msg)


def _startup_cancellation[ResultT](
    error: LocalPackStartupError[ResultT],
) -> CancellationAcknowledgement:
    settled = True
    for handle in error.handles:
        try:
            confirmed = handle.done() and handle.cancel().status in {
                CancellationStatus.CONFIRMED,
                CancellationStatus.REJECTED,
            }
        except Exception:
            confirmed = False
        settled = settled and confirmed
    closed = all(outcome.state == "closed" for outcome in error.transport_outcomes)
    return CancellationAcknowledgement(
        CancellationStatus.CONFIRMED
        if settled and closed
        else CancellationStatus.UNKNOWN,
        "Local startup ownership settled"
        if settled and closed
        else "Local startup ownership could not be confirmed",
    )
