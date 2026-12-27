"""Run one admitted local assignment with explicit software and sealing seams."""

from __future__ import annotations

import hashlib
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import TYPE_CHECKING, ClassVar, Literal, cast

from artisan.composites.base.compiled import CompiledPlan
from artisan.execution.assignment import Assignment
from artisan.execution.composition import ExecuteAdapter
from artisan.execution.compute.native_routing import native_router
from artisan.execution.compute.prepared import (
    CommandEnvironment,
    PreparedCommandEnvironment,
    PreparedExecuteRouter,
)
from artisan.execution.environments.called_operations import (
    ClassifiedCalledOperation,
    callee_definitions,
    classify_called_operations,
    contract_has_commands,
    seal_callee_payload,
)
from artisan.execution.environments.command_witness import (
    lookup_command_witness,
    verify_command_witness,
)
from artisan.execution.environments.container_launch import (
    PreparedContainerCommandEnvironment,
    validate_container_bind_path,
)
from artisan.execution.environments.container_runtime import (
    ApptainerRuntime,
    DockerRuntime,
    capture_gpu_driver,
)
from artisan.execution.environments.native import lookup_native_environment
from artisan.execution.environments.native_gpu import (
    capture_native_gpu,
    resolve_container_gpu_devices,
    verify_native_gpu,
    verify_native_gpu_loader,
)
from artisan.execution.environments.native_target import verify_native_environment
from artisan.execution.environments.observed_worker import (
    ObservedWorker,
    qualify_observed_worker,
)
from artisan.execution.environments.prepared_oci import (
    lookup_oci_environment,
    verify_oci_environment,
)
from artisan.execution.environments.prepared_sif import (
    lookup_sif_source_environment,
    verify_sif_environment,
)
from artisan.execution.environments.requirements import (
    ToolEnvironmentSelection,
    select_tool_environments,
)
from artisan.execution.executor import Executor
from artisan.execution.external_access import freeze_external_files
from artisan.execution.local_profile import LocalLauncherIdentity, LocalWorkerProfile
from artisan.execution.local_software import LocalSoftware
from artisan.execution.worker_requirements import observed_definition_sources
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.external_descriptor import PreparedExternalFiles
from artisan.schemas.execution.called_operations import (
    InProcessCalledOperation,
    IsolatedLocalCalledOperation,
    PreparedCalledOperation,
)
from artisan.schemas.execution.command_witness import PreparedCommandWitness
from artisan.schemas.execution.container_environment import (
    ContainerLauncherIdentity,
    PreparedOCIEnvironment,
    PreparedSIFEnvironment,
)
from artisan.schemas.execution.delivery_diagnostics import ExecutionResourcesObservation
from artisan.schemas.execution.external_access import ExternalAccessMount
from artisan.schemas.execution.gpu import (
    GPUDriverIdentity,
    NativeGPUAllocation,
    ObservedGPUHost,
)
from artisan.schemas.execution.prepared_environment import PreparedNativeEnvironment
from artisan.schemas.execution.worker_transport import RuntimeCompatibility
from artisan.schemas.operation_config.environment import Environment
from artisan.schemas.operation_config.runner_resources import RunnerResources
from artisan.utils.application_modules import validate_application_modules
from artisan.utils.external_tools import run_command
from artisan.utils.hashing import canonical_json_bytes

if TYPE_CHECKING:
    from artisan.execution.callback_router import (
        CallbackRouter,
        IsolatedCallbackDispatcher,
    )


@dataclass(frozen=True)
class _PreparedExecuteAdapter:
    """Bind per-assignment execution routing alongside observed host GPU telemetry."""

    bindings: PreparedLocalBindings
    runtime_env: Mapping[str, str]
    public_runtime_env: tuple[str, ...]
    input_files: tuple[Path, ...]
    external_files: tuple[PreparedExternalFiles, ...]
    step_number: int | None
    observed_gpu_host: ObservedGPUHost | None
    callback_router: CallbackRouter | None = None
    execution_resources: ExecutionResourcesObservation | None = None

    def __call__(
        self, operation: OperationDefinition, path: tuple[str, ...]
    ) -> PreparedExecuteRouter:
        return self.bindings.adapter(
            operation,
            path,
            runtime_env=self.runtime_env,
            public_runtime_env=self.public_runtime_env,
            input_files=self.input_files,
            external_files=self.external_files,
            step_number=self.step_number,
            callback_router=self.callback_router,
        )


@dataclass(frozen=True)
class PreparedToolBinding:
    """One command call path bound before admission to a prepared target."""

    call_path: tuple[str, ...]
    target: (
        PreparedNativeEnvironment
        | PreparedOCIEnvironment
        | PreparedSIFEnvironment
        | ObservedWorker
    )


@dataclass(frozen=True)
class PreparedLocalBindings:
    """Closed worker/tool selection; no authored dependency recipe or fallback."""

    supports_configured_calls: ClassVar[bool] = True

    worker: PreparedNativeEnvironment | ObservedWorker
    tools: tuple[PreparedToolBinding, ...]
    pixi: Path
    system_env: Path
    launcher: LocalLauncherIdentity | None
    container_runtime: DockerRuntime | ApptainerRuntime | None = None
    container_launcher: ContainerLauncherIdentity | None = None
    gpu_driver: GPUDriverIdentity | None = None
    command_witness: PreparedCommandWitness | None = None
    native_gpu: NativeGPUAllocation | None = None
    application_modules: tuple[str, ...] = ()
    cache_root: Path | None = None
    external_files: Mapping[str, PreparedExternalFiles] = field(default_factory=dict)
    called_operations: tuple[PreparedCalledOperation, ...] = ()
    time_limit_seconds: int | None = None

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "external_files", freeze_external_files(self.external_files)
        )
        object.__setattr__(
            self,
            "application_modules",
            validate_application_modules(self.application_modules),
        )
        paths = [tool.call_path for tool in self.tools]
        if paths != sorted(set(paths)):
            msg = "Prepared command bindings must have unique sorted call paths"
            raise ValueError(msg)
        called_keys = [item.contract.key for item in self.called_operations]
        if called_keys != sorted(set(called_keys)):
            msg = "Prepared called operations must have unique sorted keys"
            raise ValueError(msg)
        if self.worker.compatibility is None:
            msg = (
                "Prepared worker requires qualified live-object transport compatibility"
            )
            raise ValueError(msg)
        native_activation = isinstance(self.worker, PreparedNativeEnvironment) or any(
            isinstance(tool.target, PreparedNativeEnvironment) for tool in self.tools
        )
        if native_activation != (self.launcher is not None):
            msg = (
                "Prepared native activation requires its exact local launcher identity"
            )
            raise ValueError(msg)
        has_containers = any(
            not isinstance(tool.target, (PreparedNativeEnvironment, ObservedWorker))
            for tool in self.tools
        )
        if has_containers != (
            self.container_runtime is not None and self.container_launcher is not None
        ):
            msg = "Prepared container tools require their exact qualified launcher"
            raise ValueError(msg)
        if (self.gpu_driver is not None) != bool(
            self.container_runtime is not None and self.container_runtime.gpu_devices
        ):
            msg = "Allocated container GPUs require qualified driver evidence"
            raise ValueError(msg)

    @property
    def external_provider(self) -> Literal["local"]:
        """Identify local placement without adding it to software cache identity."""
        return "local"

    @property
    def external_mounts(self) -> tuple[ExternalAccessMount, ...]:
        """Local installations require no separately named provider volumes."""
        return ()

    @property
    def software_cacheable(self) -> bool:
        """Observed ambient software has no complete canonical dependency closure."""
        return not self.worker_is_observed

    @property
    def worker_is_observed(self) -> bool:
        """Select direct interpreter bootstrap without claiming Pixi preparation."""
        return isinstance(self.worker, ObservedWorker)

    @property
    def diagnostic_sensitive_values(self) -> tuple[str, ...]:
        """Include observed credentials in transport diagnostics before writing them."""
        return (
            self.worker.sensitive_values
            if isinstance(self.worker, ObservedWorker)
            else ()
        )

    @property
    def worker_profile(self) -> LocalWorkerProfile:
        """Separate node-local launch capability from scientific tool selection."""
        return LocalWorkerProfile(
            self.worker,
            self.pixi,
            self.system_env,
            self.launcher
            if isinstance(self.worker, PreparedNativeEnvironment)
            else None,
            self.native_gpu,
        )

    def worker_environment(
        self, scratch: Path, runtime_env: Mapping[str, str]
    ) -> CommandEnvironment:
        """Launch one selected worker profile without provisioning or substitution."""
        return self.worker_profile.environment(scratch, runtime_env)

    @property
    def compatibility(self) -> RuntimeCompatibility:
        """Return the selected worker's mandatory transport qualification."""
        if self.worker.compatibility is None:
            msg = (
                "Prepared worker requires qualified live-object transport compatibility"
            )
            raise ValueError(msg)
        return self.worker.compatibility

    @property
    def software_digest(self) -> str:
        """Bind full selected targets, transport code and actual local launchers."""
        descriptor: dict[str, object] = {
            "worker": self.worker.digest,
            "tools": [
                {"call_path": item.call_path, "target": item.target.digest}
                for item in self.tools
            ],
            "compatibility": self.compatibility.model_dump(mode="json"),
            "application_modules": self.application_modules,
            "launcher": self.launcher.descriptor()
            if self.launcher is not None
            else {"kind": "observed-direct"},
        }
        if self.called_operations:
            descriptor["called_operations"] = [
                {
                    "key": item.contract.key,
                    "route": item.route,
                    **(
                        {"callee_software_digest": item.callee_software_digest}
                        if not isinstance(item, InProcessCalledOperation)
                        else {}
                    ),
                }
                for item in self.called_operations
            ]
        if self.container_launcher is not None:
            descriptor["container_launcher"] = {
                "identity": self.container_launcher.model_dump(mode="json"),
                "profile": "docker-owned"
                if self.container_launcher.kind == "docker"
                else "apptainer-unsquash",
            }
        if self.gpu_driver is not None:
            descriptor["gpu_driver"] = self.gpu_driver.model_dump(mode="json")
        if self.command_witness is not None:
            descriptor["command_witness"] = self.command_witness.digest
        if self.native_gpu is not None:
            descriptor["native_gpu"] = self.native_gpu.software_descriptor()
        return hashlib.sha256(
            b"artisan.local-software\0" + canonical_json_bytes(descriptor)
        ).hexdigest()

    def scientific_software_digest(self) -> str:
        """Bind scientific software targets and callees without host build plumbing."""
        descriptor: dict[str, object] = {
            "worker": self.worker.digest,
            "tools": [
                {"call_path": item.call_path, "target": item.target.digest}
                for item in self.tools
            ],
            "compatibility": self.compatibility.model_dump(mode="json"),
            "application_modules": self.application_modules,
        }
        if self.called_operations:
            descriptor["called_operations"] = [
                {
                    "key": item.contract.key,
                    "route": item.route,
                    **(
                        {"callee_software_digest": item.callee_software_digest}
                        if not isinstance(item, InProcessCalledOperation)
                        else {}
                    ),
                }
                for item in self.called_operations
            ]
        return hashlib.sha256(
            b"artisan.scientific-software\0" + canonical_json_bytes(descriptor)
        ).hexdigest()

    def verify(self, plan: CompiledPlan) -> None:
        """Check selected prepared targets and launchers without provisioning."""
        expected = _command_paths(plan)
        if {binding.call_path for binding in self.tools} != expected:
            msg = "Prepared tool selection does not exactly match the compiled commands"
            raise ValueError(msg)
        if (
            tuple(item.contract for item in self.called_operations)
            != plan.recipe.called_operations
        ):
            msg = "Prepared calls differ from the configured recipe"
            raise ValueError(msg)
        in_process_keys = {
            item.contract.key
            for item in self.called_operations
            if isinstance(item, InProcessCalledOperation)
        }
        all_keys = {item.contract.key for item in self.called_operations}
        live_keys = {item.contract.key for item in plan.called_operations}
        if not (in_process_keys <= live_keys <= all_keys):
            msg = "Live called operations do not cover the bound in-process callbacks"
            raise ValueError(msg)
        contracts_by_key = {
            item.contract.key: item.contract for item in self.called_operations
        }
        for live_item in plan.called_operations:
            if live_item.contract != contracts_by_key[live_item.contract.key]:
                msg = "Live called operation contract differs from prepared binding"
                raise ValueError(msg)
        self._verify_payloads()

    def verify_worker(self) -> None:
        """Verify a worker-only call without inventing compiled command paths."""
        if (
            self.tools
            or self.container_runtime is not None
            or self.container_launcher is not None
            or self.gpu_driver is not None
            or self.command_witness is not None
        ):
            msg = "Worker-only software cannot contain command tool bindings"
            raise ValueError(msg)
        self._verify_payloads()

    def _verify_payloads(self) -> None:
        """Check prepared identities and launch capability without payload scans."""
        if self.native_gpu is not None:
            verify_native_gpu(self.native_gpu)
        if (
            self.launcher is not None
            and LocalLauncherIdentity.capture(self.pixi, self.system_env)
            != self.launcher
        ):
            msg = "Qualified local launcher identity changed"
            raise ValueError(msg)
        targets: dict[tuple[Path | None, Path], PreparedNativeEnvironment] = {}
        unique_targets = {
            target.digest: target
            for target in (
                self.worker,
                *(tool.target for tool in self.tools),
            )
        }
        for target in unique_targets.values():
            if isinstance(target, ObservedWorker):
                target.verify()
                continue
            if isinstance(target, PreparedOCIEnvironment):
                if not isinstance(self.container_runtime, DockerRuntime):
                    msg = "Prepared OCI tools require the admitted Docker launcher"
                    raise ValueError(msg)
                verify_oci_environment(target, docker=self.container_runtime)
                continue
            if isinstance(target, PreparedSIFEnvironment):
                if not isinstance(self.container_runtime, ApptainerRuntime):
                    msg = "Prepared SIF tools require the admitted Apptainer launcher"
                    raise ValueError(msg)
                verify_sif_environment(target, apptainer=self.container_runtime)
                continue
            location = (target.code, target.prefix)
            if location in targets and targets[location].digest != target.digest:
                msg = "One native prefix cannot have conflicting prepared identities"
                raise ValueError(msg)
            targets[location] = target
        has_commands = bool(self.tools) or any(
            contract_has_commands(item.contract)
            for item in self.called_operations
            if isinstance(item, InProcessCalledOperation)
        )
        if has_commands != (self.command_witness is not None):
            msg = "Command assignments require exact prepared exit-witness coverage"
            raise ValueError(msg)
        if self.command_witness is not None:
            verify_command_witness(self.command_witness)
        for target in targets.values():
            verify_native_environment(target)
        if (
            self.container_runtime is not None
            and self.container_runtime.identity() != self.container_launcher
        ):
            msg = "Qualified container launcher identity changed"
            raise ValueError(msg)
        if (
            self.container_runtime is not None
            and capture_gpu_driver(self.container_runtime.gpu_devices)
            != self.gpu_driver
        ):
            msg = "Qualified container GPU driver identity changed"
            raise ValueError(msg)

    def create_adapter(
        self,
        assignment: Assignment,
        *,
        working_root: Path,
        runtime_env: Mapping[str, str],
        public_runtime_env: tuple[str, ...] = (),
        isolated_dispatcher: IsolatedCallbackDispatcher | None = None,
        execution_resources: ExecutionResourcesObservation | None = None,
    ) -> ExecuteAdapter:
        """Validate local carriers/binds once and freeze this assignment's routing."""
        if self.native_gpu is not None:
            verify_native_gpu_loader(self.native_gpu)
        inventory = (
            *(artifact for values in assignment.inputs.values() for artifact in values),
            *assignment.context_artifacts.values(),
        )
        input_files: tuple[Path, ...] = ()
        external_files: tuple[PreparedExternalFiles, ...] = ()
        if self.container_runtime is not None:
            if self.called_operations:
                msg = "Configured callbacks require native parent commands"
                raise ValueError(msg)
            input_files = container_input_files(inventory)
            external_files = container_external_files(inventory, self.external_files)
            if external_files and not isinstance(self.container_runtime, DockerRuntime):
                msg = (
                    "External artifact mounts are supported only by the Docker backend"
                )
                raise ValueError(msg)
            for path in (
                working_root,
                *input_files,
                *(item.root for item in external_files),
            ):
                validate_container_bind_path(path, self.container_runtime)
        callback_router = self._build_callback_router(
            assignment,
            inventory=inventory,
            working_root=working_root,
            runtime_env=runtime_env,
            public_runtime_env=public_runtime_env,
            isolated_dispatcher=isolated_dispatcher,
        )
        return _PreparedExecuteAdapter(
            bindings=self,
            runtime_env=runtime_env,
            public_runtime_env=public_runtime_env,
            input_files=input_files,
            external_files=external_files,
            step_number=assignment.step_number,
            observed_gpu_host=(
                self.native_gpu.observed_host() if self.native_gpu is not None else None
            ),
            callback_router=callback_router,
            execution_resources=execution_resources,
        )

    def _build_callback_router(
        self,
        assignment: Assignment,
        *,
        inventory: Sequence[Artifact],
        working_root: Path,
        runtime_env: Mapping[str, str],
        public_runtime_env: tuple[str, ...],
        isolated_dispatcher: IsolatedCallbackDispatcher | None,
    ) -> CallbackRouter | None:
        if not self.called_operations:
            return None
        from artisan.execution.callback_router import (
            CallbackRouter,
            IsolatedLocalCallbackDispatcher,
        )

        prepared_map = {item.contract.key: item for item in self.called_operations}
        in_process_keys = {
            item.contract.key
            for item in self.called_operations
            if isinstance(item, InProcessCalledOperation)
        }
        in_process_targets = {
            item.contract.key: item
            for item in assignment.plan.called_operations
            if item.contract.key in in_process_keys
        }
        parent_artifacts: dict[str, Artifact] = {}
        for artifact in inventory:
            if artifact.artifact_id is not None:
                parent_artifacts.setdefault(artifact.artifact_id, artifact)
        dispatcher = isolated_dispatcher
        if dispatcher is None:
            local_isolated = {
                item.contract.key: item
                for item in self.called_operations
                if isinstance(item, IsolatedLocalCalledOperation)
            }
            if local_isolated:
                dispatcher = IsolatedLocalCallbackDispatcher(
                    callees=local_isolated,
                    worker_profile=self.worker_profile,
                    runtime_env=runtime_env,
                    sensitive_values=self.diagnostic_sensitive_values,
                )
        local_sw = (
            LocalSoftware(
                self.cache_root,
                self.pixi,
                self.system_env,
                runtime_env,
                public_runtime_env,
            )
            if self.cache_root is not None
            else None
        )
        return CallbackRouter(
            prepared=prepared_map,
            in_process_targets=in_process_targets,
            worker_target=self.worker,
            pixi=self.pixi,
            system_env=self.system_env,
            runtime_env=runtime_env,
            public_runtime_env=public_runtime_env,
            working_root=working_root,
            command_witness=self.command_witness,
            native_gpu=self.native_gpu,
            local_software=local_sw,
            external_files=self.external_files,
            sensitive_values=self.diagnostic_sensitive_values,
            step_number=assignment.step_number,
            parent_artifacts=parent_artifacts,
            isolated_dispatcher=dispatcher,
        )

    def adapter(
        self,
        operation: OperationDefinition,
        path: tuple[str, ...],
        *,
        runtime_env: Mapping[str, str],
        public_runtime_env: tuple[str, ...] = (),
        input_files: tuple[Path, ...] = (),
        external_files: tuple[PreparedExternalFiles, ...] = (),
        step_number: int | None = None,
        callback_router: CallbackRouter | None = None,
    ) -> PreparedExecuteRouter:
        """Route one operation and bind Process-1 callbacks when configured."""
        del step_number
        target: (
            PreparedNativeEnvironment
            | PreparedOCIEnvironment
            | PreparedSIFEnvironment
            | ObservedWorker
        ) = self.worker
        if operation.is_command_op():
            matches = [item.target for item in self.tools if item.call_path == path]
            if not matches:
                msg = "Command has no admitted prepared target"
                raise ValueError(msg)
            target = matches[0]
        if not isinstance(target, (PreparedNativeEnvironment, ObservedWorker)):
            if self.called_operations:
                msg = "Configured callbacks require native parent commands"
                raise ValueError(msg)
            runtime = self.container_runtime
            if runtime is None:
                msg = "Prepared container tools require a container runtime"
                raise ValueError(msg)
            return PreparedExecuteRouter(
                None,
                pixi=self.pixi,
                system_env=self.system_env,
                runtime_env=runtime_env,
                public_runtime_env=public_runtime_env,
                sensitive_values=self.diagnostic_sensitive_values,
                gpu=self.native_gpu,
                command_environment=lambda sandbox,
                witness: PreparedContainerCommandEnvironment(
                    target,
                    runtime,
                    sandbox,
                    runtime_env,
                    input_files,
                    witness,
                    external_files,
                    public_runtime_env,
                ),
                witness=self.command_witness,
            )
        local = (
            LocalSoftware(
                self.cache_root,
                self.pixi,
                self.system_env,
                runtime_env,
                public_runtime_env,
            )
            if self.cache_root is not None
            else None
        )
        return native_router(
            target,
            pixi=self.pixi,
            system_env=self.system_env,
            runtime_env=runtime_env,
            public_runtime_env=public_runtime_env,
            witness=self.command_witness,
            sensitive_values=self.diagnostic_sensitive_values,
            gpu=self.native_gpu,
            local_software=local,
            callback_router=callback_router,
        )


def qualify_local_worker(
    target: PreparedNativeEnvironment,
    *,
    pixi: Path,
    system_env: Path,
) -> PreparedNativeEnvironment:
    """Capture all installed package metadata once for the prepared worker."""
    LocalLauncherIdentity.capture(pixi, system_env)
    verify_native_environment(target)
    program = (
        "import sys; "
        "from pathlib import Path; "
        "from artisan.execution.runtime_compatibility import capture_runtime_compatibility; "
        "Path(sys.argv[1]).write_text(capture_runtime_compatibility().model_dump_json())"
    )
    with Executor() as executor, executor.invocation() as paths:
        if paths.sandbox is None or paths.postprocess is None:
            msg = "Worker qualification requires sandbox and postprocess directories"
            raise RuntimeError(msg)
        environment = PreparedCommandEnvironment(
            target, pixi, system_env, Path(paths.sandbox)
        )
        measured = Path(paths.postprocess) / "runtime.json"
        run_command(environment, ["python", "-I", "-c", program, str(measured)])
        compatibility = RuntimeCompatibility.model_validate_json(measured.read_bytes())
    return target.model_copy(update={"compatibility": compatibility})


def bind_local_worker(
    worker: PreparedNativeEnvironment | ObservedWorker,
    *,
    pixi: Path,
    system_env: Path,
    native_gpu: NativeGPUAllocation | None = None,
    application_modules: tuple[str, ...] = (),
) -> PreparedLocalBindings:
    """Bind a measured worker without a creator plan or command-only targets."""
    bindings = PreparedLocalBindings(
        worker=worker,
        tools=(),
        pixi=pixi,
        system_env=system_env,
        launcher=LocalLauncherIdentity.capture(pixi, system_env)
        if isinstance(worker, PreparedNativeEnvironment)
        else None,
        native_gpu=native_gpu,
        application_modules=application_modules,
    )
    bindings.verify_worker()
    return bindings


def _bind_isolated_local_callee(
    classified: ClassifiedCalledOperation,
    *,
    cache_root: Path,
    pixi: Path,
    system_env: Path,
    worker_environment: Environment | None,
    tool_backend: Literal["pixi", "docker", "apptainer"],
    docker: DockerRuntime | None,
    apptainer: ApptainerRuntime | None,
    application_modules: tuple[str, ...],
    external_files: Mapping[str, PreparedExternalFiles],
    worker_code_roots: tuple[type, ...],
) -> IsolatedLocalCalledOperation:
    from artisan.execution.environments.worker_qualification import (
        controller_definition_sources,
        lookup_worker_qualification,
    )

    captured = classified.captured
    definitions = callee_definitions(captured)
    callee_worker: PreparedNativeEnvironment | ObservedWorker
    if worker_environment is None:
        callee_names, _ = observed_definition_sources(
            definitions,
            worker_code_roots,
            application_modules=application_modules,
        )
        callee_worker = qualify_observed_worker(callee_names)
    else:
        base_worker = lookup_native_environment(
            worker_environment, cache_root=cache_root
        )
        callee_names, _ = controller_definition_sources(
            definitions,
            worker_code_roots,
            worker_environment,
            base_worker,
            application_modules=application_modules,
        )
        callee_worker = lookup_worker_qualification(base_worker, callee_names)

    callee_resolved: dict[
        Environment,
        PreparedNativeEnvironment
        | PreparedOCIEnvironment
        | PreparedSIFEnvironment
        | ObservedWorker,
    ] = {}
    if tool_backend == "pixi" and worker_environment is not None:
        callee_resolved[worker_environment] = callee_worker

    if captured.compiled_plan is not None:
        callee_selections = sorted(
            select_tool_environments(captured.compiled_plan),
            key=lambda item: item.call_path,
        )
    elif captured.contract.execution.mode != "native":
        callee_selections = [
            ToolEnvironmentSelection(
                call_path=(),
                mode=cast(
                    "Literal['command', 'python_adapter']",
                    captured.contract.execution.mode,
                ),
                declaration=captured.environment,
            )
        ]
    else:
        callee_selections = []

    for selection in callee_selections:
        declaration = selection.declaration
        if declaration is not None and declaration not in callee_resolved:
            callee_resolved[declaration] = _lookup_tool(
                declaration, cache_root, tool_backend, docker, apptainer
            )
    callee_tools = tuple(
        PreparedToolBinding(
            selection.call_path,
            callee_worker
            if selection.declaration is None
            else callee_resolved[selection.declaration],
        )
        for selection in callee_selections
    )
    callee_has_containers = any(
        not isinstance(tool.target, (PreparedNativeEnvironment, ObservedWorker))
        for tool in callee_tools
    )
    callee_gpu = capture_native_gpu(classified.callee_resources.gpus)
    callee_runtime = (
        (docker if tool_backend == "docker" else apptainer)
        if callee_has_containers
        else None
    )
    if callee_runtime is not None and callee_gpu is not None:
        selected_devices = (
            callee_gpu.devices
            if callee_runtime.gpu_devices is None
            else resolve_container_gpu_devices(callee_runtime.gpu_devices)
        )
        if not set(selected_devices) <= set(callee_gpu.devices):
            msg = "Container tools cannot expand the native GPU allocation"
            raise ValueError(msg)
        callee_runtime = replace(callee_runtime, gpu_devices=selected_devices)

    callee_bindings = PreparedLocalBindings(
        worker=callee_worker,
        tools=callee_tools,
        pixi=pixi,
        system_env=system_env,
        launcher=(
            LocalLauncherIdentity.capture(pixi, system_env)
            if isinstance(callee_worker, PreparedNativeEnvironment)
            or any(
                isinstance(tool.target, PreparedNativeEnvironment)
                for tool in callee_tools
            )
            else None
        ),
        container_runtime=callee_runtime,
        container_launcher=(
            callee_runtime.identity() if callee_runtime is not None else None
        ),
        gpu_driver=(
            capture_gpu_driver(callee_runtime.gpu_devices)
            if callee_runtime is not None
            else None
        ),
        command_witness=(lookup_command_witness(cache_root) if callee_tools else None),
        native_gpu=callee_gpu,
        application_modules=application_modules,
        cache_root=cache_root,
        external_files=external_files,
        called_operations=(),
    )
    if captured.compiled_plan is not None:
        callee_bindings.verify(captured.compiled_plan)
    else:
        callee_bindings._verify_payloads()
    sealed = seal_callee_payload(
        captured,
        callee_bindings,
        compatibility=callee_bindings.compatibility,
        application_modules=application_modules,
    )
    return IsolatedLocalCalledOperation(
        contract=captured.contract,
        callee_software_digest=callee_bindings.software_digest,
        callee_payload=sealed,
    )


def bind_local_software(
    plan: CompiledPlan,
    worker: PreparedNativeEnvironment | ObservedWorker,
    *,
    cache_root: Path,
    pixi: Path,
    system_env: Path,
    worker_environment: Environment | None = None,
    tool_backend: Literal["pixi", "docker", "apptainer"] = "pixi",
    docker: DockerRuntime | None = None,
    apptainer: ApptainerRuntime | None = None,
    native_gpu: NativeGPUAllocation | None = None,
    application_modules: tuple[str, ...] = (),
    external_files: Mapping[str, PreparedExternalFiles] | None = None,
    parent_resources: RunnerResources | None = None,
    worker_code_roots: tuple[type, ...] = (OperationDefinition,),
) -> PreparedLocalBindings:
    """Resolve the complete selected command software before cache or dispatch."""
    resolved: dict[
        Environment,
        PreparedNativeEnvironment
        | PreparedOCIEnvironment
        | PreparedSIFEnvironment
        | ObservedWorker,
    ] = {}
    if tool_backend == "pixi" and worker_environment is not None:
        resolved[worker_environment] = worker
    selections = sorted(select_tool_environments(plan), key=lambda item: item.call_path)
    if (
        plan.called_operations
        and tool_backend != "pixi"
        and any(selection.declaration is not None for selection in selections)
    ):
        msg = "Configured callbacks require native parent commands"
        raise ValueError(msg)
    for selection in selections:
        declaration = selection.declaration
        if declaration is not None and declaration not in resolved:
            resolved[declaration] = _lookup_tool(
                declaration, cache_root, tool_backend, docker, apptainer
            )

    effective_parent_resources = parent_resources or RunnerResources.model_validate(
        {"gpus": len(native_gpu.devices) if native_gpu is not None else 0}
    )
    classified = classify_called_operations(
        plan,
        worker_environment,
        parent_resources=effective_parent_resources,
    )
    frozen_external = freeze_external_files(external_files)
    called_items: list[PreparedCalledOperation] = []
    for item in classified:
        if item.route == "in_process":
            called_items.append(
                InProcessCalledOperation(contract=item.captured.contract)
            )
        else:
            called_items.append(
                _bind_isolated_local_callee(
                    item,
                    cache_root=cache_root,
                    pixi=pixi,
                    system_env=system_env,
                    worker_environment=worker_environment,
                    tool_backend=tool_backend,
                    docker=docker,
                    apptainer=apptainer,
                    application_modules=application_modules,
                    external_files=frozen_external,
                    worker_code_roots=worker_code_roots,
                )
            )
    called = tuple(called_items)
    tools = tuple(
        PreparedToolBinding(
            selection.call_path,
            worker
            if selection.declaration is None
            else resolved[selection.declaration],
        )
        for selection in selections
    )
    has_containers = any(
        not isinstance(tool.target, (PreparedNativeEnvironment, ObservedWorker))
        for tool in tools
    )
    runtime = (
        (docker if tool_backend == "docker" else apptainer) if has_containers else None
    )
    if runtime is not None and native_gpu is not None:
        selected = (
            native_gpu.devices
            if runtime.gpu_devices is None
            else resolve_container_gpu_devices(runtime.gpu_devices)
        )
        if not set(selected) <= set(native_gpu.devices):
            msg = "Container tools cannot expand the native GPU allocation"
            raise ValueError(msg)
        runtime = replace(runtime, gpu_devices=selected)
    has_commands = bool(tools) or any(
        contract_has_commands(item.contract)
        for item in called
        if isinstance(item, InProcessCalledOperation)
    )
    bindings = PreparedLocalBindings(
        worker,
        tools,
        pixi,
        system_env,
        LocalLauncherIdentity.capture(pixi, system_env)
        if isinstance(worker, PreparedNativeEnvironment)
        or any(isinstance(tool.target, PreparedNativeEnvironment) for tool in tools)
        else None,
        runtime,
        runtime.identity() if runtime is not None else None,
        capture_gpu_driver(runtime.gpu_devices) if runtime is not None else None,
        lookup_command_witness(cache_root) if has_commands else None,
        native_gpu,
        application_modules,
        cache_root,
        frozen_external,
        called,
        effective_parent_resources.time_limit_seconds,
    )
    bindings.verify(plan)
    return bindings


def _lookup_tool(
    declaration: Environment,
    cache_root: Path,
    backend: str,
    docker: DockerRuntime | None,
    apptainer: ApptainerRuntime | None,
) -> PreparedNativeEnvironment | PreparedOCIEnvironment | PreparedSIFEnvironment:
    if backend == "pixi":
        return lookup_native_environment(declaration, cache_root=cache_root)
    if backend == "docker" and docker is not None:
        return lookup_oci_environment(declaration, cache_root=cache_root, docker=docker)
    if backend == "apptainer" and apptainer is not None:
        return lookup_sif_source_environment(
            declaration, cache_root=cache_root, apptainer=apptainer
        )
    msg = "Selected tool backend requires its explicit qualified local launcher"
    raise ValueError(msg)


def container_input_files(artifacts: Sequence[Artifact]) -> tuple[Path, ...]:
    """Validate the already selected local carrier inventory for container binds."""
    files = set()
    for artifact in artifacts:
        if artifact.EXTERNALLY_BACKED:
            locator = cast(str, artifact._managed_location)
            path = Path(locator)
            if not path.is_absolute() or not path.is_file() or path.resolve() != path:
                msg = "Container input carriers require admitted local regular files"
                raise ValueError(msg)
            files.add(path)
    return tuple(sorted(files))


def container_external_files(
    artifacts: Sequence[Artifact],
    configured: Mapping[str, PreparedExternalFiles],
) -> tuple[PreparedExternalFiles, ...]:
    """Select only admitted external roots, including captured context inputs."""
    roots: dict[Path, PreparedExternalFiles] = {}
    for artifact in artifacts:
        if not artifact.EXTERNAL_REFERENCE:
            continue
        artifact.finalize()
        if artifact.artifact_id is None:
            msg = "External artifact must be finalized before container binding"
            raise ValueError(msg)
        prepared = configured.get(artifact.artifact_id)
        if (
            prepared is None
            or prepared.descriptor != artifact.external_descriptor()
            or prepared.root != artifact.external_root
        ):
            msg = "Container external access differs from the admitted artifact binding"
            raise ValueError(msg)
        previous = roots.setdefault(prepared.root, prepared)
        if previous != prepared:
            msg = "One external root has conflicting prepared descriptors"
            raise ValueError(msg)
    return tuple(roots[root] for root in sorted(roots))


def _command_paths(
    plan: CompiledPlan, path: tuple[str, ...] = ()
) -> set[tuple[str, ...]]:
    if plan.recipe.execution.mode in {"command", "python_adapter"}:
        return {path}
    return {
        nested
        for call in plan.calls
        for nested in _command_paths(call.plan, (*path, call.name))
    }
