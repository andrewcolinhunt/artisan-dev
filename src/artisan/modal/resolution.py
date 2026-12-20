"""Resolve canonical image requirements without installing or contacting workers."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import Literal, cast

from artisan.execution.environments.requirements import ToolEnvironmentSelection
from artisan.modal.bindings import (
    PIXI,
    ModalFunctionRuntime,
    PreparedModalImage,
    RemoteModalCalledOperation,
)
from artisan.modal.gpu_types import validate_modal_gpu_type
from artisan.modal.image_store import ImageSelection
from artisan.modal.software import ModalSoftware
from artisan.modal.volumes import ModalVolumeMount
from artisan.orchestration.runner_api import (
    ClassifiedCalledOperation,
    CompiledPlan,
    Environment,
    ExternalCalledOperation,
    InProcessCalledOperation,
    PreparedCalledOperation,
    PreparedExternalFiles,
    PreparedLocalBindings,
    PreparedNativeEnvironment,
    PreparedToolBinding,
    RunnerResources,
    RuntimeCompatibility,
    callee_definitions,
    classify_called_operations,
    contract_has_commands,
    controller_definition_sources,
    controller_worker_sources,
    observed_controller_sources,
    observed_definition_sources,
    overlay_package_versions,
    seal_callee_payload,
    select_runtime_compatibility,
    select_tool_environments,
    verify_runtime_compatibility,
)


def validate_modal_plan(
    plan: CompiledPlan,
    worker_environment: Environment,
    parent_resources: RunnerResources,
) -> tuple[ClassifiedCalledOperation, ...]:
    """Validate parent and callback routing/resources before any image or SDK work."""
    function_profile("im-pending", parent_resources)
    classified = classify_called_operations(
        plan, worker_environment, parent_resources=parent_resources
    )
    if plan.called_operations:
        parent_foreign = tuple(
            dict.fromkeys(
                selection.declaration
                for selection in select_tool_environments(plan)
                if selection.declaration is not None
                and selection.declaration != worker_environment
            )
        )
        if len(parent_foreign) > 1:
            msg = (
                "Modal steps with called_operations support at most one distinct "
                "foreign parent tool environment"
            )
            raise ValueError(msg)
        for item in classified:
            if item.route != "isolated":
                continue
            if len(item.tool_environments) > 1:
                msg = (
                    f"Modal callback {item.captured.contract.key!r} spans "
                    f"{len(item.tool_environments)} distinct foreign tool environments; "
                    "split it into separate called_operations entries"
                )
                raise ValueError(msg)
            function_profile("im-pending", item.callee_resources)
    return classified


def requirements(
    plan: CompiledPlan,
    providers: tuple[type, ...],
    applications: tuple[str, ...],
    worker_environment: Environment | None = None,
) -> tuple[tuple[str, ...], tuple[Environment, ...]]:
    """Collect parent worker packages and parent-only command environments."""
    names, _ = observed_controller_sources(
        plan,
        providers,
        application_modules=applications,
        worker_environment=worker_environment,
    )
    declarations = [
        selected.declaration
        for selected in select_tool_environments(plan)
        if selected.declaration is not None
        and selected.declaration != worker_environment
    ]
    return names, tuple(dict.fromkeys(declarations))


def callee_requirements(
    item: ClassifiedCalledOperation,
    providers: tuple[type, ...],
    applications: tuple[str, ...],
    worker_environment: Environment | None = None,
) -> tuple[tuple[str, ...], tuple[Environment, ...]]:
    """Collect packages and foreign tool environments for one isolated callee."""
    names, _ = observed_definition_sources(
        callee_definitions(item.captured),
        providers,
        application_modules=applications,
        worker_environment=worker_environment,
    )
    return names, item.tool_environments


def function_profile(
    image_id: str,
    resources: RunnerResources,
    *,
    volumes: tuple[ModalVolumeMount, ...] = (),
) -> ModalFunctionRuntime:
    """Translate explicit portable resources without choosing an accelerator fallback."""
    unknown = sorted(set(resources.extra) - {"gpu_type"})
    if unknown:
        keys = ", ".join(repr(key) for key in unknown)
        message = (
            "Modal accepts only the gpu_type provider resource option; "
            f"unsupported keys: {keys}"
        )
        raise ValueError(message)
    gpu_type = resources.extra.get("gpu_type", "")
    if not isinstance(gpu_type, str):
        message = (
            "Modal gpu_type must be a single canonical string, "
            f"got {type(gpu_type).__name__}"
        )
        raise ValueError(message)
    if resources.gpus > 0:
        gpu_type = validate_modal_gpu_type(gpu_type)
    elif gpu_type:
        message = (
            f"Modal gpu_type {gpu_type!r} cannot be set when gpus=0; "
            "omit gpu_type or set gpus >= 1"
        )
        raise ValueError(message)
    hours, minutes, seconds = (int(value) for value in resources.time_limit.split(":"))
    return ModalFunctionRuntime(
        image_id=image_id,
        milli_cpu=resources.cpus * 1000,
        memory_mb=resources.memory_gb * 1024,
        gpu_count=resources.gpus,
        gpu_type=gpu_type,
        max_inputs=1,
        timeout_seconds=hours * 3600 + minutes * 60 + seconds,
        volumes=volumes,
    )


def controller_compatibility(
    plan: CompiledPlan,
    providers: tuple[type, ...],
    worker: Environment,
    image: PreparedModalImage,
    applications: tuple[str, ...],
) -> RuntimeCompatibility:
    """Select compatible controller packages from the prepared worker coverage."""
    names, _sources = controller_worker_sources(
        plan,
        providers,
        worker,
        image.startup.worker,
        application_modules=applications,
    )
    compatibility = image.startup.worker.compatibility
    if compatibility is None:
        msg = "Prepared Modal image worker lacks runtime compatibility metadata"
        raise ValueError(msg)
    selected = select_runtime_compatibility(compatibility, names)
    overlay_packages = overlay_package_versions(image.startup.worker)
    if overlay_packages:
        verify_runtime_compatibility(selected, overlay_packages=overlay_packages)
    else:
        verify_runtime_compatibility(selected)
    return selected


def callee_controller_compatibility(
    item: ClassifiedCalledOperation,
    providers: tuple[type, ...],
    worker: Environment,
    image: PreparedModalImage,
    applications: tuple[str, ...],
) -> RuntimeCompatibility:
    """Select compatible controller packages strictly for one isolated callee."""
    names, _sources = controller_definition_sources(
        callee_definitions(item.captured),
        providers,
        worker,
        image.startup.worker,
        application_modules=applications,
    )
    compatibility = image.startup.worker.compatibility
    if compatibility is None:
        msg = "Prepared Modal image worker lacks runtime compatibility metadata"
        raise ValueError(msg)
    selected = select_runtime_compatibility(compatibility, names)
    overlay_packages = overlay_package_versions(image.startup.worker)
    if overlay_packages:
        verify_runtime_compatibility(selected, overlay_packages=overlay_packages)
    else:
        verify_runtime_compatibility(selected)
    return selected


def _select_environment_target(
    declaration: Environment,
    selected: ImageSelection,
    worker: PreparedNativeEnvironment,
) -> PreparedNativeEnvironment:
    target = selected.targets[declaration]
    return worker if target.digest == worker.digest else target


def bind_remote_callee(
    item: ClassifiedCalledOperation,
    *,
    app_name: str,
    selected: ImageSelection,
    compatibility: RuntimeCompatibility,
    profile: ModalFunctionRuntime,
    applications: tuple[str, ...],
    external_files: Mapping[str, PreparedExternalFiles] | None = None,
    environment_name: str | None = None,
    max_containers: int | None = None,
) -> RemoteModalCalledOperation:
    """Bind and seal one isolated callee for its standalone Modal callback app."""
    image = selected.image
    worker = image.startup.worker.model_copy(update={"compatibility": compatibility})
    captured = item.captured
    if captured.compiled_plan is not None:
        callee_selections = sorted(
            select_tool_environments(captured.compiled_plan),
            key=lambda s: s.call_path,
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

    tools = tuple(
        PreparedToolBinding(
            selection.call_path,
            worker
            if selection.declaration is None
            else _select_environment_target(selection.declaration, selected, worker),
        )
        for selection in callee_selections
    )
    has_commands = bool(tools)
    witness = image.startup.layout.witness if has_commands else None
    if has_commands and witness is None:
        msg = "Modal callback commands require a measured command witness in the image"
        raise ValueError(msg)
    callee_bindings = PreparedLocalBindings(
        worker=worker,
        tools=tools,
        called_operations=(),
        pixi=PIXI,
        system_env=Path("/usr/bin/env"),
        launcher=image.startup.launcher,
        command_witness=witness,
        application_modules=applications,
        external_files=external_files or {},
    )
    sealed = seal_callee_payload(
        captured,
        callee_bindings,
        compatibility=compatibility,
        application_modules=applications,
    )
    return RemoteModalCalledOperation(
        contract=captured.contract,
        app_name=app_name,
        cls_name="CallbackWorker",
        method_name="callback",
        environment_name=environment_name,
        max_containers=max_containers,
        image_digest=image.digest,
        base_image=image.base_image,
        builder_version=image.builder_version,
        function=profile,
        runtime=image.startup.runtime,
        callee_software_digest=callee_bindings.scientific_software_digest(),
        callee_payload=sealed,
    )


def bind_software(
    plan: CompiledPlan,
    selected: ImageSelection,
    compatibility: RuntimeCompatibility,
    resources: RunnerResources,
    applications: tuple[str, ...],
    *,
    external_files: Mapping[str, PreparedExternalFiles] | None = None,
    volumes: tuple[ModalVolumeMount, ...] = (),
    remote_callees: tuple[RemoteModalCalledOperation, ...] = (),
) -> ModalSoftware:
    """Bind parent call paths and in-process/remote callback markers."""
    image = selected.image
    worker = image.startup.worker.model_copy(update={"compatibility": compatibility})
    tools = tuple(
        PreparedToolBinding(
            selection.call_path,
            worker
            if selection.declaration is None
            else _select_environment_target(selection.declaration, selected, worker),
        )
        for selection in select_tool_environments(plan)
    )
    remote_by_key = {item.contract.key: item for item in remote_callees}
    called_operations: list[PreparedCalledOperation] = []
    for contract in plan.recipe.called_operations:
        remote = remote_by_key.get(contract.key)
        if remote is not None:
            called_operations.append(
                ExternalCalledOperation(
                    contract=contract,
                    callee_software_digest=remote.callee_software_digest,
                )
            )
        else:
            called_operations.append(InProcessCalledOperation(contract=contract))
    has_commands = bool(tools) or any(
        contract_has_commands(item.contract)
        for item in called_operations
        if isinstance(item, InProcessCalledOperation)
    )
    local = PreparedLocalBindings(
        worker=worker,
        tools=tools,
        called_operations=tuple(called_operations),
        pixi=PIXI,
        system_env=Path("/usr/bin/env"),
        launcher=image.startup.launcher,
        command_witness=image.startup.layout.witness if has_commands else None,
        application_modules=applications,
        external_files=external_files or {},
    )
    return ModalSoftware(
        image=image,
        local=local,
        function=function_profile(image.image_id, resources, volumes=volumes),
        remote_callees=remote_callees,
    )
