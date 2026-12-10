"""Resolve canonical image requirements without installing or contacting workers."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING

from artisan.composites.base.called_operations import environment_key
from artisan.modal.bindings import (
    PIXI,
    ModalFunctionProfile,
    ModalFunctionRuntime,
    ModalFunctionRuntimeWithVolumes,
    PreparedModalImage,
)
from artisan.modal.gpu_types import validate_modal_gpu_type
from artisan.modal.image_store import ImageSelection
from artisan.modal.software import ModalSoftware
from artisan.modal.volumes import ModalVolumeMount
from artisan.orchestration.runner_api import (
    CompiledPlan,
    Environment,
    GPUCompatibilityProfile,
    PreparedCalledOperation,
    PreparedExternalFiles,
    PreparedLocalBindings,
    PreparedNativeEnvironment,
    PreparedToolBinding,
    RunnerResources,
    RuntimeCompatibility,
    controller_worker_sources,
    observed_controller_sources,
    select_runtime_compatibility,
    select_tool_environments,
    verify_runtime_compatibility,
)

if TYPE_CHECKING:
    from artisan.composites.base.called_operations import CapturedCalledOperation


def requirements(
    plan: CompiledPlan,
    providers: tuple[type, ...],
    applications: tuple[str, ...],
) -> tuple[tuple[str, ...], tuple[Environment, ...]]:
    """Use the trusted collector and compiled command selections as the sole recipe."""
    names, _ = observed_controller_sources(
        plan, providers, application_modules=applications
    )
    declarations = [
        selected.declaration
        for selected in select_tool_environments(plan)
        if selected.declaration is not None
    ]
    declarations.extend(
        item.environment
        for item in plan.called_operations
        if item.environment is not None
    )
    return names, tuple(dict.fromkeys(declarations))


def function_profile(
    image_id: str,
    resources: RunnerResources,
    *,
    volumes: tuple[ModalVolumeMount, ...] = (),
) -> ModalFunctionProfile:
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
    profile = ModalFunctionRuntime(
        image_id=image_id,
        milli_cpu=resources.cpus * 1000,
        memory_mb=resources.memory_gb * 1024,
        gpu_count=resources.gpus,
        gpu_type=gpu_type,
        max_inputs=1,
        timeout_seconds=hours * 3600 + minutes * 60 + seconds,
    )
    if volumes:
        return ModalFunctionRuntimeWithVolumes(**profile.model_dump(), volumes=volumes)
    return profile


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
    assert compatibility is not None
    selected = select_runtime_compatibility(compatibility, names)
    verify_runtime_compatibility(selected)
    return selected


def _select_environment_target(
    declaration: Environment,
    selected: ImageSelection,
    worker: PreparedNativeEnvironment,
) -> PreparedNativeEnvironment:
    target = selected.targets[declaration]
    return worker if target.digest == worker.digest else target


def _bind_called_operation(
    item: CapturedCalledOperation,
    selected: ImageSelection,
    worker: PreparedNativeEnvironment,
) -> PreparedCalledOperation:
    target = (
        None
        if item.environment is None
        else _select_environment_target(item.environment, selected, worker)
    )
    return PreparedCalledOperation(
        contract=item.contract,
        environment_key=environment_key(item.definition, item.environment),
        target=target,
    )


def bind_software(
    plan: CompiledPlan,
    selected: ImageSelection,
    compatibility: RuntimeCompatibility,
    resources: RunnerResources,
    applications: tuple[str, ...],
    gpu: GPUCompatibilityProfile | None = None,
    *,
    external_files: Mapping[str, PreparedExternalFiles] | None = None,
    volumes: tuple[ModalVolumeMount, ...] = (),
) -> ModalSoftware:
    """Bind call paths to already resolved targets without reopening source files."""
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
    called_operations = tuple(
        _bind_called_operation(item, selected, worker)
        for item in plan.called_operations
    )
    has_commands = bool(tools) or any(
        item.contract.execution.mode != "native" for item in called_operations
    )
    local = PreparedLocalBindings(
        worker=worker,
        tools=tools,
        called_operations=called_operations,
        pixi=PIXI,
        system_env=Path("/usr/bin/env"),
        launcher=image.startup.launcher,
        command_witness=image.startup.layout.witness if has_commands else None,
        application_modules=applications,
        external_files=external_files or {},
    )
    return ModalSoftware(
        image, local, function_profile(image.image_id, resources, volumes=volumes), gpu
    )
