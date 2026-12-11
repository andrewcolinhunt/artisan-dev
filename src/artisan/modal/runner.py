"""Explicitly prepared full-assignment Modal workers with no run-time provisioning."""

from __future__ import annotations

import hashlib
import logging
import re
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import ClassVar, cast
from uuid import uuid4

from artisan.execution import CalledOperation
from artisan.modal.bindings import (
    ModalFunctionProfile,
    PreparedModalImage,
    RemoteModalCalledOperation,
)
from artisan.modal.callbacks import invoke_callback
from artisan.modal.gpu import GPUProbe
from artisan.modal.gpu_owner import GPUProbeOwner
from artisan.modal.handles import ModalAssignmentHandle
from artisan.modal.image_store import MissingPreparedImage, lookup_image, publish_image
from artisan.modal.preparation import BASE_IMAGE, _require_sdk, prepare_image
from artisan.modal.resolution import (
    bind_remote_callee,
    bind_software,
    callee_controller_compatibility,
    callee_requirements,
    controller_compatibility,
    function_profile,
    requirements,
    validate_modal_plan,
)
from artisan.modal.software import ModalSoftware
from artisan.modal.submission import validate_dispatch
from artisan.modal.unit_owner import ModalFunction, ModalGroupOwner
from artisan.modal.unit_worker import invoke_unit
from artisan.modal.volumes import (
    ModalVolumeBinding,
    resolve_volume_mounts,
    validate_external_roots,
    validate_volume_bindings,
)
from artisan.orchestration.runner_api import (
    AdmittedAssignment,
    AssignmentDispatch,
    AssignmentHandle,
    AssignmentLaunchError,
    AssignmentSoftware,
    CancellationAcknowledgement,
    CancellationStatus,
    CompiledPlan,
    Definition,
    Environment,
    GPUCompatibilityProfile,
    OwnershipState,
    Parameters,
    PreparedExternalFiles,
    RunnerResources,
    compile_definition,
    freeze_external_files,
    merge_runner_resources,
)
from artisan.registry import bootstrap_applications

_LOGGER = logging.getLogger("artisan.modal.runner")
_STARTUP_TIMEOUT_SECONDS = 300
_CALLBACK_SCALEDOWN_WINDOW_SECONDS = 60


def _deployment_name(
    app_name: str, image: PreparedModalImage, profile: ModalFunctionProfile
) -> str:
    descriptor = image.digest + "\0" + profile.model_dump_json()
    suffix = hashlib.sha256(descriptor.encode()).hexdigest()[:24]
    return f"{app_name}-{suffix}"


def _callback_deployment_name(
    app_name: str, image: PreparedModalImage, profile: ModalFunctionProfile
) -> str:
    descriptor = image.digest + "\0" + profile.model_dump_json()
    suffix = hashlib.sha256(descriptor.encode()).hexdigest()[:20]
    return f"{app_name}-cb-{suffix}"


def _function(app: object, profile: ModalFunctionProfile) -> ModalFunction:
    import modal

    if not isinstance(app, modal.App):
        message = "Expected an explicitly owned Modal application"
        raise TypeError(message)
    return app.function(
        name="assignment",
        image=modal.Image.from_id(profile.image_id),
        cpu=profile.milli_cpu / 1000,
        memory=profile.memory_mb,
        gpu=f"{profile.gpu_type}:{profile.gpu_count}" if profile.gpu_count else None,
        timeout=profile.timeout_seconds,
        startup_timeout=_STARTUP_TIMEOUT_SECONDS,
        max_containers=1,
        retries=0,
        include_source=False,
        volumes={
            str(mount.mount_path): modal.Volume.from_id(mount.volume_id).read_only()
            for mount in profile.mount_inventory()
        },
    )(invoke_unit)


def _callback_function(app: object, profile: ModalFunctionProfile) -> ModalFunction:
    """Register a standalone warm-reusable Modal callback function.

    Omits ``max_inputs`` (which in Modal 1.4.1 forces single-use containers) so
    default concurrency remains 1 while ``scaledown_window=60`` preserves warm
    GPU containers across sequential checkpoints, guarded by ``_lease``.
    """
    import modal

    if not isinstance(app, modal.App):
        message = "Expected an explicitly owned Modal application"
        raise TypeError(message)
    return app.function(
        name="callback",
        image=modal.Image.from_id(profile.image_id),
        cpu=profile.milli_cpu / 1000,
        memory=profile.memory_mb,
        gpu=f"{profile.gpu_type}:{profile.gpu_count}" if profile.gpu_count else None,
        timeout=profile.timeout_seconds,
        startup_timeout=_STARTUP_TIMEOUT_SECONDS,
        scaledown_window=_CALLBACK_SCALEDOWN_WINDOW_SECONDS,
        max_containers=None,
        retries=0,
        include_source=False,
        volumes={
            str(mount.mount_path): modal.Volume.from_id(mount.volume_id).read_only()
            for mount in profile.mount_inventory()
        },
    )(invoke_callback)


@dataclass(frozen=True)
class ModalRunner:
    """Declare an explicit canonical worker and optional provider placement.

    Construction does no observation or provisioning. Explicit preparation builds
    and deploys the assignment entrypoint and any isolated callback endpoints.
    Resolution reads existing evidence; launch invokes one Modal call per unit
    over an ephemeral transfer volume while retaining independent result and
    cancellation handles.
    """

    environment: Environment
    app_name: str
    cache_root: Path = field(
        default_factory=lambda: Path.home() / ".cache/artisan/environments"
    )
    base_image: str = BASE_IMAGE
    volumes: tuple[ModalVolumeBinding, ...] = ()
    external_files: Mapping[str, PreparedExternalFiles] = field(default_factory=dict)
    name: ClassVar[str] = "modal"

    def __post_init__(self) -> None:
        object.__setattr__(self, "volumes", validate_volume_bindings(self.volumes))
        object.__setattr__(
            self, "external_files", freeze_external_files(self.external_files)
        )
        validate_external_roots(
            self.external_files, tuple(item.mount_path for item in self.volumes)
        )
        if not self.cache_root.is_absolute():
            message = "Modal environment cache requires an absolute path"
            raise ValueError(message)
        if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,38}", self.app_name) is None:
            message = "Modal application prefix must contain 1-39 portable characters"
            raise ValueError(message)

    def _providers(self) -> tuple[type, ...]:
        import modal

        _require_sdk()
        return type(self), modal.Function

    def prepare(
        self,
        definition: Definition,
        *,
        params: Parameters = None,
        called_operations: Mapping[str, CalledOperation] | None = None,
        runner_resources: RunnerResources | None = None,
        application_modules: tuple[str, ...] = (),
    ) -> None:
        bootstrap_applications(application_modules, purpose="Modal worker preparation")
        plan = compile_definition(
            definition, params=params, called_operations=called_operations
        )
        self._prepare(
            plan,
            merge_runner_resources(
                plan.instantiate().runner_resources, runner_resources
            ),
            application_modules,
        )

    def _prepare(
        self,
        plan: CompiledPlan,
        resources: RunnerResources,
        applications: tuple[str, ...],
    ) -> None:
        classified = validate_modal_plan(plan, self.environment, resources)
        mounts = resolve_volume_mounts(self.volumes)
        providers = self._providers()

        # Parent box: {worker_env} or {worker_env, parent_tool_env}.
        names, tools = requirements(plan, providers, applications, self.environment)
        try:
            image = lookup_image(
                self.environment,
                tools,
                package_names=names,
                cache_root=self.cache_root,
                base_image=self.base_image,
            ).image
        except MissingPreparedImage:
            image = prepare_image(
                self.environment,
                tools,
                package_names=names,
                cache_root=self.cache_root,
                base_image=self.base_image,
            )
            controller_compatibility(
                plan, providers, self.environment, image, applications
            )
            publish_image(image, cache_root=self.cache_root)
        else:
            controller_compatibility(
                plan, providers, self.environment, image, applications
            )
        profile = function_profile(image.image_id, resources, volumes=mounts)
        if not self._deployment_exists(image, profile):
            import modal

            app = modal.App()
            _function(app, profile)
            app.deploy(name=_deployment_name(self.app_name, image, profile))

        # Independent boxes for each isolated foreign-env callee.
        for item in classified:
            if item.route != "isolated":
                continue
            callee_names, callee_tools = callee_requirements(
                item, providers, applications
            )
            try:
                callee_image = lookup_image(
                    self.environment,
                    callee_tools,
                    package_names=callee_names,
                    cache_root=self.cache_root,
                    base_image=self.base_image,
                ).image
            except MissingPreparedImage:
                callee_image = prepare_image(
                    self.environment,
                    callee_tools,
                    package_names=callee_names,
                    cache_root=self.cache_root,
                    base_image=self.base_image,
                )
                callee_controller_compatibility(
                    item, providers, self.environment, callee_image, applications
                )
                publish_image(callee_image, cache_root=self.cache_root)
            else:
                callee_controller_compatibility(
                    item, providers, self.environment, callee_image, applications
                )
            callee_profile = function_profile(
                callee_image.image_id, item.callee_resources, volumes=mounts
            )
            cb_app_name = _callback_deployment_name(
                self.app_name, callee_image, callee_profile
            )
            if not self._deployment_exists_named(cb_app_name, "callback"):
                import modal

                cb_app = modal.App()
                _callback_function(cb_app, callee_profile)
                cb_app.deploy(name=cb_app_name)

    def _deployment_exists_named(self, app_name: str, function_name: str) -> bool:
        """Distinguish an absent deployment from an inaccessible Modal service."""
        import modal

        try:
            modal.Function.from_name(app_name, function_name).hydrate()
        except modal.exception.NotFoundError:
            return False
        return True

    def _deployment_exists(
        self, image: PreparedModalImage, profile: ModalFunctionProfile
    ) -> bool:
        """Distinguish an absent assignment deployment from an inaccessible service."""
        return self._deployment_exists_named(
            _deployment_name(self.app_name, image, profile), "assignment"
        )

    def resolve(
        self,
        plan: CompiledPlan,
        runner_resources: RunnerResources,
        *,
        application_modules: tuple[str, ...] = (),
    ) -> AssignmentSoftware:
        return self._resolve(plan, runner_resources, application_modules)

    def _resolve(
        self,
        plan: CompiledPlan,
        resources: RunnerResources,
        applications: tuple[str, ...],
    ) -> ModalSoftware:
        classified = validate_modal_plan(plan, self.environment, resources)
        mounts = resolve_volume_mounts(self.volumes)
        providers = self._providers()
        names, tools = requirements(plan, providers, applications, self.environment)
        selected = lookup_image(
            self.environment,
            tools,
            package_names=names,
            cache_root=self.cache_root,
            base_image=self.base_image,
        )
        image = selected.image
        compatibility = controller_compatibility(
            plan, providers, self.environment, image, applications
        )
        profile = function_profile(image.image_id, resources, volumes=mounts)
        if mounts and not self._deployment_exists(image, profile):
            message = "Modal endpoint with the selected volumes is not prepared"
            raise ValueError(message)
        gpu = self._measure_gpu(image, profile)

        remote_callees: list[RemoteModalCalledOperation] = []
        for item in classified:
            if item.route != "isolated":
                continue
            callee_names, callee_tools = callee_requirements(
                item, providers, applications
            )
            callee_selected = lookup_image(
                self.environment,
                callee_tools,
                package_names=callee_names,
                cache_root=self.cache_root,
                base_image=self.base_image,
            )
            callee_image = callee_selected.image
            callee_compat = callee_controller_compatibility(
                item, providers, self.environment, callee_image, applications
            )
            callee_profile = function_profile(
                callee_image.image_id, item.callee_resources, volumes=mounts
            )
            cb_app_name = _callback_deployment_name(
                self.app_name, callee_image, callee_profile
            )
            if not self._deployment_exists_named(cb_app_name, "callback"):
                message = (
                    f"Modal callback endpoint {cb_app_name!r} for "
                    f"{item.captured.contract.key!r} is not prepared"
                )
                raise ValueError(message)
            callee_gpu = self._measure_gpu_for_function(
                self._lookup_named(cb_app_name, "callback"),
                callee_image,
                callee_profile,
            )
            remote_callees.append(
                bind_remote_callee(
                    item,
                    app_name=cb_app_name,
                    selected=callee_selected,
                    compatibility=callee_compat,
                    profile=callee_profile,
                    applications=applications,
                    gpu=callee_gpu,
                    external_files=self.external_files,
                )
            )

        return bind_software(
            plan,
            selected,
            compatibility,
            resources,
            applications,
            gpu,
            external_files=self.external_files,
            volumes=profile.mount_inventory(),
            remote_callees=tuple(remote_callees),
        )

    def _measure_gpu_for_function(
        self,
        function: ModalFunction,
        image: PreparedModalImage,
        profile: ModalFunctionProfile,
    ) -> GPUCompatibilityProfile | None:
        if not profile.gpu_count:
            return None
        compatibility = image.startup.worker.compatibility
        if compatibility is None:
            msg = "Prepared Modal image lacks worker compatibility metadata"
            raise ValueError(msg)
        request = GPUProbe(
            nonce=uuid4(),
            function=profile,
            runtime=image.startup.runtime,
            compatibility=compatibility,
        )
        owner = GPUProbeOwner(function, request)
        # A fresh probe uses the deployed function and may wait for a cold worker.
        deadline = time.monotonic() + min(
            profile.timeout_seconds, _STARTUP_TIMEOUT_SECONDS
        )
        try:
            owner.start()
            measured = owner.result(max(0.0, deadline - time.monotonic()))
            if owner.ownership_state() != OwnershipState.CLOSED:
                message = "GPU measurement owner did not close"
                raise RuntimeError(message)
            host = measured.observed_host()
            gpu_profile = measured.compatibility_profile()
            _LOGGER.info(
                "Modal GPU probe measured host: %s",
                host.model_dump_json(),
                extra={"gpu_host": host, "gpu_profile": gpu_profile},
            )
            return gpu_profile
        except BaseException as error:
            owner.request_close(deadline)
            message = "Modal GPU qualification failed"
            raise AssignmentLaunchError(
                message,
                handles=(),
                worker_owners=(owner,),
                cancellation=CancellationAcknowledgement(
                    CancellationStatus.CONFIRMED
                    if owner.ownership_state() == OwnershipState.CLOSED
                    else CancellationStatus.UNKNOWN
                ),
            ) from error

    def _measure_gpu(
        self,
        image: PreparedModalImage,
        profile: ModalFunctionProfile,
    ) -> GPUCompatibilityProfile | None:
        if not profile.gpu_count:
            return None
        return self._measure_gpu_for_function(
            self._lookup_profile(image, profile), image, profile
        )

    def _lookup_named(self, app_name: str, function_name: str) -> ModalFunction:
        import modal

        _require_sdk()
        return modal.Function.from_name(app_name, function_name)

    def _lookup_profile(
        self, image: PreparedModalImage, profile: ModalFunctionProfile
    ) -> ModalFunction:
        return self._lookup_named(
            _deployment_name(self.app_name, image, profile), "assignment"
        )

    def _lookup_function(self, software: ModalSoftware) -> ModalFunction:
        return self._lookup_profile(software.image, software.function)

    def _owner(
        self,
        admitted: tuple[AdmittedAssignment, ...],
        software: AssignmentSoftware,
        dispatch: AssignmentDispatch,
    ) -> ModalGroupOwner:
        if not isinstance(software, ModalSoftware):
            message = "Modal launch requires exact resolved Modal software"
            raise TypeError(message)
        validate_dispatch(dispatch, software)
        for item in admitted:
            if not isinstance(cast(object, item), AdmittedAssignment):
                message = "Modal launch requires an admitted assignment for every unit"
                raise TypeError(message)
            if (
                item.attempt.software_digest != software.software_digest
                or item.attempt.software_cacheable != software.software_cacheable
            ):
                message = "Modal assignment differs from its admitted software"
                raise ValueError(message)
        function = self._lookup_function(software)
        return ModalGroupOwner(admitted, software, dispatch, function)

    def launch(
        self,
        assignments: Sequence[AdmittedAssignment],
        *,
        software: AssignmentSoftware,
        dispatch: AssignmentDispatch,
    ) -> tuple[AssignmentHandle, ...]:
        if not assignments:
            msg = "Modal launch requires at least one assignment"
            raise ValueError(msg)
        owner = self._owner(tuple(assignments), software, dispatch)
        handles = tuple(
            ModalAssignmentHandle(item.attempt, unit_owner)
            for item, unit_owner in zip(assignments, owner.units, strict=True)
        )
        try:
            owner.start()
        except Exception as error:
            msg = "Modal unit group startup failed"
            raise AssignmentLaunchError(
                msg,
                handles=handles,
                worker_owners=owner.units,
                cancellation=CancellationAcknowledgement(CancellationStatus.UNKNOWN),
            ) from error
        return handles
