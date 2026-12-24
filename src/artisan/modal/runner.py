"""Explicitly prepared full-assignment Modal workers with no run-time provisioning."""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType
from typing import Any, ClassVar, Literal, cast

from artisan.execution import CalledOperation
from artisan.execution.local_software import configured_cache_root
from artisan.modal.bindings import (
    ModalFunctionRuntime,
    PreparedModalImage,
    RemoteModalCalledOperation,
)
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
    ClassifiedCalledOperation,
    CompiledPlan,
    Definition,
    Environment,
    Parameters,
    PreparedExternalFiles,
    RunnerResources,
    compile_definition,
    freeze_external_files,
    merge_runner_resources,
)
from artisan.registry import bootstrap_applications

_STARTUP_TIMEOUT_SECONDS = 300
_CALLBACK_SCALEDOWN_WINDOW_SECONDS = 60
_IMAGE_ID_TAG = "artisan_image_id"
_APP_NAME_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}")
_APP_ID_PATTERN = re.compile(r"ap-[A-Za-z0-9]{22}")
_ENV_NAME_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{1,63}")


def _validate_app_name(value: object, *, label: str) -> str:
    if (
        not isinstance(value, str)
        or _APP_NAME_PATTERN.fullmatch(value) is None
        or _APP_ID_PATTERN.fullmatch(value) is not None
    ):
        message = (
            f"{label} must contain 1-64 portable characters and not resemble an app ID"
        )
        raise ValueError(message)
    return value


def _validate_environment_name(value: object) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or _ENV_NAME_PATTERN.fullmatch(value) is None:
        message = (
            "Modal environment_name must contain 2-64 portable characters "
            "starting with an alphanumeric character"
        )
        raise ValueError(message)
    return value


def _freeze_callback_app_names(
    values: object,
) -> Mapping[str, str]:
    if not isinstance(values, Mapping):
        message = (
            "Modal callback_app_names must be a mapping from callee key to app name"
        )
        raise TypeError(message)
    frozen: dict[str, str] = {}
    for key, value in sorted(values.items()):
        if not isinstance(key, str) or not key:
            message = "Modal callback_app_names keys must be non-empty strings"
            raise ValueError(message)
        frozen[key] = _validate_app_name(
            value, label=f"Modal callback application name for {key!r}"
        )
    return MappingProxyType(frozen)


def _validate_max_containers(value: object, *, label: str) -> int | None:
    if value is None:
        return None
    if type(value) is not int or value < 1:
        message = f"{label} must be None or a positive integer"
        raise ValueError(message)
    return value


def _freeze_callback_max_containers(
    values: object,
) -> Mapping[str, int | None]:
    if not isinstance(values, Mapping):
        message = (
            "Modal callback_max_containers must be a mapping from callee key "
            "to None or a positive integer"
        )
        raise TypeError(message)
    frozen: dict[str, int | None] = {}
    for key, value in sorted(values.items()):
        if not isinstance(key, str) or not key:
            message = "Modal callback_max_containers keys must be non-empty strings"
            raise ValueError(message)
        frozen[key] = _validate_max_containers(
            value, label=f"Modal callback_max_containers for {key!r}"
        )
    return MappingProxyType(frozen)


def _fallback_callback_app_name(parent_app_name: str, key: str) -> str:
    sanitized = re.sub(r"[^A-Za-z0-9._-]+", "-", key).strip("-") or "callee"
    candidate = f"{parent_app_name}-cb-{sanitized}"
    if len(candidate) > 64:
        message = (
            f"Derived Modal callback app name {candidate!r} for {key!r} exceeds "
            "Modal's 64-character limit; pass an explicit entry in callback_app_names"
        )
        raise ValueError(message)
    return _validate_app_name(
        candidate, label=f"Derived Modal callback application name for {key!r}"
    )


@dataclass(frozen=True)
class ModalRunner:
    """Declare an explicit canonical worker and optional provider placement.

    Construction does no observation or provisioning. Explicit preparation builds
    layered images and deploys fixed-name Modal Cls apps (``AssignmentWorker``
    and ``CallbackWorker``) in the configured Modal environment. Resolution
    verifies local image bindings and deployed app tags without provisioning;
    launch binds call-time resources via ``Cls.with_options()`` and invokes one
    Modal call per unit over an ephemeral transfer volume.
    """

    environment: Environment
    app_name: str
    cache_root: Path = field(
        default_factory=lambda: (
            configured_cache_root() or Path.home() / ".cache/artisan/environments"
        )
    )
    base_image: str = BASE_IMAGE
    volumes: tuple[ModalVolumeBinding, ...] = ()
    external_files: Mapping[str, PreparedExternalFiles] = field(default_factory=dict)
    environment_name: str | None = None
    callback_app_names: Mapping[str, str] = field(default_factory=dict)
    max_containers: int | None = None
    callback_max_containers: Mapping[str, int | None] = field(default_factory=dict)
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
        _validate_app_name(self.app_name, label="Modal application name")
        _validate_environment_name(self.environment_name)
        object.__setattr__(
            self,
            "callback_app_names",
            _freeze_callback_app_names(self.callback_app_names),
        )
        _validate_max_containers(self.max_containers, label="Modal max_containers")
        object.__setattr__(
            self,
            "callback_max_containers",
            _freeze_callback_max_containers(self.callback_max_containers),
        )

    def _providers(self) -> tuple[type, ...]:
        import modal

        _require_sdk()
        return type(self), modal.Cls, modal.Function

    def _resolve_callback_app_names(
        self, classified: tuple[ClassifiedCalledOperation, ...]
    ) -> dict[str, str]:
        isolated_keys = {
            item.captured.contract.key
            for item in classified
            if item.route == "isolated"
        }
        in_process_keys = {
            item.captured.contract.key
            for item in classified
            if item.route != "isolated"
        }
        configured = set(self.callback_app_names)
        in_process_configured = sorted(configured & in_process_keys)
        if in_process_configured:
            keys = ", ".join(repr(key) for key in in_process_configured)
            message = (
                "Modal callback_app_names targets in-process called_operations "
                f"that do not use remote callback apps: {keys}"
            )
            raise ValueError(message)
        unknown = sorted(configured - isolated_keys)
        if unknown:
            keys = ", ".join(repr(key) for key in unknown)
            message = (
                "Modal callback_app_names contains keys that do not match any "
                f"isolated called_operations entry: {keys}"
            )
            raise ValueError(message)
        resolved: dict[str, str] = {}
        for item in classified:
            if item.route != "isolated":
                continue
            key = item.captured.contract.key
            resolved[key] = (
                self.callback_app_names[key]
                if key in self.callback_app_names
                else _fallback_callback_app_name(self.app_name, key)
            )
        return resolved

    def _resolve_callback_max_containers(
        self, classified: tuple[ClassifiedCalledOperation, ...]
    ) -> dict[str, int | None]:
        isolated_keys = {
            item.captured.contract.key
            for item in classified
            if item.route == "isolated"
        }
        in_process_keys = {
            item.captured.contract.key
            for item in classified
            if item.route != "isolated"
        }
        configured = set(self.callback_max_containers)
        in_process_configured = sorted(configured & in_process_keys)
        if in_process_configured:
            keys = ", ".join(repr(key) for key in in_process_configured)
            message = (
                "Modal callback_max_containers targets in-process called_operations "
                f"that do not use remote callback apps: {keys}"
            )
            raise ValueError(message)
        unknown = sorted(configured - isolated_keys)
        if unknown:
            keys = ", ".join(repr(key) for key in unknown)
            message = (
                "Modal callback_max_containers contains keys that do not match any "
                f"isolated called_operations entry: {keys}"
            )
            raise ValueError(message)
        # Omitted isolated callbacks remain None; parent max_containers is not inherited.
        return {
            item.captured.contract.key: self.callback_max_containers.get(
                item.captured.contract.key
            )
            for item in classified
            if item.route == "isolated"
        }

    def _validate_app_image_collisions(
        self, bindings: Sequence[tuple[str, str]]
    ) -> None:
        seen: dict[tuple[str | None, str], str] = {}
        for target_app_name, image_id in bindings:
            key = (self.environment_name, target_app_name)
            existing = seen.get(key)
            if existing is not None and existing != image_id:
                message = (
                    f"Modal app {target_app_name!r} maps to conflicting images "
                    f"({existing!r} vs {image_id!r}); assign distinct app names "
                    "via callback_app_names"
                )
                raise ValueError(message)
            seen[key] = image_id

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
        callback_apps = self._resolve_callback_app_names(classified)
        self._resolve_callback_max_containers(classified)
        resolve_volume_mounts(self.volumes)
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
                environment_name=self.environment_name,
            )
            controller_compatibility(
                plan, providers, self.environment, image, applications
            )
            publish_image(image, cache_root=self.cache_root)
        else:
            controller_compatibility(
                plan, providers, self.environment, image, applications
            )

        deployments: list[tuple[str, PreparedModalImage]] = [(self.app_name, image)]
        for item in classified:
            if item.route != "isolated":
                continue
            callee_names, callee_tools = callee_requirements(
                item, providers, applications, self.environment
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
                    environment_name=self.environment_name,
                )
                callee_controller_compatibility(
                    item, providers, self.environment, callee_image, applications
                )
                publish_image(callee_image, cache_root=self.cache_root)
            else:
                callee_controller_compatibility(
                    item, providers, self.environment, callee_image, applications
                )
            cb_app_name = callback_apps[item.captured.contract.key]
            deployments.append((cb_app_name, callee_image))

        self._validate_app_image_collisions(
            [
                (target_app, target_image.image_id)
                for target_app, target_image in deployments
            ]
        )

        deployed_apps: set[str] = set()
        for target_app, target_image in deployments:
            if target_app in deployed_apps:
                continue
            deployed_apps.add(target_app)
            status, _ = self._check_deployment(target_app, target_image.image_id)
            if status != "match":
                self._deploy_app(target_app, target_image)

    def _deploy_app(self, app_name: str, image: PreparedModalImage) -> None:
        import modal

        from artisan.modal._cls_workers import AssignmentWorker, CallbackWorker

        _require_sdk()
        app = modal.App(tags={_IMAGE_ID_TAG: image.image_id})
        cls_kwargs: dict[str, Any] = {
            "image": modal.Image.from_id(image.image_id),
            "gpu": None,
            "volumes": {},
            "max_containers": None,
            "retries": 0,
            "startup_timeout": _STARTUP_TIMEOUT_SECONDS,
            "scaledown_window": _CALLBACK_SCALEDOWN_WINDOW_SECONDS,
            "single_use_containers": False,
            "include_source": False,
        }
        app.cls(**cls_kwargs)(AssignmentWorker)
        app.cls(**cls_kwargs)(CallbackWorker)
        app.deploy(name=app_name, environment_name=self.environment_name)

    def _check_deployment(
        self, app_name: str, expected_image_id: str
    ) -> tuple[Literal["match", "missing", "mismatch"], str | None]:
        """Distinguish missing/stale deployments from inaccessible Modal services."""
        import modal

        _require_sdk()
        try:
            modal.Cls.from_name(
                app_name, "AssignmentWorker", environment_name=self.environment_name
            ).hydrate()
            modal.Cls.from_name(
                app_name, "CallbackWorker", environment_name=self.environment_name
            ).hydrate()
            app = modal.App.lookup(
                app_name,
                environment_name=self.environment_name,
                create_if_missing=False,
            )
            tags = app.get_tags()
        except modal.exception.NotFoundError:
            return ("missing", None)
        actual = tags.get(_IMAGE_ID_TAG)
        if actual == expected_image_id:
            return ("match", actual)
        return ("mismatch", actual)

    def _verify_deployment(
        self, app_name: str, expected_image_id: str, *, label: str
    ) -> None:
        status, actual = self._check_deployment(app_name, expected_image_id)
        if status == "missing":
            message = (
                f"{label} {app_name!r} is not prepared; run ModalRunner.prepare() first"
            )
            raise ValueError(message)
        if status == "mismatch":
            message = (
                f"{label} {app_name!r} is deployed with image {actual!r}, "
                f"expected {expected_image_id!r}; re-run ModalRunner.prepare()"
            )
            raise ValueError(message)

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
        callback_apps = self._resolve_callback_app_names(classified)
        callback_caps = self._resolve_callback_max_containers(classified)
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

        isolated_resolved: list[
            tuple[
                ClassifiedCalledOperation,
                str,
                Any,
                Any,
                ModalFunctionRuntime,
            ]
        ] = []
        app_image_bindings: list[tuple[str, str]] = [(self.app_name, image.image_id)]
        for item in classified:
            if item.route != "isolated":
                continue
            callee_names, callee_tools = callee_requirements(
                item, providers, applications, self.environment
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
            cb_app_name = callback_apps[item.captured.contract.key]
            app_image_bindings.append((cb_app_name, callee_image.image_id))
            isolated_resolved.append(
                (item, cb_app_name, callee_selected, callee_compat, callee_profile)
            )

        self._validate_app_image_collisions(app_image_bindings)
        self._verify_deployment(self.app_name, image.image_id, label="Modal app")

        remote_callees: list[RemoteModalCalledOperation] = []
        for (
            item,
            cb_app_name,
            callee_selected,
            callee_compat,
            callee_profile,
        ) in isolated_resolved:
            callee_image = callee_selected.image
            self._verify_deployment(
                cb_app_name,
                callee_image.image_id,
                label=f"Modal callback app for {item.captured.contract.key!r}",
            )
            remote_callees.append(
                bind_remote_callee(
                    item,
                    app_name=cb_app_name,
                    selected=callee_selected,
                    compatibility=callee_compat,
                    profile=callee_profile,
                    applications=applications,
                    external_files=self.external_files,
                    environment_name=self.environment_name,
                    max_containers=callback_caps[item.captured.contract.key],
                )
            )

        return bind_software(
            plan,
            selected,
            compatibility,
            resources,
            applications,
            external_files=self.external_files,
            volumes=profile.volumes,
            remote_callees=tuple(remote_callees),
        )

    def _lookup_cls(
        self,
        app_name: str,
        cls_name: str,
        method_name: str,
        profile: ModalFunctionRuntime,
        *,
        max_containers: int | None,
    ) -> ModalFunction:
        from artisan.modal._cls_workers import bind_worker_cls

        _require_sdk()
        return bind_worker_cls(
            app_name,
            cls_name,
            method_name,
            profile,
            environment_name=self.environment_name,
            max_containers=max_containers,
        )

    def _lookup_profile(
        self,
        profile: ModalFunctionRuntime,
        *,
        max_containers: int | None = None,
    ) -> ModalFunction:
        effective = self.max_containers if max_containers is None else max_containers
        return self._lookup_cls(
            self.app_name,
            "AssignmentWorker",
            "assignment",
            profile,
            max_containers=effective,
        )

    def _lookup_function(self, software: ModalSoftware) -> ModalFunction:
        return self._lookup_profile(software.function)

    def _volume_factory(self) -> AbstractContextManager[Any]:
        import modal

        return modal.Volume.ephemeral(version=2, environment_name=self.environment_name)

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
        return ModalGroupOwner(
            admitted,
            software,
            dispatch,
            function,
            volume_factory=self._volume_factory,
            app_name=self.app_name,
            environment_name=self.environment_name,
        )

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
