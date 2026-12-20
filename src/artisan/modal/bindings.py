"""Closed preparation evidence for independent prefixes in one Modal image."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from typing import Literal, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

from artisan.modal.volumes import ModalVolumeMount, validate_volume_mounts
from artisan.orchestration.runner_api import (
    DerivedWheel,
    EnvironmentSource,
    LocalLauncherIdentity,
    PreparedCalleePayload,
    PreparedCommandWitness,
    PreparedNativeEnvironment,
)
from artisan.schemas.composites.plan import CalledOperationContract

PIXI = Path("/usr/local/bin/artisan-pixi")
BUILDER = Path("/opt/artisan/builder")
LAYOUT_FILE = Path("/opt/artisan/modal-layout.json")


class _ClosedModel(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class ImageEnvironment(_ClosedModel):
    """Canonical source and wheel evidence installed at one fixed image location."""

    source: EnvironmentSource
    wheels: tuple[DerivedWheel, ...] = ()
    is_worker: bool = False

    @property
    def workspace(self) -> Path:
        if self.is_worker:
            return Path("/opt/artisan/worker")
        return Path("/opt/artisan/environments") / self.source.digest

    @property
    def prefix(self) -> Path:
        return self.workspace / ".pixi/envs" / self.source.name


class ImageLayout(_ClosedModel):
    """Build-time layout, with no scientific parameters or call-path authority."""

    worker_source: str = Field(pattern=r"^[0-9a-f]{64}$")
    environments: tuple[ImageEnvironment, ...] = Field(min_length=1)
    pixi_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    worker_entrypoint_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    witness: PreparedCommandWitness | None = None

    @model_validator(mode="after")
    def _validate_selection(self) -> ImageLayout:
        sources = [item.source.digest for item in self.environments]
        if sources != sorted(set(sources)) or self.worker_source not in sources:
            message = "Image layout requires unique sorted sources and its exact worker"
            raise ValueError(message)
        workers = [item for item in self.environments if item.is_worker]
        if len(workers) != 1 or workers[0].source.digest != self.worker_source:
            message = "Image layout requires exactly one worker matching worker_source"
            raise ValueError(message)
        workspaces = [item.workspace for item in self.environments]
        if len(workspaces) != len(set(workspaces)) or any(
            workspace.is_relative_to(BUILDER) or BUILDER.is_relative_to(workspace)
            for workspace in workspaces
        ):
            message = "Image layout workspaces must be unique and disjoint from builder"
            raise ValueError(message)
        return self

    @property
    def worker(self) -> ImageEnvironment:
        return next(
            item
            for item in self.environments
            if item.source.digest == self.worker_source
        )

    def activation_config(self) -> bytes:
        """Encode derived launch inputs without another authored recipe."""
        worker = self.worker
        payload = {
            "workspace": str(worker.workspace),
            "environment": worker.source.name,
            "manifest_name": worker.source.manifest_name,
        }
        return json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()


class ModalRuntimePayload(_ClosedModel):
    """Supported SDK metadata at the platform-owned import location."""

    sdk_version: Literal["1.4.1"]
    mount: Literal["/pkg"] = "/pkg"


class ImageStartup(_ClosedModel):
    """Completed targets and compatibility observed during image preparation."""

    layout: ImageLayout
    targets: tuple[PreparedNativeEnvironment, ...]
    launcher: LocalLauncherIdentity
    runtime: ModalRuntimePayload
    activation_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")

    @model_validator(mode="after")
    def _validate_targets(self) -> ImageStartup:
        if (
            self.activation_sha256
            != hashlib.sha256(self.layout.activation_config()).hexdigest()
        ):
            msg = "Startup activation differs from its canonical layout"
            raise ValueError(msg)
        if len(self.targets) != len(self.layout.environments):
            message = "Startup must measure every selected image environment"
            raise ValueError(message)
        for target, declared in zip(
            self.targets, self.layout.environments, strict=True
        ):
            if (target.source, target.wheels, target.workspace, target.prefix) != (
                declared.source,
                declared.wheels,
                declared.workspace,
                declared.prefix,
            ):
                message = "Startup target differs from its exact image layout"
                raise ValueError(message)
        if self.launcher.pixi_sha256 != self.layout.pixi_sha256:
            message = "Startup Pixi binary differs from its captured build input"
            raise ValueError(message)
        return self

    @property
    def worker(self) -> PreparedNativeEnvironment:
        return next(
            item
            for item in self.targets
            if item.source.digest == self.layout.worker_source
        )


class PreparedModalImage(_ClosedModel):
    """Internal image binding; deployment and scientific call selection are separate."""

    image_id: str = Field(pattern=r"^im-[A-Za-z0-9]+$")
    base_image: str = Field(pattern=r"^.+@sha256:[0-9a-f]{64}$")
    builder_version: Literal["2025.06"] = "2025.06"
    recipe_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    startup: ImageStartup

    @property
    def digest(self) -> str:
        encoded = json.dumps(
            self.model_dump(mode="json"), sort_keys=True, separators=(",", ":")
        ).encode()
        return hashlib.sha256(b"artisan.modal-image\0" + encoded).hexdigest()


class ModalFunctionRuntime(_ClosedModel):
    """Actual SDK-assigned function image, allocation, and volume mount profile."""

    model_config = ConfigDict(
        extra="forbid", frozen=True, revalidate_instances="always"
    )

    image_id: str = Field(pattern=r"^im-[A-Za-z0-9]+$")
    milli_cpu: int = Field(gt=0, strict=True)
    memory_mb: int = Field(gt=0, strict=True)
    gpu_count: int = Field(ge=0, strict=True)
    gpu_type: str
    max_inputs: int = Field(ge=1, le=1, strict=True)
    timeout_seconds: int = Field(gt=0, strict=True)
    volumes: tuple[ModalVolumeMount, ...] = ()

    @model_validator(mode="after")
    def _ordered_mounts(self) -> Self:
        if self.volumes and self.volumes != validate_volume_mounts(self.volumes):
            message = "Modal volume inventory must be canonically ordered"
            raise ValueError(message)
        return self


class RemoteModalCalledOperation(_ClosedModel):
    """Standalone deployed Modal callback class bound to one external callee key."""

    contract: CalledOperationContract
    app_name: str = Field(min_length=1, max_length=64)
    cls_name: Literal["CallbackWorker"] = "CallbackWorker"
    method_name: Literal["callback"] = "callback"
    environment_name: str | None = None
    max_containers: int | None = Field(default=None, ge=1, strict=True)
    image_digest: str = Field(pattern=r"^[0-9a-f]{64}$")
    base_image: str = Field(pattern=r"^.+@sha256:[0-9a-f]{64}$")
    builder_version: Literal["2025.06"] = "2025.06"
    function: ModalFunctionRuntime
    runtime: ModalRuntimePayload
    callee_software_digest: str = Field(pattern=r"^[0-9a-f]{64}$")
    callee_payload: PreparedCalleePayload
