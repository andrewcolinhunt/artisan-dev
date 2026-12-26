"""Full admitted Modal software, separate from the SDK's input ownership handle."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Mapping
from dataclasses import dataclass, replace
from pathlib import Path
from typing import ClassVar, Literal

from artisan.modal.bindings import (
    PIXI,
    ModalFunctionRuntime,
    PreparedModalImage,
    RemoteModalCalledOperation,
)
from artisan.modal.callbacks import RemoteModalCallbackDispatcher
from artisan.modal.gpu import capture_worker_gpu
from artisan.modal.runtime import verify_modal_function, verify_modal_runtime
from artisan.modal.volumes import validate_external_roots
from artisan.orchestration.runner_api import (
    Assignment,
    CompiledPlan,
    ExecuteAdapter,
    ExternalAccessMount,
    ExternalCalledOperation,
    InProcessCalledOperation,
    PreparedExternalFiles,
    PreparedLocalBindings,
    PreparedNativeEnvironment,
    RuntimeCompatibility,
    contract_has_commands,
    select_runtime_compatibility,
)
from artisan.schemas.execution.delivery_diagnostics import ExecutionResourcesObservation


@dataclass(frozen=True)
class ModalSoftware:
    """Bind canonical prefixes, actual SDK/image, exact function resources, and remote callees."""

    supports_configured_calls: ClassVar[bool] = True
    image: PreparedModalImage
    local: PreparedLocalBindings
    function: ModalFunctionRuntime
    remote_callees: tuple[RemoteModalCalledOperation, ...] = ()

    def __post_init__(self) -> None:
        validate_external_roots(
            self.local.external_files,
            tuple(mount.mount_path for mount in self.function.volumes),
        )
        if self.function.image_id != self.image.image_id:
            message = "Modal function and prepared image identities differ"
            raise ValueError(message)
        if (
            self.local.worker
            != self.image.startup.worker.model_copy(
                update={"compatibility": self.local.worker.compatibility}
            )
            or self.local.launcher != self.image.startup.launcher
            or self.local.pixi != PIXI
            or self.local.system_env != Path("/usr/bin/env")
            or self.local.container_runtime is not None
        ):
            message = "Modal software differs from its measured native image layout"
            raise ValueError(message)
        if self.local.native_gpu is not None:
            message = "Modal software binds live GPU allocation only inside the worker"
            raise ValueError(message)
        available = self.image.startup.worker.compatibility
        if available is None:
            message = "Prepared Modal image lacks worker compatibility metadata"
            raise ValueError(message)
        if self.local.compatibility != select_runtime_compatibility(
            available,
            tuple(package.name for package in self.local.compatibility.packages),
        ):
            message = "Modal worker compatibility differs from its prepared image"
            raise ValueError(message)
        targets = {
            target.model_copy(update={"compatibility": None})
            for target in self.image.startup.targets
        }
        if any(
            not isinstance(tool.target, PreparedNativeEnvironment)
            or tool.target.model_copy(update={"compatibility": None}) not in targets
            for tool in self.local.tools
        ):
            message = "Modal tool selection is outside the prepared image"
            raise ValueError(message)
        has_commands = bool(self.local.tools) or any(
            contract_has_commands(item.contract)
            for item in self.local.called_operations
            if isinstance(item, InProcessCalledOperation)
        )
        witness = self.image.startup.layout.witness if has_commands else None
        if has_commands and witness is None:
            message = "Modal commands require a measured command witness in the image"
            raise ValueError(message)
        if self.local.command_witness != witness:
            message = "Modal command witness differs from its measured image input"
            raise ValueError(message)
        self._validate_called_operations()

    def _validate_called_operations(self) -> None:
        external_markers: dict[str, ExternalCalledOperation] = {}
        for item in self.local.called_operations:
            if isinstance(item, InProcessCalledOperation):
                continue
            if isinstance(item, ExternalCalledOperation):
                external_markers[item.contract.key] = item
                continue
            message = (
                "Modal software supports only in-process or external remote callees"
            )
            raise ValueError(message)

        remote_keys = [item.contract.key for item in self.remote_callees]
        if remote_keys != sorted(set(remote_keys)):
            message = "Remote Modal callees must have unique sorted keys"
            raise ValueError(message)
        if set(remote_keys) != set(external_markers):
            message = (
                "Remote Modal callees must match external called_operations markers 1:1"
            )
            raise ValueError(message)
        for remote in self.remote_callees:
            marker = external_markers[remote.contract.key]
            if (
                remote.contract != marker.contract
                or remote.callee_software_digest != marker.callee_software_digest
            ):
                message = (
                    f"Remote Modal callee {remote.contract.key!r} differs from "
                    "its local external marker"
                )
                raise ValueError(message)
            validate_external_roots(
                self.local.external_files,
                tuple(mount.mount_path for mount in remote.function.volumes),
            )

    @property
    def external_files(self) -> Mapping[str, PreparedExternalFiles]:
        """Expose configured metadata without reading remote file payloads."""
        return self.local.external_files

    @property
    def external_provider(self) -> Literal["modal"]:
        """Identify the provider owning this mount evidence."""
        return "modal"

    @property
    def external_mounts(self) -> tuple[ExternalAccessMount, ...]:
        """Return the complete attested endpoint mount scope."""
        return tuple(item.access_mount() for item in self.function.volumes)

    @property
    def software_cacheable(self) -> bool:
        return self.local.software_cacheable

    @property
    def compatibility(self) -> RuntimeCompatibility:
        return self.local.compatibility

    @property
    def application_modules(self) -> tuple[str, ...]:
        return self.local.application_modules

    @property
    def software_digest(self) -> str:
        """Bind scientific software and GPU class without operational placement knobs."""
        descriptor: dict[str, object] = {
            "base_image": self.image.base_image,
            "builder_version": self.image.builder_version,
            "runtime": self.image.startup.runtime.model_dump(mode="json"),
            "selection": self.local.scientific_software_digest(),
        }
        if self.function.gpu_count > 0:
            descriptor["gpu"] = {
                "gpu_count": self.function.gpu_count,
                "gpu_type": self.function.gpu_type,
            }
        if self.remote_callees:
            descriptor["remote_callees"] = [
                {
                    "key": item.contract.key,
                    "base_image": item.base_image,
                    "builder_version": item.builder_version,
                    "runtime": item.runtime.model_dump(mode="json"),
                    "callee_software_digest": item.callee_software_digest,
                    **(
                        {
                            "gpu": {
                                "gpu_count": item.function.gpu_count,
                                "gpu_type": item.function.gpu_type,
                            }
                        }
                        if item.function.gpu_count > 0
                        else {}
                    ),
                }
                for item in self.remote_callees
            ]
        encoded = json.dumps(descriptor, sort_keys=True, separators=(",", ":")).encode()
        return hashlib.sha256(b"artisan.modal-software\0" + encoded).hexdigest()

    def _verify_provider(self) -> None:
        verify_modal_runtime(self.image.startup.runtime)
        verify_modal_function(self.function)
        capture_worker_gpu(
            self.function.gpu_count,
            expected_gpu_type=self.function.gpu_type,
        )

    def verify(self, plan: CompiledPlan) -> None:
        """Check prepared targets and the actual admitted worker's compatibility."""
        self._verify_provider()
        self.local.verify(plan)

    def create_adapter(
        self,
        assignment: Assignment,
        *,
        working_root: Path,
        runtime_env: Mapping[str, str],
        public_runtime_env: tuple[str, ...] = (),
    ) -> ExecuteAdapter:
        dispatcher = (
            RemoteModalCallbackDispatcher(self.remote_callees)
            if self.remote_callees
            else None
        )
        local = replace(
            self.local,
            native_gpu=capture_worker_gpu(
                self.function.gpu_count,
                expected_gpu_type=self.function.gpu_type,
            ),
        )
        execution_resources = ExecutionResourcesObservation(
            provider="modal",
            milli_cpu=self.function.milli_cpu,
            memory_mb=self.function.memory_mb,
            gpu_count=self.function.gpu_count,
            gpu_type=self.function.gpu_type,
            timeout_seconds=self.function.timeout_seconds,
            image_id=self.function.image_id,
        )
        return local.create_adapter(
            assignment,
            working_root=working_root,
            runtime_env=runtime_env,
            public_runtime_env=public_runtime_env,
            isolated_dispatcher=dispatcher,
            execution_resources=execution_resources,
        )
