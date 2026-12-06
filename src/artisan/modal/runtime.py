"""Check the selected Modal SDK and assigned function compatibility."""

from __future__ import annotations

import re
from pathlib import Path

from artisan.modal.bindings import (
    ModalFunctionProfile,
    ModalFunctionRuntime,
    ModalFunctionRuntimeWithVolumes,
    ModalRuntimePayload,
)
from artisan.modal.volumes import ModalVolumeMount, validate_volume_mounts

RUNTIME_ROOT = Path("/pkg")
_TASK_ID_PATTERN = re.compile(r"^ta-[A-Za-z0-9]+$")


def capture_modal_runtime() -> ModalRuntimePayload:
    """Read SDK version and import location without scanning its installed files."""
    import modal

    if (
        modal.__version__ != "1.4.1"
        or Path(modal.__file__).resolve() != RUNTIME_ROOT / "modal/__init__.py"
    ):
        message = "Modal startup requires the qualified SDK version and runtime mount"
        raise ValueError(message)
    return ModalRuntimePayload(sdk_version="1.4.1")


def verify_modal_runtime(expected: ModalRuntimePayload) -> None:
    """Require the prepared SDK version and expected platform import location."""
    if capture_modal_runtime() != expected:
        message = "Modal SDK metadata differs from explicit preparation"
        raise ValueError(message)


def capture_modal_function() -> ModalFunctionProfile:
    """Read the exact pinned SDK's assigned image/resources without trusting inputs.

    This narrow internal SDK accessor is qualified with version 1.4.1 at the
    platform runtime location. Callers verify that metadata before using it.
    """
    from modal._runtime.container_io_manager import _ContainerIOManager

    manager = _ContainerIOManager._singleton
    if manager is None:
        message = "Modal function identity requires an active SDK worker"
        raise ValueError(message)
    definition = manager.function_def
    profile = ModalFunctionRuntime(
        image_id=definition.image_id,
        milli_cpu=definition.resources.milli_cpu,
        memory_mb=definition.resources.memory_mb,
        gpu_count=definition.resources.gpu_config.count,
        gpu_type=definition.resources.gpu_config.gpu_type,
        max_inputs=definition.max_concurrent_inputs or 1,
        timeout_seconds=definition.timeout_secs,
    )
    mounts = validate_volume_mounts(
        tuple(
            ModalVolumeMount(
                volume_id=mount.volume_id,
                mount_path=Path(mount.mount_path),
                read_only=mount.read_only,
                allow_background_commits=mount.allow_background_commits,
            )
            for mount in definition.volume_mounts
        )
    )
    if mounts:
        return ModalFunctionRuntimeWithVolumes(**profile.model_dump(), volumes=mounts)
    return profile


def verify_modal_function(expected: ModalFunctionProfile) -> None:
    """Reject a different image, allocation, concurrency or volume mounts."""
    if capture_modal_function() != expected:
        message = (
            "Modal function differs from its admitted image/resources or volume mounts"
        )
        raise ValueError(message)


def try_capture_modal_task_id(expected: ModalRuntimePayload) -> str | None:
    """Read the active worker task_id from the qualified SDK singleton, or None.

    Returns None when running outside an active Modal container, when runtime
    verification fails, or when the reported task_id is missing or malformed so
    diagnostic capture never disrupts a completed unit.
    """
    try:
        from modal._runtime.container_io_manager import _ContainerIOManager

        manager = _ContainerIOManager._singleton
        if manager is None:
            return None
        verify_modal_runtime(expected)
        raw = getattr(manager, "task_id", None)
    except Exception:
        return None
    if (
        isinstance(raw, str)
        and len(raw) <= 128
        and _TASK_ID_PATTERN.fullmatch(raw) is not None
    ):
        return raw
    return None
