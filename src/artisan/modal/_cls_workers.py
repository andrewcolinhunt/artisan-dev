"""Lazily imported module-level Modal Cls workers and call-time option binding.

Never import this module at top level from ``artisan.modal`` or
``artisan.modal.runner``; doing so would eagerly import the optional ``modal``
SDK before explicit provider use.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, cast

import modal

from artisan.modal.bindings import ModalFunctionProfile
from artisan.modal.callbacks import invoke_callback
from artisan.modal.unit_worker import invoke_unit

if TYPE_CHECKING:
    from artisan.modal.unit_owner import ModalFunction


class AssignmentWorker:
    """Pre-deployed Modal class entrypoint for admitted Artisan unit calls."""

    @modal.method()
    def assignment(self, encoded: bytes) -> bytes:
        """Execute one admitted unit assignment payload."""
        return invoke_unit(encoded)


class CallbackWorker:
    """Pre-deployed Modal class entrypoint for isolated remote callee calls."""

    @modal.method()
    def callback(self, encoded: bytes) -> bytes:
        """Execute one isolated remote callback payload."""
        return invoke_callback(encoded)


def bind_worker_cls(
    app_name: str,
    cls_name: str,
    method_name: str,
    profile: ModalFunctionProfile,
    *,
    environment_name: str | None = None,
    max_containers: int | None = None,
) -> ModalFunction:
    """Bind call-time resources and volumes on a deployed Modal Cls in one step.

    Args:
        app_name: Deployed Modal application name.
        cls_name: Class name on the deployed app (``AssignmentWorker`` or
            ``CallbackWorker``).
        method_name: Bound method name (``assignment`` or ``callback``).
        profile: Admitted Modal function resource and volume profile.
        environment_name: Optional Modal environment name.
        max_containers: Optional maximum container concurrency cap.

    Returns:
        Bound Modal method exposing ``.spawn(encoded)``.
    """
    worker_cls = modal.Cls.from_name(
        app_name, cls_name, environment_name=environment_name
    )
    options: dict[str, Any] = {
        "cpu": profile.milli_cpu / 1000,
        "memory": profile.memory_mb,
        "timeout": profile.timeout_seconds,
    }
    if profile.gpu_count > 0:
        options["gpu"] = f"{profile.gpu_type}:{profile.gpu_count}"
    mounts = profile.mount_inventory()
    if mounts:
        options["volumes"] = {
            str(mount.mount_path): modal.Volume.from_id(mount.volume_id).read_only()
            for mount in mounts
        }
    if max_containers is not None:
        options["max_containers"] = max_containers
    bound_cls = worker_cls.with_options(**options)
    return cast("ModalFunction", getattr(bound_cls(), method_name))
