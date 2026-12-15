"""Execution-time Modal GPU hardware class and CUDA driver loader verification."""

from __future__ import annotations

from artisan.modal.gpu_types import MODAL_GPU_ALLOWED_CLASSES, validate_modal_gpu_type
from artisan.orchestration.runner_api import (
    NativeGPUAllocation,
    ObservedGPUHost,
    capture_native_gpu,
    verify_native_gpu_loader,
)

_MAX_GPU_MISMATCH_LENGTH = 512


class GPUProfileMismatchError(ValueError):
    """Observed Modal GPU hardware class differed from the requested canonical SKU."""

    def __init__(
        self,
        message: str,
        *,
        observed_host: ObservedGPUHost | None = None,
    ) -> None:
        super().__init__(message)
        self.observed_host = observed_host


def _format_gpu_mismatch(
    expected_gpu_type: str,
    allowed: frozenset[str],
    actual_classes: tuple[str, ...],
) -> str:
    message = (
        f"Modal GPU host classes {actual_classes!r} do not match requested "
        f"{expected_gpu_type!r} (allowed: {sorted(allowed)!r})"
    )
    if len(message) > _MAX_GPU_MISMATCH_LENGTH:
        return message[: _MAX_GPU_MISMATCH_LENGTH - 3] + "..."
    return message


def capture_worker_gpu(
    count: int, *, expected_gpu_type: str = ""
) -> NativeGPUAllocation | None:
    """Verify visible GPU count, canonical SKU class, and CUDA driver libraries.

    Args:
        count: Requested number of GPUs for this Modal worker call.
        expected_gpu_type: Canonical Modal GPU SKU string (empty when ``count == 0``).

    Returns:
        Measured ``NativeGPUAllocation`` when ``count > 0``, or ``None`` for CPU calls.

    Raises:
        ValueError: When a GPU type is passed for a CPU-only worker or is invalid.
        GPUProfileMismatchError: When observed host GPU classes do not match the
            allowed classes for ``expected_gpu_type``.
    """
    allocation = capture_native_gpu(count)
    if allocation is None:
        if expected_gpu_type:
            msg = "GPU type was supplied for a CPU-only worker"
            raise ValueError(msg)
        return None
    if expected_gpu_type:
        canonical = validate_modal_gpu_type(expected_gpu_type)
        allowed = MODAL_GPU_ALLOWED_CLASSES.get(canonical)
        if allowed is not None:
            actual = allocation.compatibility_profile()
            if actual.device_count != count or any(
                device_class not in allowed for device_class in actual.device_classes
            ):
                raise GPUProfileMismatchError(
                    _format_gpu_mismatch(canonical, allowed, actual.device_classes),
                    observed_host=allocation.observed_host(),
                )
    verify_native_gpu_loader(allocation)
    return allocation
