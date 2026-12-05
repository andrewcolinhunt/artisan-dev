"""Fresh allocation-free GPU evidence from the already deployed worker."""

from __future__ import annotations

import hashlib
from typing import Literal, Self
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field, model_validator

from artisan.modal.bindings import ModalFunctionProfile, ModalRuntimePayload
from artisan.modal.diagnostics import redacted_message
from artisan.modal.runtime import verify_modal_function, verify_modal_runtime
from artisan.modal.worker import verify_worker_activation
from artisan.orchestration.runner_api import (
    CommandOwnershipError,
    NativeGPUAllocation,
    NativeGPUSoftware,
    RuntimeCompatibility,
    capture_native_gpu,
    verify_native_gpu_loader,
    verify_runtime_compatibility,
)


class GPUProbe(BaseModel):
    """Fixed measurement request; no scientific callable, pickle, or storage access."""

    model_config = ConfigDict(extra="forbid", frozen=True)
    domain: Literal["artisan.modal-gpu-probe"] = "artisan.modal-gpu-probe"
    nonce: UUID
    function: ModalFunctionProfile
    runtime: ModalRuntimePayload
    compatibility: RuntimeCompatibility

    @model_validator(mode="after")
    def _requested_gpu(self) -> Self:
        if not self.function.gpu_count:
            msg = "GPU measurement requires a positive allocated count"
            raise ValueError(msg)
        return self

    @property
    def digest(self) -> str:
        return hashlib.sha256(self.model_dump_json().encode()).hexdigest()


class GPUProbeReply(BaseModel):
    """Exact completed measurement, never a seal or acceptance authority."""

    model_config = ConfigDict(extra="forbid", frozen=True)
    nonce: UUID
    request_sha256: str = Field(pattern=r"^[0-9a-f]{64}$")
    entry_id: UUID
    software: NativeGPUSoftware | None = None
    error: str | None = Field(default=None, min_length=1, max_length=512)

    @model_validator(mode="after")
    def _outcome(self) -> Self:
        if (self.software is None) == (self.error is None):
            msg = "GPU measurement requires exactly one profile or failure"
            raise ValueError(msg)
        return self

    def verify(self, request: GPUProbe) -> None:
        if self.nonce != request.nonce or self.request_sha256 != request.digest:
            msg = "GPU measurement does not match its fresh request"
            raise ValueError(msg)
        if (
            self.software is not None
            and self.software.device_count != request.function.gpu_count
        ):
            msg = "GPU measurement count differs from the assigned resources"
            raise ValueError(msg)


_GPU_MISMATCH_PREFIX = "Modal GPU software changed after current qualification"
_MAX_GPU_MISMATCH_LENGTH = 512


class GPUProfileMismatchError(ValueError):
    """Modal GPU software profile differed from qualification."""


def _gpu_profile_diff(expected: NativeGPUSoftware, actual: NativeGPUSoftware) -> str:
    diffs: list[str] = []
    if expected.device_count != actual.device_count:
        diffs.append(f"device_count({expected.device_count}->{actual.device_count})")
    if expected.driver.driver_version != actual.driver.driver_version:
        diffs.append(
            f"driver_version({expected.driver.driver_version!r}->{actual.driver.driver_version!r})"
        )
    if expected.driver.device_models != actual.driver.device_models:
        diffs.append(
            f"device_models({expected.driver.device_models!r}->{actual.driver.device_models!r})"
        )
    if expected.driver.libcuda_sha256 != actual.driver.libcuda_sha256:
        diffs.append(
            f"libcuda_sha256({expected.driver.libcuda_sha256[:12]}->{actual.driver.libcuda_sha256[:12]})"
        )
    if expected.driver.nvidia_smi_sha256 != actual.driver.nvidia_smi_sha256:
        diffs.append(
            f"nvidia_smi_sha256({expected.driver.nvidia_smi_sha256[:12]}->{actual.driver.nvidia_smi_sha256[:12]})"
        )
    if expected.libraries[1].sha256 != actual.libraries[1].sha256:
        diffs.append(
            f"ptxjit_sha256({expected.libraries[1].sha256[:12]}->{actual.libraries[1].sha256[:12]})"
        )
    if expected.shell_sha256 != actual.shell_sha256:
        diffs.append(
            f"shell_sha256({expected.shell_sha256[:12]}->{actual.shell_sha256[:12]})"
        )
    return ", ".join(diffs)


def _format_gpu_mismatch(expected: NativeGPUSoftware, actual: NativeGPUSoftware) -> str:
    diff = _gpu_profile_diff(expected, actual)
    message = f"{_GPU_MISMATCH_PREFIX}: {diff}" if diff else _GPU_MISMATCH_PREFIX
    if len(message) > _MAX_GPU_MISMATCH_LENGTH:
        return message[: _MAX_GPU_MISMATCH_LENGTH - 3] + "..."
    return message


def capture_worker_gpu(
    count: int, expected: NativeGPUSoftware | None = None
) -> NativeGPUAllocation | None:
    """Measure the actual visible allocation and loader before authored entry."""
    allocation = capture_native_gpu(count)
    if allocation is None:
        if expected is not None:
            msg = "GPU software was supplied for a CPU-only worker"
            raise ValueError(msg)
        return None
    if expected is not None:
        actual = allocation.software_profile()
        if actual != expected:
            raise GPUProfileMismatchError(_format_gpu_mismatch(expected, actual))
    verify_native_gpu_loader(allocation)
    return allocation


def probe_gpu(request: GPUProbe) -> GPUProbeReply:
    """Finish bounded core probes before returning a closed primitive observation.

    Base exceptions propagate to the SDK, leaving controller ownership unknown.
    Ordinary probe failures are reported only after their synchronous subprocess
    contexts have returned; none of this path executes an authored callback.
    """
    software = None
    error = None
    try:
        verify_worker_activation()
        verify_modal_runtime(request.runtime)
        verify_modal_function(request.function)
        verify_runtime_compatibility(request.compatibility)
        allocation = capture_worker_gpu(request.function.gpu_count)
        assert allocation is not None
        software = allocation.software_profile()
    except CommandOwnershipError:
        raise
    except Exception as failure:
        try:
            error = redacted_message(f"{type(failure).__name__}: {failure}", ())[:512]
        except Exception:
            error = "GPU measurement failed; diagnostic unavailable"
    return GPUProbeReply(
        nonce=request.nonce,
        request_sha256=request.digest,
        entry_id=uuid4(),
        software=software,
        error=error,
    )
