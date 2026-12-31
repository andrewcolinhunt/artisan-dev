"""Freeze native GPU visibility using nvidia-smi and CUDA_VISIBLE_DEVICES."""

from __future__ import annotations

import os
import platform
import shutil
import subprocess
from collections.abc import Mapping

from artisan.execution.environments.container_runtime import (
    capture_gpu_driver,
    validate_gpu_devices,
)
from artisan.schemas.execution.gpu import NativeGPUAllocation


def _nvidia_smi_executable() -> str:
    return shutil.which("nvidia-smi") or "/usr/bin/nvidia-smi"


def resolve_container_gpu_devices(devices: tuple[str, ...] | None) -> tuple[str, ...]:
    """Resolve explicit GPU indices or UUIDs via nvidia-smi in NVML order."""
    validate_gpu_devices(devices)
    output = subprocess.check_output(
        [
            _nvidia_smi_executable(),
            "--query-gpu=index,uuid",
            "--format=csv,noheader",
        ],
        text=True,
        timeout=10,
    )
    available = tuple(
        tuple(part.strip() for part in line.split(",")) for line in output.splitlines()
    )
    if any(len(record) != 2 or not all(record) for record in available):
        msg = "GPU inventory is malformed"
        raise ValueError(msg)
    if devices is None:
        return tuple(record[1] for record in available)
    selected: list[str] = []
    for device in devices:
        matches = [
            record[1]
            for record in available
            if device == record[0]
            or (device.startswith("GPU-") and record[1].startswith(device))
        ]
        if len(matches) != 1 or matches[0] in selected:
            msg = "GPU visibility requires unique available indices or UUIDs"
            raise ValueError(msg)
        selected.append(matches[0])
    return tuple(selected)


def capture_native_gpu(count: int) -> NativeGPUAllocation | None:
    """Bind a requested subset of current GPU visibility from nvidia-smi."""
    if count == 0:
        return None
    if count < 0:
        msg = "GPU count cannot be negative"
        raise ValueError(msg)
    if platform.system() != "Linux":
        msg = "Native GPU execution requires Linux"
        raise ValueError(msg)
    visibility = os.environ.get("CUDA_VISIBLE_DEVICES")
    devices = (
        None
        if visibility is None
        else tuple(visibility.split(","))
        if visibility
        else ()
    )
    if devices == ():
        msg = "Requested GPUs are hidden by CUDA_VISIBLE_DEVICES"
        raise ValueError(msg)
    allowed = resolve_container_gpu_devices(devices)
    if len(allowed) < count:
        msg = "Requested GPU count exceeds current visible devices"
        raise ValueError(msg)
    selected = allowed[:count]
    driver = capture_gpu_driver(selected)
    assert driver is not None
    return NativeGPUAllocation(devices=selected, driver=driver)


def verify_native_gpu(allocation: NativeGPUAllocation) -> None:
    """Reject changed visibility or driver version before science."""
    if capture_native_gpu(len(allocation.devices)) != allocation:
        msg = "Native GPU allocation or driver changed"
        raise ValueError(msg)


def native_gpu_environment(
    allocation: NativeGPUAllocation | None, environment: Mapping[str, str]
) -> dict[str, str]:
    """Reject injection overrides and return protected exact device visibility."""
    if allocation is None:
        return {}
    visible = ",".join(allocation.devices)
    values = {"CUDA_VISIBLE_DEVICES": visible, "NVIDIA_VISIBLE_DEVICES": visible}
    if any(
        key in environment and environment[key] != value
        for key, value in values.items()
    ):
        msg = "Runtime injections cannot replace the admitted GPU visibility"
        raise ValueError(msg)
    return values
