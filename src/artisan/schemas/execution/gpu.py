"""Measured GPU software and concrete local placement kept separately."""

from __future__ import annotations

import re
from collections.abc import Iterable
from typing import Annotated, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

_FORM_FACTOR_TOKENS = frozenset(
    {
        "PCIE",
        "SXM",
        "SXM2",
        "SXM3",
        "SXM4",
        "SXM5",
        "SXM6",
        "OAM",
        "HBM",
        "HBM2",
        "HBM2E",
        "HBM3",
        "HBM3E",
    }
)
_GPU_CLASS_ALIASES: dict[tuple[str, ...], str] = {
    ("H100",): "NVIDIA H100-80GB",
    ("H200",): "NVIDIA H200-141GB",
    ("B200",): "NVIDIA B200-180GB",
}


def normalize_gpu_model(raw: str) -> str:
    """Derive a canonical GPU compatibility class from an nvidia-smi board name."""
    cleaned = raw.strip()
    if not cleaned:
        msg = "GPU model name must not be empty"
        raise ValueError(msg)
    tokens = [token for token in re.split(r"[\s-]+", cleaned) if token]
    upper_tokens = [token.upper() for token in tokens]
    if upper_tokens[:2] == ["NVIDIA", "TESLA"]:
        body = upper_tokens[2:]
    elif upper_tokens[0] in {"NVIDIA", "TESLA"}:
        body = upper_tokens[1:]
    else:
        return cleaned
    remaining = tuple(token for token in body if token not in _FORM_FACTOR_TOKENS)
    if not remaining:
        return cleaned
    if remaining in _GPU_CLASS_ALIASES:
        return _GPU_CLASS_ALIASES[remaining]
    return "NVIDIA " + "-".join(remaining)


def normalize_gpu_models(models: Iterable[str]) -> tuple[str, ...]:
    """Normalize and deduplicate raw nvidia-smi GPU model names in canonical order."""
    return tuple(sorted({normalize_gpu_model(model) for model in models}))


class GPUDriverIdentity(BaseModel):
    """Host driver version and board models without physical device placement."""

    model_config = ConfigDict(
        extra="forbid", frozen=True, revalidate_instances="always"
    )

    driver_version: str = Field(min_length=1, strict=True)
    device_models: tuple[str, ...]


class GPUCompatibilityProfile(BaseModel):
    """Cross-container GPU contract bound into Modal software identity and caches."""

    model_config = ConfigDict(
        extra="forbid", frozen=True, revalidate_instances="always"
    )

    device_count: int = Field(gt=0, strict=True)
    device_classes: tuple[Annotated[str, Field(min_length=1, strict=True)], ...] = (
        Field(min_length=1)
    )

    @model_validator(mode="after")
    def _validate_classes(self) -> Self:
        if (
            any(not item.strip() for item in self.device_classes)
            or list(self.device_classes) != sorted(set(self.device_classes))
            or len(self.device_classes) > self.device_count
        ):
            msg = "GPU compatibility requires unique sorted device classes bounded by count"
            raise ValueError(msg)
        return self


class ObservedGPUHost(BaseModel):
    """Observed worker host GPU and driver telemetry, excluded from cache identity."""

    model_config = ConfigDict(
        extra="forbid", frozen=True, revalidate_instances="always"
    )

    device_count: int = Field(gt=0, strict=True)
    driver_version: str = Field(min_length=1, strict=True)
    device_models: tuple[Annotated[str, Field(min_length=1, strict=True)], ...] = Field(
        min_length=1
    )

    @model_validator(mode="after")
    def _validate_inventory(self) -> Self:
        if (
            not self.driver_version.strip()
            or any(not item.strip() for item in self.device_models)
            or list(self.device_models) != sorted(set(self.device_models))
            or len(self.device_models) > self.device_count
        ):
            msg = (
                "Observed GPU host requires unique sorted board models bounded by count"
            )
            raise ValueError(msg)
        return self


class NativeGPUSoftware(BaseModel):
    """Current GPU software identity, independent of concrete allocation."""

    model_config = ConfigDict(
        extra="forbid", frozen=True, strict=True, revalidate_instances="always"
    )
    device_count: int = Field(gt=0)
    driver: GPUDriverIdentity

    @model_validator(mode="after")
    def _validate_inventory(self) -> Self:
        if (
            not self.driver.device_models
            or len(self.driver.device_models) > self.device_count
        ):
            msg = "GPU software requires device models bounded by device count"
            raise ValueError(msg)
        return self

    def compatibility_profile(self) -> GPUCompatibilityProfile:
        """Return normalized GPU allocation compatibility."""
        return GPUCompatibilityProfile(
            device_count=self.device_count,
            device_classes=normalize_gpu_models(self.driver.device_models),
        )

    def observed_host(self) -> ObservedGPUHost:
        """Return host driver and board telemetry without physical UUIDs."""
        return ObservedGPUHost(
            device_count=self.device_count,
            driver_version=self.driver.driver_version,
            device_models=tuple(sorted(set(self.driver.device_models))),
        )


class NativeGPUAllocation(BaseModel):
    """Frozen allowed devices and observed GPU driver identity."""

    model_config = ConfigDict(
        extra="forbid", frozen=True, revalidate_instances="always"
    )

    devices: tuple[
        Annotated[
            str, Field(pattern=r"^GPU-[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$")
        ],
        ...,
    ]
    driver: GPUDriverIdentity

    @model_validator(mode="after")
    def _validate_inventory(self) -> Self:
        if (
            not self.devices
            or len(set(self.devices)) != len(self.devices)
            or any(not device.startswith("GPU-") for device in self.devices)
        ):
            msg = "Native GPU allocation requires unique GPU UUIDs"
            raise ValueError(msg)
        return self

    def software_descriptor(self) -> dict[str, object]:
        """Exclude concrete UUIDs from scientific software identity."""
        return self.software_profile().model_dump(mode="json")

    def software_profile(self) -> NativeGPUSoftware:
        """Return the closed software observation without physical UUIDs."""
        return NativeGPUSoftware(
            device_count=len(self.devices),
            driver=self.driver,
        )

    def compatibility_profile(self) -> GPUCompatibilityProfile:
        """Return normalized GPU allocation compatibility."""
        return self.software_profile().compatibility_profile()

    def observed_host(self) -> ObservedGPUHost:
        """Return host driver and board telemetry without physical UUIDs."""
        return self.software_profile().observed_host()
