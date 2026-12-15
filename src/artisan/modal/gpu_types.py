"""Canonical Modal GPU identifiers and explicit rejection diagnostics."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Final

# Qualified against live Modal server canonicalization under pinned modal==1.4.1.
# Re-verify against Modal when upgrading the pinned SDK version.
CANONICAL_MODAL_GPU_TYPES: Final[frozenset[str]] = frozenset(
    {
        "T4",
        "L4",
        "A10G",
        "L40S",
        "A100-40GB",
        "A100-80GB",
        "RTX-PRO-6000",
        "H100",
        "H100!",
        "H200",
        "B200",
        "B300",
    }
)

# Normalized nvidia-smi classes empirically verified per canonical Modal SKU.
# SKUs omitted here (RTX-PRO-6000, B200, B300) are still verified via Modal's
# function_def.resources.gpu_config, visible device count, and CUDA loader checks.
MODAL_GPU_ALLOWED_CLASSES: Final[Mapping[str, frozenset[str]]] = {
    "T4": frozenset({"NVIDIA T4"}),
    "L4": frozenset({"NVIDIA L4"}),
    "A10G": frozenset({"NVIDIA A10G"}),
    "L40S": frozenset({"NVIDIA L40S"}),
    "A100-40GB": frozenset({"NVIDIA A100-40GB"}),
    "A100-80GB": frozenset({"NVIDIA A100-80GB"}),
    "H100!": frozenset({"NVIDIA H100-80GB"}),
    "H200": frozenset({"NVIDIA H200-141GB"}),
    "H100": frozenset({"NVIDIA H100-80GB", "NVIDIA H200-141GB"}),
}


@dataclass(frozen=True, slots=True)
class _ModalGPUAlias:
    canonical: tuple[str, ...]
    detail: str


_MODAL_GPU_ALIASES: Final[Mapping[str, _ModalGPUAlias]] = {
    "A100": _ModalGPUAlias(
        canonical=("A100-40GB", "A100-80GB"),
        detail="Modal maps 'A100' to 'A100-40GB'",
    ),
    "A10": _ModalGPUAlias(
        canonical=("A10G",),
        detail="Modal maps 'A10' to 'A10G'",
    ),
}

_DISALLOWED_MODAL_GPU_FALLBACKS: Final[frozenset[str]] = frozenset({"ANY", "B200+"})


def _format_canonical_types() -> str:
    return ", ".join(sorted(CANONICAL_MODAL_GPU_TYPES))


def _format_choices(choices: tuple[str, ...]) -> str:
    formatted = [repr(choice) for choice in choices]
    if len(formatted) == 1:
        return formatted[0]
    if len(formatted) == 2:
        return f"{formatted[0]} or {formatted[1]}"
    return ", ".join(formatted[:-1]) + f", or {formatted[-1]}"


def _count_suffix_error(gpu_type: str) -> str:
    base = gpu_type.partition(":")[0].strip().upper()
    prefix = (
        f"Modal gpu_type {gpu_type!r} must not include a ':count' suffix; "
        "pass the GPU count via RunnerResources(gpus=..., extra={'gpu_type': ...})"
    )
    if base in CANONICAL_MODAL_GPU_TYPES:
        return (
            f"Modal gpu_type {gpu_type!r} must not include a ':count' suffix; "
            "pass the GPU count via "
            f"RunnerResources(gpus=..., extra={{'gpu_type': {base!r}}})"
        )
    if base in _MODAL_GPU_ALIASES:
        alias = _MODAL_GPU_ALIASES[base]
        return (
            f"{prefix} with explicit canonical type "
            f"{_format_choices(alias.canonical)} ({alias.detail})"
        )
    if base in _DISALLOWED_MODAL_GPU_FALLBACKS:
        return (
            f"{prefix}; {base!r} is a disallowed fallback/auto-upgrade specifier. "
            f"Supported values: {_format_canonical_types()}"
        )
    return f"{prefix}. Supported values: {_format_canonical_types()}"


def validate_modal_gpu_type(gpu_type: str) -> str:
    """Validate an explicit canonical Modal GPU type without rewriting it.

    Args:
        gpu_type: Candidate ``RunnerResources.extra["gpu_type"]`` string.

    Returns:
        The validated canonical ``gpu_type`` unchanged.

    Raises:
        ValueError: When ``gpu_type`` is missing, malformed, aliased, a
            fallback/auto-upgrade specifier, or not in the qualified catalog.
    """
    if gpu_type in CANONICAL_MODAL_GPU_TYPES:
        return gpu_type
    normalized = gpu_type.strip().upper()
    if not normalized:
        message = (
            "Modal GPU resources require an explicit canonical gpu_type in "
            f"RunnerResources.extra. Supported values: {_format_canonical_types()}"
        )
        raise ValueError(message)
    if ":" in gpu_type:
        message = _count_suffix_error(gpu_type)
        raise ValueError(message)
    if normalized in CANONICAL_MODAL_GPU_TYPES:
        message = (
            f"Modal gpu_type {gpu_type!r} must use exact canonical spelling "
            f"{normalized!r}"
        )
        raise ValueError(message)
    if normalized in _MODAL_GPU_ALIASES:
        alias = _MODAL_GPU_ALIASES[normalized]
        message = (
            f"Modal gpu_type {gpu_type!r} is a non-canonical alias "
            f"({alias.detail}); specify {_format_choices(alias.canonical)} explicitly"
        )
        raise ValueError(message)
    if normalized in _DISALLOWED_MODAL_GPU_FALLBACKS:
        message = (
            f"Modal gpu_type {gpu_type!r} is not allowed because Artisan requires "
            "an explicit single-architecture Modal GPU type without fallback or "
            f"automatic upgrade. Supported values: {_format_canonical_types()}"
        )
        raise ValueError(message)
    message = (
        f"Unknown Modal gpu_type {gpu_type!r}. "
        f"Supported values: {_format_canonical_types()}"
    )
    raise ValueError(message)
