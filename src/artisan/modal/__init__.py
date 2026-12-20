"""Optional full-assignment Modal execution provider for Artisan."""

from __future__ import annotations

from artisan.modal.diagnostics import CallObservation
from artisan.modal.gpu_types import CANONICAL_MODAL_GPU_TYPES
from artisan.modal.inspect import (
    ModalCancelResult,
    ModalRunInspection,
    ModalStepInspection,
    ModalUnitInspection,
    cancel_modal_run,
    inspect_modal_run,
)
from artisan.modal.runner import ModalRunner
from artisan.modal.software import ModalSoftware
from artisan.modal.unit_owner import modal_owner_observations
from artisan.modal.volumes import ModalVolumeBinding

__all__ = [
    "CANONICAL_MODAL_GPU_TYPES",
    "CallObservation",
    "ModalCancelResult",
    "ModalRunInspection",
    "ModalRunner",
    "ModalSoftware",
    "ModalStepInspection",
    "ModalUnitInspection",
    "ModalVolumeBinding",
    "cancel_modal_run",
    "inspect_modal_run",
    "modal_owner_observations",
]
