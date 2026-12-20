"""Exact creator assignment handle over one Modal unit owner."""

from __future__ import annotations

from dataclasses import dataclass

from artisan.modal.unit_owner import ModalUnitOwner
from artisan.orchestration.runner_api import (
    AssignmentAttempt,
    CancellationAcknowledgement,
    OwnershipState,
    SealedDelivery,
)
from artisan.schemas.execution.delivery_diagnostics import DeliveryDiagnostics
from artisan.schemas.execution.progress import UnitProgress


@dataclass(frozen=True)
class ModalAssignmentHandle:
    attempt: AssignmentAttempt
    worker_owner: ModalUnitOwner

    def result(self, timeout: float | None = None) -> SealedDelivery:
        return self.worker_owner.result(timeout)

    def delivery_diagnostics(self) -> DeliveryDiagnostics | None:
        return self.worker_owner.delivery_diagnostics()

    def latest_progress(self) -> UnitProgress | None:
        return self.worker_owner.latest_progress()

    def done(self) -> bool:
        return self.worker_owner.done()

    def ownership_state(self) -> OwnershipState:
        return self.worker_owner.ownership_state()

    def cancel(self) -> CancellationAcknowledgement:
        return self.worker_owner.cancel()
