"""Provider cleanup evidence, independent of scientific result availability."""

from __future__ import annotations

from enum import StrEnum
from typing import Protocol

from artisan.schemas.orchestration.step_lifecycle import CancellationStatus


class OwnershipState(StrEnum):
    """Whether the unit and its shared transport have finished required cleanup."""

    PENDING = "pending"
    CLOSED = "closed"
    UNKNOWN = "unknown"


class WorkerOwner(Protocol):
    """Retain cleanup authority for a shared worker, including failed startup."""

    def ownership_state(self) -> OwnershipState: ...

    def request_close(self, deadline: float) -> None:
        """Request whole-worker closure without treating the request as evidence."""
        ...


def launch_cleanup_unknown(status: CancellationStatus, *, has_owner: bool) -> bool:
    """A pending cleanup needs a handle or worker owner the coordinator can observe."""
    return status == CancellationStatus.UNKNOWN or (
        not has_owner and status != CancellationStatus.CONFIRMED
    )
