"""Immutable operator attestation resolving an unknown step cancellation state."""

from __future__ import annotations

from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from artisan.schemas.execution.assignment import ContentDigest
from artisan.schemas.orchestration.step_lifecycle import CancellationStatus, StepStatus

MAX_OWNERSHIP_RESOLUTION_BYTES = 8_192


class OwnershipResolution(BaseModel):
    """Auditable operator confirmation that unresolved remote/local work terminated.

    Stored immutably under ``_artisan/ownership-resolutions/<step_run_id>.json``.
    Never mutates historical ``STEPS`` rows or fabricates automated
    ``CancellationStatus.CONFIRMED`` proof, and never contains cloud handle IDs.
    """

    model_config = ConfigDict(
        extra="forbid", frozen=True, revalidate_instances="always"
    )

    domain: Literal["artisan.ownership-resolution"] = "artisan.ownership-resolution"
    step_run_id: ContentDigest
    pipeline_run_id: str = Field(min_length=1)
    resolved_at: AwareDatetime
    resolution: Literal["operator_confirmed_terminated"] = (
        "operator_confirmed_terminated"
    )
    termination_evidence: Literal["provider_verified", "operator_confirmed"]
    reason: str = Field(min_length=1, max_length=1024)
    prior_status: StepStatus
    prior_cancellation_status: CancellationStatus | None = None
