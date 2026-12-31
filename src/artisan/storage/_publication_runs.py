"""Shared manifest models for sanitized publication exports."""

from __future__ import annotations

from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from artisan.schemas.execution.assignment import ContentDigest
from artisan.schemas.orchestration.step_lifecycle import (
    CancellationStatus,
    StepStatus,
)


class _Record(BaseModel):
    model_config = ConfigDict(
        extra="forbid", frozen=True, revalidate_instances="always"
    )


class InspectedRedaction(_Record):
    """An explicitly transformed operational field recorded during export."""

    step_run_id: ContentDigest
    location: Literal[
        "lifecycle", "result", "unit", "selection", "ownership_resolution"
    ]
    index: int = Field(ge=0, strict=True)
    field: Literal["error", "input_refs_json", "infrastructure_error", "reason"]


class InspectedOwnershipResolution(_Record):
    """Sanitized operator attestation exported alongside an unknown cancellation."""

    step_run_id: ContentDigest
    resolved_at: AwareDatetime
    resolution: Literal["operator_confirmed_terminated"] = (
        "operator_confirmed_terminated"
    )
    termination_evidence: Literal["provider_verified", "operator_confirmed"]
    reason: str = Field(min_length=1, max_length=1024)
    prior_status: StepStatus
    prior_cancellation_status: CancellationStatus | None = None
