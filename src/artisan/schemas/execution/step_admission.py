"""Step-level infrastructure failure record persisted under diagnostics."""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field

from artisan.schemas.execution.assignment import ContentDigest


class StepInfrastructureError(BaseModel):
    """Step-level infrastructure failure recorded before terminal publication."""

    model_config = ConfigDict(
        extra="forbid", frozen=True, revalidate_instances="always"
    )

    domain: Literal["artisan.step-infrastructure-error"] = (
        "artisan.step-infrastructure-error"
    )
    step_run_id: ContentDigest
    error: str = Field(min_length=1, strict=True)
