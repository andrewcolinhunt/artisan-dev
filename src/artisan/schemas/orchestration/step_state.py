"""Step state schema for pipeline resume from persisted state."""

from __future__ import annotations

import json
from datetime import datetime
from typing import Annotated

from pydantic import AfterValidator, BaseModel, Field

from artisan.schemas.orchestration.step_lifecycle import (
    CancellationStatus,
    StepDisposition,
    StepStatus,
)
from artisan.schemas.orchestration.step_result import StepResult
from artisan.utils.dicts import share_nan


class StepState(BaseModel):
    """Persisted step state loaded from the steps delta table.

    Used by PipelineManager.resume() to reconstruct StepResult objects.
    Fields are self-contained — no operation class import needed.
    """

    pipeline_run_id: str
    step_run_id: str = ""
    step_number: int
    step_name: str
    replay_of_execution_run_id: str | None = None
    step_spec_id: str | None
    status: StepStatus
    state_sequence: int
    disposition: StepDisposition | None = None
    cancellation_status: CancellationStatus | None = None
    operation_class: str
    recipe_json: str | None = None
    software_digest: str | None = None
    params_json: str
    input_refs_json: str
    compute_backend: str
    compute_options_json: str
    total_units: int | None = None
    total_count: int | None
    succeeded_count: int | None
    reused_count: int | None = None
    failed_count: int | None
    timestamp: datetime
    duration_seconds: float | None
    error: str | None = None
    metadata: Annotated[dict[str, object], AfterValidator(share_nan)] = Field(
        default_factory=dict
    )
    output_roles: frozenset[str]
    output_types: dict[str, str | None]

    @property
    def run_name(self) -> str | None:
        """Pipeline name recorded for the run. Diagnostic replays have none."""
        name = json.loads(self.compute_options_json).get("pipeline_name")
        return name if isinstance(name, str) else None

    def to_step_result(self) -> StepResult:
        """Reconstruct a StepResult from persisted state.

        Preserves the persisted lifecycle state without inference.
        """
        usable = self.status in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}
        return StepResult(
            step_name=self.step_name,
            step_number=self.step_number,
            status=self.status,
            disposition=self.disposition,
            cancellation_status=self.cancellation_status,
            error=self.error,
            total_count=self.total_count or 0,
            succeeded_count=self.succeeded_count or 0,
            failed_count=self.failed_count or 0,
            output_roles=self.output_roles if usable else frozenset(),
            output_types=self.output_types if usable else {},
            duration_seconds=self.duration_seconds,
            metadata=self.metadata,
            step_run_id=self.step_run_id or None,
        )

    model_config = {"frozen": True}
