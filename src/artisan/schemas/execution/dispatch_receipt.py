"""Provider-agnostic diagnostic dispatch receipts and live event records."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Literal

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field

from artisan.schemas.execution.assignment import AssignmentAttempt

MAX_DISPATCH_RECEIPT_BYTES = 16_384


class DispatchReceipt(BaseModel):
    """Best-effort diagnostic record linking one admitted unit to its provider handle.

    Stored strictly under ``_artisan/diagnostics/dispatch/`` and excluded from
    scientific tables, integrity proofs, and ``PublicationExport`` bundles.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    domain: Literal["artisan.dispatch-receipt"] = "artisan.dispatch-receipt"
    pipeline_run_id: str = Field(min_length=1)
    step_run_id: str = Field(min_length=1)
    step_number: int = Field(ge=0, strict=True)
    unit_index: int = Field(ge=0, strict=True)
    assignment_id: str = Field(min_length=1)
    attempt: int = Field(ge=0, strict=True)
    generation: int = Field(ge=0, strict=True)
    driver_pid: int | None = None
    submitted_at: AwareDatetime
    ended_at: AwareDatetime | None = None
    provider: str = Field(min_length=1, max_length=64)
    remote_handle_id: str | None = Field(default=None, max_length=128)
    task_id: str | None = Field(default=None, max_length=128)
    app_name: str | None = Field(default=None, max_length=128)
    environment_name: str | None = Field(default=None, max_length=128)
    callback_apps: dict[str, str] = Field(default_factory=dict)
    last_observed_phase: str | None = Field(default=None, max_length=64)
    ownership_state: Literal["pending", "closed", "unknown"] | None = None


@dataclass(frozen=True)
class DispatchEvent:
    """Provider notification emitted to the controller on spawn or settlement."""

    attempt: AssignmentAttempt
    provider: str
    remote_handle_id: str | None = None
    task_id: str | None = None
    app_name: str | None = None
    environment_name: str | None = None
    callback_apps: Mapping[str, str] = field(default_factory=dict)
    last_observed_phase: str | None = None
    ownership_state: Literal["pending", "closed", "unknown"] | None = None
    ended: bool = False
