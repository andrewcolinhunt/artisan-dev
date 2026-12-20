"""Bounded diagnostic schemas for in-flight single-unit progress."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class ActiveUnitProgress(BaseModel):
    """Bounded diagnostic snapshot for one active unit (best-effort, non-authoritative).

    Attributes:
        unit_index: Zero-based unit index within the step admission.
        phase: Short phase identifier (e.g. ``"execute"``, ``"checkpoint"``).
        message: Optional human-readable status detail.
        current: Optional current progress count.
        total: Optional target count.
        unit: Optional counter unit label (e.g. ``"step"``, ``"seed"``).
        updated_at: ISO-8601 UTC timestamp when the worker emitted the snapshot.
        age_seconds: Non-negative seconds elapsed since ``updated_at``.
        metrics: Flat scalar metrics (up to 16 entries).
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    unit_index: int = Field(ge=0, strict=True)
    phase: str
    message: str | None = None
    current: int | None = None
    total: int | None = None
    unit: str | None = None
    updated_at: str
    age_seconds: float = Field(ge=0.0)
    metrics: dict[str, int | float | str | bool] = Field(default_factory=dict)


class UnitProgress(BaseModel):
    """Validated worker-emitted progress snapshot stored in controller diagnostics."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    schema_version: Literal[1] = 1
    sequence: int = Field(default=0, ge=0, strict=True)
    updated_at: str
    phase: str
    message: str | None = None
    current: int | None = None
    total: int | None = None
    unit: str | None = None
    metrics: dict[str, int | float | str | bool] = Field(default_factory=dict)

    def to_active(
        self, unit_index: int, *, now: datetime | None = None
    ) -> ActiveUnitProgress:
        """Project this stored snapshot into a reader-facing ``ActiveUnitProgress``."""
        reference = datetime.now(UTC) if now is None else now
        parsed = datetime.fromisoformat(self.updated_at).astimezone(UTC)
        age = max(0.0, (reference - parsed).total_seconds())
        return ActiveUnitProgress(
            unit_index=unit_index,
            phase=self.phase,
            message=self.message,
            current=self.current,
            total=self.total,
            unit=self.unit,
            updated_at=self.updated_at,
            age_seconds=round(age, 3),
            metrics=dict(self.metrics),
        )
