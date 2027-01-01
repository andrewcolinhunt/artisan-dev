"""Internal diagnostic models shared by visualization readers."""

from __future__ import annotations

from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from artisan.schemas.execution.command_record import CommandRecording


class _StrictModel(BaseModel):
    """Base model rejecting unexpected fields."""

    model_config = ConfigDict(extra="forbid")


class FailureIdentity(_StrictModel):
    """Failure reference without potentially large diagnostics.

    ``execution_run_id`` is set only for ``execution`` scope and ``units`` only
    for ``unit`` scope.
    """

    step: int
    operation: str
    scope: Literal["execution", "unit", "step"]
    pipeline_run_id: str
    step_name: str
    execution_run_id: str | None
    timestamp_start: datetime | None
    code: str | None
    field: str | None
    units: str | None
    log: str | None


class FailureRow(FailureIdentity):
    """Failure identity plus its diagnostics.

    A long ``error`` of a unit or step row is cut short and says so at its end.
    """

    suggestions: list[str] | None
    error: str | None


class InvocationCommands(_StrictModel):
    """One observed invocation's unchanged command indices and coverage."""

    invocation_id: str = Field(min_length=1, strict=True)
    call_path: tuple[str, ...]
    operation_name: str = Field(min_length=1, strict=True)
    operation_version: str = Field(min_length=1, strict=True)
    recording: CommandRecording


class ExecutionCommands(_StrictModel):
    """Command observations under one original execution, without new child nodes.

    A null omission count denotes absent diagnostics. A present zero count keeps
    an observed empty invocation collection distinct from unavailable evidence.
    """

    execution_run_id: str = Field(min_length=1, strict=True)
    status: Literal["complete", "partial", "unavailable"]
    invocations: tuple[InvocationCommands, ...]
    omitted_invocations: int | None = Field(strict=True, ge=0)

    @model_validator(mode="after")
    def _validate_coverage(self) -> ExecutionCommands:
        if self.omitted_invocations is None and self.invocations:
            msg = "Absent diagnostics cannot contain invocation observations"
            raise ValueError(msg)
        ids = [item.invocation_id for item in self.invocations]
        if len(ids) != len(set(ids)):
            msg = "Command observations repeat an invocation identity"
            raise ValueError(msg)
        if self.status != _command_coverage(self.invocations, self.omitted_invocations):
            msg = "Command coverage differs from its available observations"
            raise ValueError(msg)
        return self


def _command_coverage(
    invocations: tuple[InvocationCommands, ...],
    omitted: int | None,
) -> Literal["complete", "partial", "unavailable"]:
    if omitted is None:
        return "unavailable"
    statuses = [item.recording.status for item in invocations]
    if omitted == 0 and all(status == "complete" for status in statuses):
        return "complete"
    return (
        "partial"
        if any(status != "unavailable" for status in statuses)
        else "unavailable"
    )
