"""Step result schema for pipeline orchestration."""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType
from typing import Annotated, Any

from pydantic import (
    AfterValidator,
    BaseModel,
    Field,
    PrivateAttr,
    field_serializer,
    model_validator,
)

from artisan.schemas.artifact.types import ArtifactTypes
from artisan.schemas.orchestration.output_reference import OutputReference, StepSource
from artisan.schemas.orchestration.step_lifecycle import (
    TERMINAL_STEP_STATUSES,
    CancellationStatus,
    StepDisposition,
    StepStatus,
)
from artisan.utils.configuration_secrets import safe_text
from artisan.utils.dicts import share_nan


class StepResult(BaseModel):
    """Authoritative terminal result of one pipeline step attempt."""

    step_name: str = Field(..., description="Human-readable step name.")
    step_number: int = Field(..., description="Sequential pipeline step number.")
    status: StepStatus = Field(..., description="Authoritative terminal state.")
    disposition: StepDisposition | None = Field(
        default=None,
        description="Whether usable output was executed or reused from cache.",
    )
    cancellation_status: CancellationStatus | None = Field(
        default=None,
        description="Final cancellation acknowledgement, when requested.",
    )
    error: str | None = Field(default=None, description="Outcome diagnostic.")
    total_count: int = Field(default=0, ge=0, description="Total items processed.")
    succeeded_count: int = Field(default=0, ge=0, description="Successful items.")
    failed_count: int = Field(default=0, ge=0, description="Failed items.")
    output_roles: frozenset[str] = Field(
        default_factory=frozenset,
        description="Available output role names.",
    )
    output_types: dict[str, str | None] = Field(
        default_factory=dict,
        description="Mapping of output role to artifact type.",
    )
    duration_seconds: float | None = Field(
        default=None,
        description="Wall-clock duration in seconds.",
    )
    metadata: Annotated[dict[str, Any], AfterValidator(share_nan)] = Field(
        default_factory=dict,
        description="Step metadata (timings, diagnostics, etc.).",
    )
    step_run_id: str | None = Field(
        default=None,
        description="Unique ID for this step execution attempt.",
    )

    _source: StepSource | None = PrivateAttr(default=None)
    _skipped_outputs: dict[str, str | None] = PrivateAttr(default_factory=dict)

    def _repr_mimebundle_(self, **kwargs: object) -> dict[str, str]:
        """Show a compact notebook value without loading artifacts or diagnostics."""
        label = safe_text(self.step_name)
        fields = [label, self.status.value]
        if self.total_count:
            fields.append(
                f"{self.succeeded_count:,} succeeded, {self.failed_count:,} failed"
            )
        if self.disposition == StepDisposition.CACHE_HIT:
            fields.append("reused from cache")
        return {"text/plain": f"StepResult({', '.join(fields)})"}

    def _bind_source(
        self,
        source: StepSource,
        *,
        declared_outputs: Mapping[str, str | None] = MappingProxyType({}),
    ) -> StepResult:
        """Attach live source context to a copy, leaving durable facts unchanged.

        A skipped step keeps its declared roles so later steps can still be wired
        to it. They resolve to no artifacts.
        """
        if self.step_run_id != source.step_run_id:
            msg = "Result does not match the selected source attempt"
            raise ValueError(msg)
        bound = self.model_copy(deep=True)
        bound._source = source
        if self.status == StepStatus.SKIPPED:
            bound._skipped_outputs = dict(declared_outputs)
        return bound

    @field_serializer("output_roles", when_used="json")
    def _serialize_output_roles(self, roles: frozenset[str]) -> list[str]:
        """Keep durable result identity independent of Python's randomized set order."""
        return sorted(roles)

    def output(self, role: str) -> OutputReference:
        """Reference this exact attempt's output role without accessing the store.

        A skipped step's declared roles stay available and hold no artifacts, so
        a script can go on wiring later steps. Steps that receive only empty
        inputs are skipped in turn.

        Args:
            role: Output role name to reference.

        Returns:
            A source-bound reference usable by runs in the same store.

        Raises:
            ValueError: If the role is unavailable or the result was not loaded
                from its authoritative store.
        """
        roles = self.output_roles | self._skipped_outputs.keys()
        if role not in roles:
            available = ", ".join(sorted(roles)) or "(none)"
            msg = f"Output role '{role}' not available. Available roles: {available}"
            raise ValueError(msg)

        if self._source is None:
            msg = "Result is not bound to a source store; load it with pipeline.get_step()"
            raise ValueError(msg)
        if self.step_run_id != self._source.step_run_id:
            msg = "Result does not match its bound source attempt"
            raise ValueError(msg)

        return OutputReference(
            source=self._source,
            role=role,
            artifact_type=self.output_types.get(role)
            or self._skipped_outputs.get(role)
            or ArtifactTypes.ANY,
        )

    @property
    def has_failures(self) -> bool:
        """True if at least one item failed during this step."""
        return self.failed_count > 0

    @property
    def skip_reason(self) -> str | None:
        """Reason this step was skipped, if recorded in metadata."""
        reason = self.metadata.get("skip_reason")
        return reason if isinstance(reason, str) else None

    @model_validator(mode="after")
    def _validate_terminal_result(self) -> StepResult:
        """Enforce the terminal lifecycle and count invariants."""
        if self.status not in TERMINAL_STEP_STATUSES:
            msg = f"StepResult requires a terminal status, got {self.status.value!r}"
            raise ValueError(msg)
        if self.total_count != self.succeeded_count + self.failed_count:
            msg = "total_count must equal succeeded_count + failed_count"
            raise ValueError(msg)
        if any(key in self.metadata for key in ("cancelled", "skipped", "status")):
            msg = "Lifecycle facts must be represented by StepResult.status"
            raise ValueError(msg)

        if self.status == StepStatus.SUCCEEDED:
            if self.failed_count != 0:
                msg = "succeeded requires failed_count == 0"
                raise ValueError(msg)
            self._require_disposition()
            if (
                self.error is not None
                and self.cancellation_status != CancellationStatus.REJECTED
            ):
                msg = "succeeded carries an error only after rejected cancellation"
                raise ValueError(msg)
        elif self.status == StepStatus.PARTIAL:
            if self.succeeded_count == 0 or self.failed_count == 0:
                msg = "partial requires both successful and failed items"
                raise ValueError(msg)
            self._require_disposition()
        elif self.status == StepStatus.FAILED:
            if not self.error:
                msg = "failed requires an error"
                raise ValueError(msg)
            if self.disposition is not None:
                msg = "failed must not carry a disposition"
                raise ValueError(msg)
        elif self.status == StepStatus.CANCELLED:
            if self.total_count != 0:
                msg = "cancelled requires zero counts"
                raise ValueError(msg)
            if self.cancellation_status != CancellationStatus.CONFIRMED:
                msg = "cancelled requires confirmed cancellation"
                raise ValueError(msg)
            if self.disposition is not None:
                msg = "cancelled must not carry a disposition"
                raise ValueError(msg)
        elif self.status == StepStatus.SKIPPED:
            if self.total_count != 0:
                msg = "skipped requires zero counts"
                raise ValueError(msg)
            if self.disposition is not None or self.cancellation_status is not None:
                msg = "skipped cannot carry disposition or cancellation evidence"
                raise ValueError(msg)
            if self.error is not None:
                msg = "skipped must not carry an error"
                raise ValueError(msg)

        if self.status in {
            StepStatus.FAILED,
            StepStatus.CANCELLED,
            StepStatus.SKIPPED,
        } and (self.output_roles or self.output_types):
            msg = f"{self.status.value} must not expose outputs"
            raise ValueError(msg)

        if self.cancellation_status == CancellationStatus.REQUESTED:
            msg = "Terminal results cannot carry requested cancellation"
            raise ValueError(msg)
        if (
            self.cancellation_status == CancellationStatus.CONFIRMED
            and self.status != StepStatus.CANCELLED
        ):
            msg = "Confirmed cancellation requires cancelled status"
            raise ValueError(msg)
        if (
            self.cancellation_status == CancellationStatus.UNKNOWN
            and self.status != StepStatus.FAILED
        ):
            msg = "Unknown cancellation requires failed status"
            raise ValueError(msg)
        return self

    def _require_disposition(self) -> None:
        """Require an execution disposition for a usable output set."""
        if self.disposition is None:
            msg = f"{self.status.value} requires a disposition"
            raise ValueError(msg)

    model_config = {"frozen": True}
