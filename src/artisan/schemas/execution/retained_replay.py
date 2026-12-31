"""Optional replay configuration and diagnostic records keyed by unit_id."""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from artisan.schemas.execution.assignment import (
    ContentDigest,
    DeliveryIdentity,
    SoftwareDigest,
)


class _ReplayModel(BaseModel):
    model_config = ConfigDict(
        extra="forbid", frozen=True, revalidate_instances="always"
    )


class RetainedReplayConfiguration(_ReplayModel):
    """Capture required runtime keys without persisting injected values.

    An available configuration with no keys is a captured empty configuration.
    Missing capture does not imply that replay can run without replacements.
    """

    domain: Literal["artisan.retained-replay-configuration"] = (
        "artisan.retained-replay-configuration"
    )
    unit_id: ContentDigest
    status: Literal["available", "unavailable"]
    required_runtime_keys: tuple[
        Annotated[str, Field(pattern=r"^[A-Za-z_][A-Za-z0-9_]*$", strict=True)], ...
    ] = ()
    unavailable_reason: str | None = None

    @model_validator(mode="after")
    def _validate_capture(self) -> RetainedReplayConfiguration:
        keys = self.required_runtime_keys
        if list(keys) != sorted(set(keys)) or any(not key for key in keys):
            msg = "Replay runtime keys must be nonempty, unique and sorted"
            raise ValueError(msg)
        if (self.status == "unavailable") != bool(self.unavailable_reason):
            msg = "Unavailable replay configuration requires an explicit reason"
            raise ValueError(msg)
        if self.status == "unavailable" and keys:
            msg = "Unavailable replay configuration cannot claim captured runtime keys"
            raise ValueError(msg)
        return self


class RetainedReplayDiagnostic(_ReplayModel):
    """Preserve source and selected identities without asserting equivalence."""

    domain: Literal["artisan.retained-replay-diagnostic"] = (
        "artisan.retained-replay-diagnostic"
    )
    source_unit_id: ContentDigest
    source_recipe_digest: ContentDigest
    source_software_digest: SoftwareDigest
    selected_recipe_digest: ContentDigest
    selected_software_digest: SoftwareDigest
    allow_code_change: bool = Field(strict=True)

    @model_validator(mode="after")
    def _validate_selection(self) -> RetainedReplayDiagnostic:
        if not self.allow_code_change and (
            self.source_recipe_digest != self.selected_recipe_digest
            or self.source_software_digest != self.selected_software_digest
        ):
            msg = "Changed replay identity requires explicit changed-code selection"
            raise ValueError(msg)
        return self


class RetainedReplayDiagnosticRecord(_ReplayModel):
    """Bind optional changed-code evidence to its own diagnostic result only."""

    domain: Literal["artisan.retained-replay-result"] = "artisan.retained-replay-result"
    delivery: DeliveryIdentity
    diagnostic: RetainedReplayDiagnostic

    @model_validator(mode="after")
    def _validate_owner(self) -> RetainedReplayDiagnosticRecord:
        attempt = self.delivery.attempt
        if (
            attempt.replay_of_execution_run_id != self.diagnostic.source_unit_id
            or attempt.recipe_digest != self.diagnostic.selected_recipe_digest
            or attempt.software_digest != self.diagnostic.selected_software_digest
            or self.delivery.delivery_id == self.diagnostic.source_unit_id
        ):
            msg = "Replay diagnostic does not match its diagnostic result owner"
            raise ValueError(msg)
        return self
