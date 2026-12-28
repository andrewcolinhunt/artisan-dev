"""Controller decisions ordering admission, cancellation, winner and cache reuse."""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from artisan.schemas.execution.assignment import (
    AssignmentAttempt,
    ContentDigest,
    DeliveryIdentity,
    SealedDelivery,
)

type CancelKind = Literal[
    "failure", "infrastructure", "step_cancel", "whole_step_reuse"
]


class AssignmentDecision(BaseModel):
    """One immutable decision in a logical unit's contiguous journal."""

    model_config = ConfigDict(
        extra="forbid", frozen=True, revalidate_instances="always"
    )

    sequence: int = Field(ge=0, strict=True)
    action: Literal["admit", "cancel", "claim", "reuse"]
    attempt: AssignmentAttempt
    admission_digest: ContentDigest
    winner: SealedDelivery | None = None
    cache_source: SealedDelivery | None = None
    cancel_reason: str | None = Field(default=None, min_length=1, strict=True)
    cancel_kind: CancelKind | None = None
    failed_delivery: DeliveryIdentity | None = None

    @model_validator(mode="after")
    def _validate_winner(self) -> AssignmentDecision:
        if (self.action == "claim") != (self.winner is not None):
            msg = "Only a winner claim must contain a sealed delivery"
            raise ValueError(msg)
        if self.winner is not None and self.winner.delivery.attempt != self.attempt:
            msg = "Winner claim and sealed delivery must name the same attempt"
            raise ValueError(msg)
        if (self.action == "reuse") != (self.cache_source is not None):
            msg = "Only a reuse decision must contain a cache source"
            raise ValueError(msg)
        if self.cache_source is not None and (
            self.attempt.replay_of_execution_run_id is not None
            or self.cache_source.delivery.attempt.replay_of_execution_run_id is not None
        ):
            msg = "Diagnostic assignments cannot participate in ordinary reuse"
            raise ValueError(msg)
        if self.action == "cancel":
            if self.cancel_reason is None or self.cancel_kind is None:
                msg = "Cancellation decisions require a reason and kind"
                raise ValueError(msg)
        elif (
            self.cancel_reason is not None
            or self.cancel_kind is not None
            or self.failed_delivery is not None
        ):
            msg = "Only cancellation decisions may carry cancellation details"
            raise ValueError(msg)
        if self.failed_delivery is not None:
            if self.cancel_kind != "failure":
                msg = "Failed delivery identity requires cancel_kind='failure'"
                raise ValueError(msg)
            if self.failed_delivery.attempt != self.attempt:
                msg = "Failed delivery must name the cancelled attempt"
                raise ValueError(msg)
        return self
