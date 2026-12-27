"""Why the units of a step were reused or had to run."""

from __future__ import annotations

from enum import StrEnum

from pydantic import BaseModel, ConfigDict

# Framework-owned key of ``StepResult.metadata``.
CACHE_REUSE_KEY = "cache_reuse"


class MissReason(StrEnum):
    """Why one unit was not reused. Values name ``CacheReuse`` count fields."""

    DISABLED = "disabled"
    OPERATION_NOT_CACHEABLE = "operation_not_cacheable"
    SOFTWARE_NOT_QUALIFIED = "software_not_qualified"
    INPUTS_RECOMPUTED = "inputs_recomputed"
    STORE_READS_CHANGED = "store_reads_changed"
    NO_MATCH = "no_match"
    # A reusable result was found; the step stopped before recording the reuse.
    STOPPED_BEFORE_REUSE = "stopped_before_reuse"


_REASON_TEXT = {
    MissReason.DISABLED: "cache skipped",
    MissReason.OPERATION_NOT_CACHEABLE: "operation is not cacheable",
    MissReason.SOFTWARE_NOT_QUALIFIED: "software not recorded",
    MissReason.INPUTS_RECOMPUTED: "inputs recomputed",
    MissReason.STORE_READS_CHANGED: "store reads changed",
    MissReason.NO_MATCH: "no matching earlier result",
}


class CacheReuse(BaseModel):
    """Count the units of one step. The counts add up to the number of units.

    ``recomputed_inputs`` names the input roles behind ``inputs_recomputed``.
    """

    model_config = ConfigDict(extra="forbid")

    reused: int = 0
    disabled: int = 0
    operation_not_cacheable: int = 0
    software_not_qualified: int = 0
    inputs_recomputed: int = 0
    store_reads_changed: int = 0
    no_match: int = 0
    stopped_before_reuse: int = 0
    recomputed_inputs: tuple[str, ...] = ()

    def add(
        self, reason: MissReason, count: int = 1, *, roles: tuple[str, ...] = ()
    ) -> None:
        setattr(self, reason.value, getattr(self, reason.value) + count)
        if roles:
            self.recomputed_inputs = tuple(sorted({*self.recomputed_inputs, *roles}))

    def record_reuse(self) -> None:
        """Count a reusable unit as reused once the reuse is on record."""
        self.stopped_before_reuse -= 1
        self.reused += 1

    def describe(self) -> str:
        """Say in a few words why units ran; empty when none had to."""
        counts = {
            reason: getattr(self, reason.value)
            for reason in _REASON_TEXT
            if getattr(self, reason.value)
        }
        if not counts:
            return ""
        single = sum(counts.values()) == 1
        parts = []
        for reason, count in counts.items():
            text = _REASON_TEXT[reason]
            if reason == MissReason.INPUTS_RECOMPUTED:
                text += f" ({', '.join(self.recomputed_inputs)})"
            parts.append(text if single else f"{count:,} {text}")
        return "not reused: " + ", ".join(parts)
