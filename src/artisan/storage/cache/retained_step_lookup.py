"""Whole-step cache lookup over orchestration/steps and orchestration/units."""

from __future__ import annotations

import json
from collections.abc import Callable, Sequence
from dataclasses import dataclass

import polars as pl

from artisan.schemas.enums import CachePolicy, TablePath
from artisan.schemas.orchestration.step_lifecycle import StepDisposition, StepStatus
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage.core.step_history import read_step_history
from artisan.storage.io.retained_commit import RetainedCommitter


@dataclass(frozen=True)
class SourceStepUnit:
    """One ordered historical unit from a matched whole-step cache candidate."""

    unit_index: int
    unit_id: str
    origin_unit_id: str
    status: str  # "completed" | "reused" | "failed"
    match_key: str
    output_roles: tuple[str, ...]
    error: str | None


@dataclass(frozen=True)
class WholeStepCacheHit:
    """Matched historical step and its ordered unit outcomes (including failures)."""

    cache_policy: CachePolicy
    source_state: StepState
    source_units: tuple[SourceStepUnit, ...]


def eligible_step_status(status: StepStatus, policy: CachePolicy) -> bool:
    """Return whether ``status`` qualifies for whole-step reuse under ``policy``."""
    return status == StepStatus.SUCCEEDED or (
        policy == CachePolicy.STEP_COMPLETED and status == StepStatus.PARTIAL
    )


def lookup_completed_step(
    *,
    step_run_id: str,
    step_number: int,
    keys: Sequence[str | None],
    cache_policy: CachePolicy,
    committer: RetainedCommitter,
    check_cancelled: Callable[[], None],
) -> WholeStepCacheHit | None:
    """Find the newest eligible historical step with an identical ordered match_key tuple."""
    if not keys or None in keys:
        return None
    wanted = tuple(keys)
    check_cancelled()
    _, attempts = read_step_history(committer)
    candidates = sorted(
        (
            state
            for state in attempts
            if state.step_run_id != step_run_id
            and state.step_number == step_number
            and state.replay_of_execution_run_id is None
            and eligible_step_status(state.status, cache_policy)
        ),
        key=lambda state: (state.timestamp, state.step_run_id),
        reverse=True,
    )
    if not candidates:
        return None
    candidate_ids = [state.step_run_id for state in candidates]
    units_df = (
        committer.scan_table(TablePath.UNITS)
        .filter(pl.col("step_run_id").is_in(candidate_ids))
        .sort("unit_index")
        .collect()
    )
    if units_df.is_empty():
        return None
    by_step = units_df.partition_by("step_run_id", as_dict=True)
    for state in candidates:
        check_cancelled()
        group = by_step.get((state.step_run_id,))
        if group is None or group.height != len(wanted):
            continue
        rows = group.to_dicts()
        if [int(r["unit_index"]) for r in rows] != list(range(len(wanted))):
            continue
        if any(
            not r["software_cacheable"]
            or r["read_beyond_inputs"]
            or r["status"] not in {"completed", "reused", "failed", "cancelled"}
            for r in rows
        ):
            continue
        if tuple(r["match_key"] for r in rows) != wanted:
            continue
        source_units = tuple(
            SourceStepUnit(
                unit_index=int(r["unit_index"]),
                unit_id=r["unit_id"],
                origin_unit_id=r["reused_from_unit_id"] or r["unit_id"],
                status=r["status"],
                match_key=r["match_key"],
                output_roles=tuple(json.loads(r["output_roles_json"])),
                error=r["error"],
            )
            for r in rows
        )
        return WholeStepCacheHit(
            cache_policy=cache_policy,
            source_state=state,
            source_units=source_units,
        )
    return None


def reused_step_result(
    source: StepState,
    *,
    step_run_id: str,
    step_number: int,
    step_name: str,
    duration_seconds: float | None,
) -> StepResult:
    """Build a cache-hit StepResult preserving historical counts, outputs, and partial error."""
    from artisan.schemas.execution.cache_reuse import CACHE_REUSE_KEY

    metadata = {
        key: value
        for key, value in source.metadata.items()
        if key not in {"timings", CACHE_REUSE_KEY}
    }
    return StepResult(
        step_name=step_name,
        step_number=step_number,
        status=source.status,
        disposition=StepDisposition.CACHE_HIT,
        cancellation_status=None,
        error=source.error if source.status == StepStatus.PARTIAL else None,
        total_count=source.total_count or 0,
        succeeded_count=source.succeeded_count or 0,
        failed_count=source.failed_count or 0,
        output_roles=source.output_roles,
        output_types=source.output_types,
        duration_seconds=duration_seconds,
        metadata=metadata,
        step_run_id=step_run_id,
    )
