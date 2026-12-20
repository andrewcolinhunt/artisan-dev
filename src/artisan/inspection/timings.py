"""Bounded run timing summaries, phase stats, and outer execution membership."""

from __future__ import annotations

import math
from datetime import datetime
from typing import Any

from pydantic import StrictInt

from artisan.inspection._boundary import validate_int_range
from artisan.inspection._pagination import paginate
from artisan.orchestration.engine.retained_execution_query import _execution_membership
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.orchestration.step_lifecycle import StepDisposition, StepStatus
from artisan.storage.core.execution_source import (
    CuratorExecutionSource,
    FailedScientificExecutionSource,
    ScientificExecutionSource,
)
from artisan.storage.core.step_history import read_step_history, select_current_steps
from artisan.storage.io.retained_store import open_configured_store
from artisan.visualization._read import select_step_attempt
from artisan.visualization.retained_inspect import _scientific_diagnostics
from artisan.visualization.timing import _parse_timings, _timing_values


def run_timings_payload(
    root: str,
    *,
    pipeline_run_id: str,
    view: str = "steps",
    step_name: str | None = None,
    step_number: int | None = None,
    step_run_id: str | None = None,
    limit: StrictInt = 50,
    cursor: str | None = None,
    files_root: str | None = None,
    storage: StorageConfig | None = None,
) -> dict[str, Any]:
    """Read step timings, execution phase stats, or outer execution membership."""
    validate_int_range(limit, field="limit", minimum=1, maximum=100)
    committer = open_configured_store(root, files_root=files_root, storage=storage)

    has_step_filter = (
        step_name is not None or step_number is not None or step_run_id is not None
    )
    resolved_name = step_name
    resolved_number = step_number
    resolved_run_id = step_run_id

    with committer._read_snapshot() as snapshot:
        _, attempts = read_step_history(snapshot)
        if has_step_filter:
            state = select_step_attempt(
                attempts,
                pipeline_run_id=pipeline_run_id,
                step_name=step_name,
                step_number=step_number,
                step_run_id=step_run_id,
                allow_missing=True,
            )
            states = [state] if state is not None else []
            if state is not None:
                resolved_name = state.step_name
                resolved_number = state.step_number
                resolved_run_id = state.step_run_id
        else:
            states = select_current_steps(attempts, pipeline_run_id)

        if view == "steps":
            rows = [
                {
                    "step_number": state.step_number,
                    "step_name": state.step_name,
                    "step_run_id": state.step_run_id,
                    "status": state.status.value,
                    "disposition": state.disposition.value
                    if state.disposition is not None
                    else None,
                    "duration_seconds": state.duration_seconds,
                    "timings": {}
                    if state.disposition == StepDisposition.CACHE_HIT
                    else _timing_values(state.metadata.get("timings")),
                }
                for state in states
            ]
        elif view == "execution_stats":
            rows = _execution_stats_rows(committer, snapshot, states)
        else:
            rows = _execution_membership_rows(committer, snapshot, states)

    header = {"pipeline_run_id": pipeline_run_id, "view": view}
    arguments: dict[str, Any] = {
        "pipeline_run_id": pipeline_run_id,
        "view": view,
        "step_name": resolved_name,
        "step_number": resolved_number,
        "step_run_id": resolved_run_id,
    }
    return paginate(
        rows,
        limit,
        cursor,
        capability="get_run_timings",
        arguments=arguments,
        scope=root,
        header=header,
        hint="Filter to a single step with step_name or step_number.",
    )


def _execution_stats_rows(
    committer: Any, snapshot: Any, states: list[Any]
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for state in states:
        if state.status not in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}:
            continue
        phase_samples: dict[str, list[float]] = {}
        total_fresh = 0
        for member in _execution_membership(snapshot, [state]):
            source = member.source
            if member.cache_hit or isinstance(source, FailedScientificExecutionSource):
                continue
            if (
                isinstance(source, CuratorExecutionSource)
                and not source.execution_record["success"]
            ):
                continue
            total_fresh += 1
            if isinstance(source, CuratorExecutionSource):
                timings = _parse_timings(source.execution_record["metadata"])
            else:
                diagnostic = _scientific_diagnostics(committer, source)
                timings = _aggregate_invocation_timings(diagnostic)
            for phase, value in timings.items():
                if math.isfinite(value):
                    phase_samples.setdefault(phase, []).append(value)

        for phase in sorted(phase_samples):
            samples = phase_samples[phase]
            observed = len(samples)
            mean = sum(samples) / observed
            if observed == 1:
                std = 0.0
            else:
                variance = sum((x - mean) ** 2 for x in samples) / (observed - 1)
                std = math.sqrt(variance)
            rows.append(
                {
                    "step_number": state.step_number,
                    "step_name": state.step_name,
                    "step_run_id": state.step_run_id,
                    "phase": phase,
                    "mean": mean,
                    "std": std,
                    "min": min(samples),
                    "max": max(samples),
                    "observed_count": observed,
                    "total_count": total_fresh,
                }
            )
    return rows


def _aggregate_invocation_timings(diagnostic: Any) -> dict[str, float]:
    if diagnostic is None:
        return {}
    totals: dict[str, float] = {}
    for invocation in diagnostic.invocations:
        for phase, duration in invocation.timings.items():
            totals[phase] = totals.get(phase, 0.0) + float(duration)
    return totals


def _execution_membership_rows(
    committer: Any, snapshot: Any, states: list[Any]
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for member in _execution_membership(snapshot, states):
        source = member.source
        if isinstance(source, CuratorExecutionSource):
            record = source.execution_record
            execution_run_id = str(record["execution_run_id"])
            operation_name = source.admission.operation_name
            outcome = "success" if record["success"] else "failed"
            start, end = record["timestamp_start"], record["timestamp_end"]
            duration = (
                (end - start).total_seconds()
                if isinstance(start, datetime) and isinstance(end, datetime)
                else None
            )
            diag_status = "complete" if duration is not None else "unavailable"
            gpu_host = None
            execution_resources = None
        else:
            diagnostic = _scientific_diagnostics(committer, source)
            if isinstance(source, ScientificExecutionSource):
                execution_run_id = source.plan.receipt.delivery.delivery_id
                fallback_outcome = "success"
            else:
                assert source.unit.failed_delivery is not None
                execution_run_id = source.unit.failed_delivery.delivery_id
                fallback_outcome = "science"
            operation_name = source.admission.recipe.definition.name
            outcome = diagnostic.outcome if diagnostic is not None else fallback_outcome
            duration = diagnostic.duration_seconds if diagnostic is not None else None
            diag_status = (
                "unavailable"
                if diagnostic is None
                else "partial"
                if diagnostic.omitted_invocations
                else "complete"
            )
            gpu_host = (
                diagnostic.gpu_host.model_dump(mode="json")
                if diagnostic is not None and diagnostic.gpu_host is not None
                else None
            )
            execution_resources = (
                diagnostic.execution_resources.model_dump(mode="json")
                if diagnostic is not None and diagnostic.execution_resources is not None
                else None
            )

        rows.append(
            {
                "step_number": member.state.step_number,
                "step_name": member.state.step_name,
                "step_run_id": member.state.step_run_id,
                "execution_run_id": execution_run_id,
                "operation_name": operation_name,
                "unit_index": member.unit_index,
                "cache_hit": member.cache_hit,
                "outcome": outcome,
                "duration_seconds": duration,
                "diagnostics_status": diag_status,
                "gpu_host": gpu_host,
                "execution_resources": execution_resources,
            }
        )
    return rows
