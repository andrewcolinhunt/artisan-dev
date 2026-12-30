"""Timing observations under flat outer execution membership."""

from __future__ import annotations

from typing import Any

from artisan.orchestration.engine.retained_execution_query import (
    ExecutionMembership,
    _execution_membership,
)
from artisan.schemas.orchestration.step_lifecycle import StepDisposition, StepStatus
from artisan.storage.core.fixed_store_view import FixedStoreView
from artisan.storage.core.step_history import (
    read_step_history,
    select_current_steps,
)
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.visualization.retained_inspect import (
    _execution_commands,
    _scientific_diagnostics,
)
from artisan.visualization.timing import (
    PipelineTimings,
    _aggregate_invocation_timings,
    _timing_values,
)


def read_retained_timings(
    committer: RetainedCommitter, *, pipeline_run_id: str | None = None
) -> PipelineTimings:
    """Read fresh successful outer observations from current usable steps."""
    view = FixedStoreView(committer, committer.capture_snapshot())
    _, attempts = read_step_history(view)
    states = [
        state
        for state in select_current_steps(attempts, pipeline_run_id)
        if state.status in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}
    ]
    if not states:
        msg = "No usable terminal steps found"
        raise ValueError(msg)
    executions: dict[str, list[dict[str, Any]]] = {}
    for member in _execution_membership(committer, view, states):
        source = member.source
        if member.cache_hit or source.is_failed:
            continue
        executions.setdefault(member.state.step_run_id, []).append(
            _observations(committer, member)
        )
    return PipelineTimings(
        {
            "pipeline_run_id": states[0].pipeline_run_id,
            "steps": [
                {
                    "step_number": state.step_number,
                    "step_name": state.step_name,
                    "duration_seconds": state.duration_seconds,
                    "timings": {}
                    if state.disposition == StepDisposition.CACHE_HIT
                    else _timing_values(state.metadata.get("timings")),
                    "executions": executions.get(state.step_run_id, []),
                }
                for state in states
            ],
        }
    )


def _observations(
    committer: RetainedCommitter, member: ExecutionMembership
) -> dict[str, Any]:
    source = member.source
    diagnostic = _scientific_diagnostics(committer, source)
    execution_id = source.unit_id
    return {
        "execution_run_id": execution_id,
        "operation_name": source.recipe.definition.name,
        "unit_index": member.unit_index,
        "duration_seconds": (
            diagnostic.duration_seconds
            if diagnostic is not None
            else source.duration_seconds
        ),
        "diagnostics_status": (
            "unavailable"
            if diagnostic is None
            else "partial"
            if diagnostic.omitted_invocations
            else "complete"
        ),
        "omitted_invocations": (
            diagnostic.omitted_invocations if diagnostic is not None else None
        ),
        "invocations": [
            item.model_dump(
                mode="json",
                include={
                    "invocation_id",
                    "call_path",
                    "operation_name",
                    "operation_version",
                    "duration_seconds",
                    "timings",
                    "succeeded",
                    "cleanup",
                },
            )
            for item in diagnostic.invocations
        ]
        if diagnostic is not None
        else [],
        "timings": _aggregate_invocation_timings(diagnostic),
        "commands": _execution_commands(execution_id, diagnostic).model_dump(
            mode="json"
        ),
    }
