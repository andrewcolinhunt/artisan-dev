"""Same-pipeline crash recovery and fail-closed staged done.json adoption."""

from __future__ import annotations

import json
from collections import Counter

from artisan.errors import StoreIntegrityError
from artisan.orchestration.engine.retained_step_results import RetainedStepResults
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.schemas.composites.plan import ExecutionRecipe
from artisan.schemas.enums import FailurePolicy
from artisan.schemas.orchestration.step_lifecycle import (
    CancellationStatus,
    StepStatus,
)
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage.core.step_history import read_step_history
from artisan.storage.io.ownership_resolution import (
    is_valid_ownership_resolution,
    read_all_ownership_resolutions,
)
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.seal_adoption import (
    adopt_step_staged_units,
    reconstruct_infrastructure_error,
    summarize_step_units,
)


def recover_pipeline_results(
    committer: RetainedCommitter,
    *,
    pipeline_run_id: str,
    staging_root: str | None = None,
    preserve_staging: bool = False,
) -> tuple[StepState, ...]:
    """Adopt complete same-pipeline done.json markers and close fully settled steps.

    Strictly scoped to ``pipeline_run_id`` — never touches other pipelines'
    staging directories. If unsettled units remain after adoption (or
    ``cancellation_status == UNKNOWN``), leaves the step non-terminal so callers
    fail closed rather than racing with remote workers.
    """
    if not pipeline_run_id.strip():
        msg = "Pipeline recovery requires an explicit run identity"
        raise ValueError(msg)
    tracker = RetainedStepTracker(committer, pipeline_run_id)
    with committer._lock:
        states = _run_attempts(committer, pipeline_run_id)
        if not states:
            msg = "No step attempts found for the selected pipeline run"
            raise ValueError(msg)
        ordered = sorted(states, key=lambda item: (item.step_number, item.timestamp))
        finished_running: list[StepState] = []
        for state in ordered:
            if state.status != StepStatus.RUNNING:
                continue
            if (
                staging_root is None
                or not committer.holds_writer_lock
                or state.cancellation_status is not None
                or not state.recipe_json
                or state.total_units is None
            ):
                continue
            finished = _adopt_and_publish_running_step(
                committer,
                tracker,
                state,
                staging_root=staging_root,
                preserve_staging=preserve_staging,
            )
            if finished is not None:
                finished_running.append(finished)
        _close_queued_pending_steps(
            committer,
            tracker,
            pipeline_run_id,
            finished_running,
            staging_root=staging_root,
        )
        return _run_attempts(committer, pipeline_run_id)


def _adopt_and_publish_running_step(
    committer: RetainedCommitter,
    tracker: RetainedStepTracker,
    state: StepState,
    *,
    staging_root: str,
    preserve_staging: bool,
) -> StepState | None:
    pre = summarize_step_units(committer, state)
    if pre.unsettled_indices:
        adoption = adopt_step_staged_units(
            committer, state, staging_root, preserve_staging=preserve_staging
        )
        if adoption.refused_markers:
            details = "; ".join(adoption.refused_markers)
            msg = (
                f"Refused invalid staged delivery for step {state.step_number} "
                f"'{state.step_name}' ({state.step_run_id}): {details}"
            )
            raise StoreIntegrityError(msg)
    post = summarize_step_units(committer, state)
    if post.unsettled_indices:
        return None
    assert state.recipe_json is not None
    recipe = ExecutionRecipe.model_validate_json(state.recipe_json)
    policy = _failure_policy(state)
    infra_error = reconstruct_infrastructure_error(committer, state.step_run_id)
    RetainedStepResults(tracker).publish_step_result(
        state.step_run_id,
        recipe=recipe,
        failures={},
        duration_seconds=None,
        failure_policy=policy,
        infrastructure_error=infra_error,
    )
    return tracker.current_state(state.step_run_id)


def _close_queued_pending_steps(
    committer: RetainedCommitter,
    tracker: RetainedStepTracker,
    pipeline_run_id: str,
    finished_running: list[StepState],
    *,
    staging_root: str | None,
) -> None:
    if not finished_running or staging_root is None or not committer.holds_writer_lock:
        return
    post_states = _run_attempts(committer, pipeline_run_id)
    resolutions = read_all_ownership_resolutions(committer.delta_root, committer.fs)
    for state in post_states:
        if state.status == StepStatus.RUNNING:
            return
        if state.cancellation_status == CancellationStatus.UNKNOWN and not (
            is_valid_ownership_resolution(resolutions.get(state.step_run_id), state)
        ):
            return
    pending = [state for state in post_states if state.status == StepStatus.PENDING]
    if not pending:
        return
    cutoff = max(state.step_number for state in finished_running)
    counts_by_step = Counter(state.step_number for state in post_states)
    for state in pending:
        if (
            state.step_number <= cutoff
            or counts_by_step[state.step_number] != 1
            or state.cancellation_status is not None
            or state.recipe_json is not None
        ):
            return
    for state in sorted(pending, key=lambda item: item.step_number):
        tracker.skip_pending(state.step_run_id, skip_reason="controller_interrupted")


def _run_attempts(
    committer: RetainedCommitter, pipeline_run_id: str
) -> tuple[StepState, ...]:
    _, attempts = read_step_history(committer)
    return tuple(
        state for state in attempts if state.pipeline_run_id == pipeline_run_id
    )


def _failure_policy(state: StepState) -> FailurePolicy:
    try:
        opts = json.loads(state.compute_options_json)
        raw = opts.get("failure_policy")
        if raw:
            return FailurePolicy(raw)
    except (ValueError, TypeError):
        pass
    return FailurePolicy.CONTINUE
