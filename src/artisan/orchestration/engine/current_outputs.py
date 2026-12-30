"""Read ordered accepted output occurrences for terminal step attempts."""

from __future__ import annotations

from dataclasses import dataclass

from artisan.errors import StoreIntegrityError
from artisan.orchestration.engine.retained_step_results import read_scientific_outputs
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage.core.fixed_store_view import FixedStoreView
from artisan.storage.core.retained_reader import AcceptedRole
from artisan.storage.core.step_history import (
    read_step_attempt,
    read_step_history,
    select_current_steps,
)
from artisan.storage.io.retained_commit import RetainedCommitter


@dataclass(frozen=True)
class StepAttemptOutputs:
    """An exact terminal attempt and its ordered accepted output occurrences."""

    state: StepState
    outputs: tuple[AcceptedRole, ...]


def read_current_step_outputs(
    committer: RetainedCommitter, step_run_id: str
) -> tuple[AcceptedRole, ...]:
    """Read ordered outputs bound to ``step_run_id``."""
    return read_exact_step_outputs(committer, step_run_id).outputs


def read_exact_step_outputs(
    committer: RetainedCommitter,
    step_run_id: str,
    *,
    view: FixedStoreView | None = None,
    recorded: bool = False,
) -> StepAttemptOutputs:
    """Read exact step attempt state and ordered output occurrences."""
    if view is None:
        view = FixedStoreView(committer, committer.capture_snapshot())
    state = read_step_attempt(view, step_run_id).state
    return StepAttemptOutputs(
        state, _read_terminal_outputs(committer, view, state, recorded=recorded)
    )


def _read_terminal_outputs(
    committer: RetainedCommitter,
    view: FixedStoreView,
    state: StepState,
    *,
    recorded: bool = False,
) -> tuple[AcceptedRole, ...]:
    _require_terminal(state)
    if state.status in {StepStatus.FAILED, StepStatus.CANCELLED, StepStatus.SKIPPED}:
        return ()
    return read_scientific_outputs(committer, state, view=view, recorded=recorded)


def read_source_run_outputs(
    committer: RetainedCommitter,
    *,
    pipeline_run_id: str,
    step_number: int,
    include_prior_steps: bool = False,
) -> tuple[StepAttemptOutputs, ...]:
    """Freeze latest attempts at an explicit run boundary and read their outputs."""
    if not pipeline_run_id.strip() or step_number < 0:
        msg = "Source selection needs an explicit run and nonnegative step number"
        raise ValueError(msg)
    view = FixedStoreView(committer, committer.capture_snapshot())
    _, attempts = read_step_history(view)
    states = select_current_steps(attempts, pipeline_run_id)
    if not any(state.step_number == step_number for state in states):
        msg = "Requested source run has no step at the selected boundary"
        raise ValueError(msg)
    selected = tuple(
        state
        for state in states
        if state.step_number == step_number
        or (include_prior_steps and state.step_number < step_number)
    )
    for state in selected:
        _require_terminal(state)
    return tuple(
        StepAttemptOutputs(state, _read_terminal_outputs(committer, view, state))
        for state in selected
    )


def _require_terminal(state: StepState) -> None:
    if state.status in {StepStatus.PENDING, StepStatus.RUNNING}:
        msg = "Current source attempt is not terminal"
        raise StoreIntegrityError(msg)
