"""Read current candidate output membership from exact completed terminal plans."""

from __future__ import annotations

from dataclasses import dataclass

from artisan.errors import StoreIntegrityError
from artisan.orchestration.engine.retained_step_results import read_scientific_outputs
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage.core.curator_reader import CuratorReader
from artisan.storage.core.retained_reader import AcceptedRole
from artisan.storage.core.step_history import (
    read_step_attempt,
    read_step_history,
    select_current_steps,
)
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_read import RetainedReadSnapshot
from artisan.storage.io.step_result_plan import StepResultPlan
from artisan.storage.io.terminal_plan import selected_terminal_plan


@dataclass(frozen=True)
class StepAttemptOutputs:
    """An exact bound attempt and its ordered accepted output occurrences.

    A later retry may supersede this attempt at its logical step position.
    """

    state: StepState
    outputs: tuple[AcceptedRole, ...]


def read_current_step_outputs(
    committer: RetainedCommitter, step_run_id: str
) -> tuple[AcceptedRole, ...]:
    """Read ordered outputs bound to the supplied exact terminal attempt."""
    with committer._read_snapshot() as read:
        return read_exact_step_outputs(read, step_run_id).outputs


def read_exact_step_outputs(
    read: RetainedReadSnapshot, step_run_id: str
) -> StepAttemptOutputs:
    """Read the exact producer and its ordered membership under the caller's proof."""
    state = read_step_attempt(read, step_run_id).state
    return StepAttemptOutputs(state, _read_terminal_outputs(read, state))


def read_recorded_step_outputs(
    read: RetainedReadSnapshot, step_run_id: str
) -> StepAttemptOutputs:
    """Read the exact producer and its membership without any artifact content."""
    state = read_step_attempt(read, step_run_id).state
    return StepAttemptOutputs(state, _read_terminal_outputs(read, state, recorded=True))


def _read_terminal_outputs(
    read: RetainedReadSnapshot, state: StepState, *, recorded: bool = False
) -> tuple[AcceptedRole, ...]:
    plan = selected_terminal_plan(read, state.step_run_id)
    _require_terminal(state)
    if isinstance(plan, StepResultPlan):
        return read_scientific_outputs(plan, read, state, recorded=recorded)
    if plan is not None:
        reader = CuratorReader(read.committer)
        owner = state.step_run_id, plan.plan_digest
        outputs = (
            reader._recorded_outputs(*owner, read)
            if recorded
            else reader._read_result(*owner, read).outputs
        )
        succeeded = state.status in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}
        return outputs if succeeded else ()
    if state.status in {StepStatus.FAILED, StepStatus.CANCELLED, StepStatus.SKIPPED}:
        return ()
    msg = "Successful step has no completed result membership"
    raise StoreIntegrityError(msg)


def read_source_run_outputs(
    committer: RetainedCommitter,
    *,
    pipeline_run_id: str,
    step_number: int,
    include_prior_steps: bool = False,
) -> tuple[StepAttemptOutputs, ...]:
    """Freeze latest attempts at an explicit run boundary, then read exact plans."""
    if not pipeline_run_id.strip() or step_number < 0:
        msg = "Source selection needs an explicit run and nonnegative step number"
        raise ValueError(msg)
    with committer._read_snapshot() as read:
        _, attempts = read_step_history(read)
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
            StepAttemptOutputs(state, _read_terminal_outputs(read, state))
            for state in selected
        )


def _require_terminal(state: StepState) -> None:
    if state.status in {StepStatus.PENDING, StepStatus.RUNNING}:
        msg = "Current source attempt is not terminal"
        raise StoreIntegrityError(msg)
