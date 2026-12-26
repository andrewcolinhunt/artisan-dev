"""Complete selected pipeline publications without retrying scientific work."""

from __future__ import annotations

from artisan.errors import StoreIntegrityError
from artisan.orchestration.engine.retained_curator import CuratorResults
from artisan.orchestration.engine.retained_step_results import RetainedStepResults
from artisan.orchestration.engine.retained_step_tracker import (
    RetainedStepTracker,
)
from artisan.schemas.execution.admission import AdmissionReference
from artisan.schemas.execution.step_admission import ADMISSION_DIGEST, StepAdmission
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage.core.step_history import read_step_history
from artisan.storage.core.table_schemas import require_registered_tables
from artisan.storage.io.admission import read_admission_record
from artisan.storage.io.input_registration import recover_input_registration
from artisan.storage.io.input_registration_plan import read_input_registration
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.step_result_plan import (
    StepResultPlan,
    validate_unit_admission,
)
from artisan.storage.io.terminal_plan import read_terminal_plan


def recover_pipeline_results(
    committer: RetainedCommitter,
    *,
    pipeline_run_id: str,
    staging_root: str,
    preserve_staging: bool = False,
) -> tuple[StepState, ...]:
    """Finish this run's durable selections under exclusive controller ownership.

    Recover input registrations, already claimed deliveries, and selected terminal
    plans through their existing authorities. Unselected seals confer no authority.
    An unfinished step without a terminal plan remains unfinished, including after
    its independently selected unit results finish publication. The caller must
    resolve that ownership before resuming submissions.

    Returns:
        Every current attempt in the selected run, including older unresolved
        attempts hidden by a newer attempt at the same step number.

    Raises:
        ValueError: If the run identity is empty or has no recorded attempts.
        ApplicationRegistrationError: If the run wrote artifacts of a type that is
            not registered. Nothing is recovered in that case.
        StoreIntegrityError: If selected evidence conflicts or fails verification.
    """
    if not pipeline_run_id.strip():
        message = "Pipeline recovery requires an explicit run identity"
        raise ValueError(message)
    tracker = RetainedStepTracker(committer, pipeline_run_id)
    with committer._lock:
        states = _run_attempts(committer, pipeline_run_id)
        if not states:
            message = "No step attempts found for the selected pipeline run"
            raise ValueError(message)
        _require_run_types(committer, states)
        for state in states:
            _recover_attempt(committer, tracker, state, staging_root, preserve_staging)
        return _run_attempts(committer, pipeline_run_id)


def _run_attempts(
    committer: RetainedCommitter, pipeline_run_id: str
) -> tuple[StepState, ...]:
    with committer._read_snapshot() as read:
        _, attempts = read_step_history(read)
    return tuple(
        state for state in attempts if state.pipeline_run_id == pipeline_run_id
    )


def _require_run_types(
    committer: RetainedCommitter, states: tuple[StepState, ...]
) -> None:
    attempts = {state.step_run_id for state in states}
    with committer._read_snapshot() as read:
        require_registered_tables(
            table.table_path
            for plan in read.control_plans()
            if plan.step_run_id in attempts
            for table in plan.tables
        )


def _recover_attempt(
    committer: RetainedCommitter,
    tracker: RetainedStepTracker,
    state: StepState,
    staging_root: str,
    preserve_staging: bool,
) -> None:
    step_run_id = state.step_run_id
    terminal = read_terminal_plan(committer.delta_root, step_run_id, committer.fs)
    registration = read_input_registration(
        committer.delta_root, step_run_id, committer.fs
    )
    if registration is not None:
        if (registration.step_number, registration.operation_name) != (
            state.step_number,
            state.step_name,
        ):
            message = "Input registration differs from its pipeline step owner"
            raise StoreIntegrityError(message)
        recover_input_registration(committer, step_run_id)
    if ADMISSION_DIGEST in state.metadata:
        _recover_winners(
            committer, tracker.read_admission(step_run_id), preserve_staging
        )
    if isinstance(terminal, StepResultPlan):
        RetainedStepResults(tracker).recover(step_run_id)
    elif terminal is not None:
        CuratorResults(
            tracker, staging_root, preserve_staging=preserve_staging
        ).recover(step_run_id)


def _recover_winners(
    committer: RetainedCommitter, admission: StepAdmission, preserve_staging: bool
) -> None:
    assignments = tuple(item.attempt.assignment for item in admission.assignments)
    states = committer.journal.states(assignments)
    for initial in admission.assignments:
        identity = initial.attempt.assignment
        selected = states[identity]
        if selected is None:
            message = "Pipeline admission has no matching assignment journal owner"
            raise StoreIntegrityError(message)
        reference = AdmissionReference(
            attempt=selected.attempt, record_digest=selected.admission_digest
        )
        validate_unit_admission(initial, reference)
        record = read_admission_record(
            reference, delta_root=committer.delta_root, fs=committer.fs
        )
        if record.step_number != admission.step_number:
            message = "Selected assignment has another outer step number"
            raise StoreIntegrityError(message)
        if selected.winner is not None:
            committer.recover(identity, preserve_staging=preserve_staging)
