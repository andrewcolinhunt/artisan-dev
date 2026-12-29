"""Complete selected pipeline publications and adopt verified staged seals."""

from __future__ import annotations

from collections import Counter

from artisan.errors import StoreIntegrityError
from artisan.orchestration.engine.retained_step_results import RetainedStepResults
from artisan.orchestration.engine.retained_step_tracker import (
    RetainedStepTracker,
)
from artisan.schemas.execution.admission import AdmissionReference
from artisan.schemas.execution.step_admission import ADMISSION_DIGEST, StepAdmission
from artisan.schemas.orchestration.step_lifecycle import (
    TERMINAL_STEP_STATUSES,
    CancellationStatus,
    StepStatus,
)
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage.core.step_history import read_step_history
from artisan.storage.core.table_schemas import require_registered_tables
from artisan.storage.io.admission import read_admission_record
from artisan.storage.io.input_registration import recover_input_registration
from artisan.storage.io.input_registration_plan import read_input_registration
from artisan.storage.io.ownership_resolution import (
    is_valid_ownership_resolution,
    read_all_ownership_resolutions,
)
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.seal_adoption import (
    StagingSealIndex,
    adopt_step_seals,
    reconstruct_infrastructure_error,
    scan_staging_seals,
    summarize_step_units,
)
from artisan.storage.io.step_result_plan import (
    read_step_result_plan,
    validate_unit_admission,
)


def recover_pipeline_results(
    committer: RetainedCommitter,
    *,
    pipeline_run_id: str,
    staging_root: str | None = None,
    preserve_staging: bool = False,
) -> tuple[StepState, ...]:
    """Finish this run's durable selections and optionally adopt verified seals.

    Recovers input registrations, already claimed deliveries, and selected
    terminal plans through their existing authorities. When ``staging_root`` is
    supplied and ``committer`` holds the OS writer lock, verifies and adopts
    staged seals for unfinished running steps whose cancellation status is unset
    and publishes steps whose units are all settled. Steps strictly queued behind
    a running step finished during this recovery transition ``PENDING -> SKIPPED``
    with ``skip_reason="controller_interrupted"`` once no other attempt remains
    unfinished or has unresolved ``UNKNOWN`` ownership.

    Returns:
        Every current attempt in the selected run, including older unresolved
        attempts hidden by a newer attempt at the same step number.

    Raises:
        ValueError: If the run identity is empty or has no recorded attempts.
        ApplicationRegistrationError: If the run wrote artifacts of a type that is
            not registered. Nothing is recovered in that case.
        StoreIntegrityError: If selected evidence or an adopted seal conflicts or
            fails verification.
    """
    if not pipeline_run_id.strip():
        message = "Pipeline recovery requires an explicit run identity"
        raise ValueError(message)
    tracker = RetainedStepTracker(committer, pipeline_run_id)
    with committer._lock:
        committer.clear_cached_proofs()
        states = _run_attempts(committer, pipeline_run_id)
        if not states:
            message = "No step attempts found for the selected pipeline run"
            raise ValueError(message)
        _require_run_types(committer, states)
        ordered = sorted(states, key=lambda item: (item.step_number, item.timestamp))
        seal_index: StagingSealIndex | None = None
        finished_running: list[StepState] = []
        for state in ordered:
            _recover_attempt(committer, tracker, state, preserve_staging)
            if state.status != StepStatus.RUNNING:
                continue
            current = tracker.current_state(state.step_run_id)
            if current.status in TERMINAL_STEP_STATUSES:
                finished_running.append(current)
                continue
            if (
                staging_root is None
                or not committer.holds_writer_lock
                or ADMISSION_DIGEST not in current.metadata
                or current.cancellation_status is not None
                or read_step_result_plan(
                    committer.delta_root, current.step_run_id, committer.fs
                )
                is not None
            ):
                continue
            seal_index, finished = _adopt_and_publish_running_step(
                committer,
                tracker,
                current,
                staging_root=staging_root,
                preserve_staging=preserve_staging,
                seal_index=seal_index,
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
    seal_index: StagingSealIndex | None,
) -> tuple[StagingSealIndex | None, StepState | None]:
    admission = tracker.read_admission(state.step_run_id)
    committer.clear_cached_proofs()
    pre_summary = summarize_step_units(committer, admission)
    if pre_summary.has_step_cancel or pre_summary.is_whole_step_reuse:
        return seal_index, None
    if pre_summary.unsettled_units:
        if seal_index is None:
            seal_index = scan_staging_seals(staging_root, fs=committer.fs)
        adoption = adopt_step_seals(
            committer,
            admission,
            staging_root,
            preserve_staging=preserve_staging,
            seal_index=seal_index,
        )
        if adoption.refused_seals:
            details = "; ".join(adoption.refused_seals)
            msg = (
                f"Refused invalid or duplicate sealed delivery for step "
                f"{state.step_number} '{state.step_name}' ({state.step_run_id}): "
                f"{details}"
            )
            raise StoreIntegrityError(msg)
    summary = summarize_step_units(committer, admission)
    if (
        summary.unsettled_units
        or summary.has_step_cancel
        or summary.is_whole_step_reuse
    ):
        return seal_index, None
    infrastructure_error = reconstruct_infrastructure_error(
        committer, state.step_run_id, summary
    )
    RetainedStepResults(tracker).publish_step_result(
        state.step_run_id,
        failures=summary.failures,
        duration_seconds=None,
        failure_policy=admission.failure_policy,
        infrastructure_error=infrastructure_error,
        verify_input_content=True,
    )
    return seal_index, tracker.current_state(state.step_run_id)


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
            or ADMISSION_DIGEST in state.metadata
            or read_step_result_plan(
                committer.delta_root, state.step_run_id, committer.fs
            )
            is not None
            or read_input_registration(
                committer.delta_root, state.step_run_id, committer.fs
            )
            is not None
            or committer.journal.has_step_decisions(state.step_run_id)
        ):
            return
    for state in sorted(pending, key=lambda item: item.step_number):
        tracker.skip_pending(state.step_run_id, skip_reason="controller_interrupted")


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
    preserve_staging: bool,
) -> None:
    step_run_id = state.step_run_id
    selected = read_step_result_plan(committer.delta_root, step_run_id, committer.fs)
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
    if selected is not None:
        RetainedStepResults(tracker).recover(step_run_id)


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
