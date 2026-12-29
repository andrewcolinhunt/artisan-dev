"""Publish current ordered unit selections through the existing step lifecycle."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import CancelledError
from contextlib import ExitStack
from typing import Any

import polars as pl
from pydantic import JsonValue

from artisan.errors import StoreIntegrityError
from artisan.orchestration.engine.retained_step_tracker import (
    RetainedStepTracker,
    _validate_identity,
    read_step_admission_for,
)
from artisan.schemas.artifact.types import ArtifactTypes
from artisan.schemas.enums import CachePolicy, FailurePolicy, TablePath
from artisan.schemas.execution.admission import AdmissionReference
from artisan.schemas.execution.step_admission import ADMISSION_DIGEST, StepAdmission
from artisan.schemas.orchestration.step_lifecycle import (
    TERMINAL_STEP_STATUSES,
    CancellationAcknowledgement,
    CancellationStatus,
    StepDisposition,
    StepStatus,
    classify_step_status,
)
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage.cache.retained_step_lookup import (
    WholeStepCacheHit,
    canonical_step_source,
    eligible_step_status,
    lookup_completed_step,
    read_beyond_inputs,
    reused_step_result,
    verify_step_inputs,
    verify_step_reuse_source,
)
from artisan.storage.core.retained_reader import (
    AcceptedRole,
    RetainedReader,
)
from artisan.storage.core.step_history import (
    StepAttemptHistory,
    decode_step_state,
    read_step_attempt,
    read_step_history,
)
from artisan.storage.io.admission import read_admission_record
from artisan.storage.io.bounded_evidence import DiskTable
from artisan.storage.io.delta_files import DeltaSnapshot, append_table_files
from artisan.storage.io.logical_control import (
    control_for,
    planned_control,
)
from artisan.storage.io.retained_read import RetainedReadSnapshot
from artisan.storage.io.step_result_plan import (
    CurrentStepUnits,
    StepResultPlan,
    StepUnitFailure,
    StepUnitFence,
    StepUnitResolution,
    WholeStepReuse,
    capture_step_terminal,
    publish_step_result_plan,
    read_step_result_plan,
    validate_unit_admission,
    verify_step_decisions,
)
from artisan.storage.io.table_effect import apply_table_effect
from artisan.storage.io.terminal_plan import selected_terminal_plan


def read_scientific_outputs(
    plan: StepResultPlan,
    read: RetainedReadSnapshot,
    state: StepState,
    *,
    recorded: bool = False,
) -> tuple[AcceptedRole, ...]:
    """Verify completed membership inside the caller's proof.

    ``recorded`` reads the membership from its records and leaves the content of
    the artifacts in the store. By default the content is verified and loaded.
    """
    control = control_for(plan, read.controls)
    if control is None or control["state"] != "complete":
        msg = "Step result membership is not complete"
        raise StoreIntegrityError(msg)
    _verify_plan_admission(plan, read, state)
    _verify_terminal(plan, read, state)
    reader = RetainedReader(read.committer)
    _completed_output_source(plan, read, reader, recorded=recorded)
    units = read.accepted_units(plan)
    selected = (
        tuple(reader._recorded_outputs(unit, read) for unit in units)
        if recorded
        else tuple(result.outputs for result in reader._read_units(units, read))
    )
    if plan.result.status not in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}:
        return ()
    return (
        tuple(
            AcceptedRole(
                role,
                tuple(
                    artifact
                    for outputs in selected
                    for group in outputs
                    if group.role == role
                    for artifact in group.occurrences
                ),
            )
            for role in _output_roles(plan)
        )
        if selected
        else ()
    )


def _completed_output_source(
    plan: StepResultPlan,
    read: RetainedReadSnapshot,
    reader: RetainedReader,
    *,
    recorded: bool,
) -> StepResultPlan:
    if not isinstance(plan.selection, WholeStepReuse):
        return plan
    source = read.completed_control_plan(
        f"step_result:{plan.selection.source_step_run_id}"
    )
    if not isinstance(source, StepResultPlan) or (
        source.plan_digest != plan.selection.source_plan_digest
    ):
        msg = "Whole-step reuse must name its exact original completion"
        raise StoreIntegrityError(msg)
    state = read_step_attempt(read, source.step_run_id).state
    _verify_plan_admission(source, read, state)
    _verify_terminal(source, read, state)
    if not recorded:
        verify_step_inputs(
            plan.decision_admissions,
            source.decision_admissions,
            reader,
            _read=read,
        )
    return source


def _verify_plan_admission(
    plan: StepResultPlan, read: RetainedReadSnapshot, state: StepState
) -> None:
    if read_step_admission_for(read.committer, state) != plan.admission:
        msg = "Step result changed its finite admitted work"
        raise StoreIntegrityError(msg)


def _verify_terminal(
    plan: StepResultPlan, read: RetainedReadSnapshot, state: StepState
) -> None:
    read.verify_effect(plan, TablePath.STEPS.value)
    if state.to_step_result() != plan.result:
        msg = "Visible step summary differs from its terminal plan"
        raise StoreIntegrityError(msg)


def _verify_units_input_content(
    units: Sequence[StepUnitResolution], read: RetainedReadSnapshot
) -> None:
    """Verify the content of inputs that accepted units hold by reference."""
    for unit in units:
        if unit.receipt is None:
            continue
        record = read_admission_record(
            unit.admission, delta_root=read.committer.delta_root, fs=read.committer.fs
        )
        if record.inputs_by_reference:
            read.require_stored_content(record.boundary)


def _verify_input_content(source: StepResultPlan, read: RetainedReadSnapshot) -> None:
    """Verify the content of inputs that the accepted units hold by reference."""
    assert isinstance(source.selection, CurrentStepUnits)
    _verify_units_input_content(source.selection.units, read)


def _output_roles(plan: StepResultPlan) -> list[str]:
    recipe = plan.admission.recipe
    if recipe.runtime_defined_outputs:
        return sorted(plan.result.output_roles)
    return [output.role for output in recipe.outputs]


def _output_types(
    admission: StepAdmission,
    units: tuple[StepUnitResolution, ...],
    read: RetainedReadSnapshot,
) -> dict[str, str | None]:
    """Return the declared types, or the roles that hold results and their types."""
    recipe = admission.recipe
    if not recipe.runtime_defined_outputs:
        return {item.role: item.artifact_type for item in recipe.outputs}
    found: dict[str, set[str]] = {}
    for unit in units:
        if unit.receipt is not None:
            projection = read.projection(unit.receipt)
            types = {
                item.address: item.artifact_type for item in projection.occurrences
            }
            for group in projection.exports:
                if group.occurrences:
                    found.setdefault(group.role, set()).update(
                        types[address] for address in group.occurrences
                    )
    return {
        role: next(iter(types)) if len(types) == 1 else ArtifactTypes.ANY
        for role, types in sorted(found.items())
    }


def _unit_metadata(
    units: tuple[StepUnitResolution, ...], read: RetainedReadSnapshot
) -> dict[str, JsonValue]:
    """Return the metadata that a unit returned if it is the whole step."""
    if len(units) != 1 or units[0].receipt is None:
        return {}
    return read.verified_plan(units[0].receipt).metadata


class RetainedStepResults:
    """One controller publishes terminal membership after unit acceptance or reuse.

    Unit receipts remain independent recoverable results. A step plan binds
    current outcomes or one exact completed source, preserving original producers.
    """

    def __init__(
        self,
        tracker: RetainedStepTracker,
        *,
        checkpoint: Callable[[str], None] | None = None,
    ) -> None:
        self.tracker = tracker
        self.committer = tracker.committer
        self.reader = RetainedReader(self.committer)
        self.checkpoint = checkpoint
        self.capture_selection = False
        self.completed_source: tuple[str, StepResultPlan] | None = None

    def record_cancellation(
        self, step_run_id: str, outcome: CancellationAcknowledgement
    ) -> StepState:
        """Recover a selected terminal result before considering later cancellation.

        Publishing the immutable result plan wins against a later cancellation,
        including when a reopened controller first encounters that plan.
        """
        with self.committer._lock, self.tracker._lock:
            if self._read_plan(step_run_id) is not None:
                self.recover(step_run_id)
                return self.tracker.current_state(step_run_id)
            state = self.tracker.current_state(step_run_id)
            return self.tracker.record_cancellation(step_run_id, state.status, outcome)

    def lookup(
        self,
        step_run_id: str,
        cache_policy: CachePolicy,
        keys: Sequence[str | None],
        *,
        check_cancelled: Callable[[], None],
    ) -> WholeStepCacheHit | None:
        """Prefer the newest eligible whole completion to independent unit hits.

        ``keys`` are the ordered cache keys of the step's admission.
        ``check_cancelled`` may raise to stop between inputs.
        """
        if not all(keys):
            return None
        with self.committer._read_snapshot() as read:
            _, attempts = read_step_history(read)
            admission = read_step_admission_for(
                self.committer, read_step_attempt(read, step_run_id).state
            )
        states = sorted(
            attempts,
            key=lambda state: state.timestamp,
            reverse=True,
        )
        candidates = []
        for state in states:
            if (
                state.step_number != admission.step_number
                or state.step_run_id == step_run_id
            ):
                continue
            if state.status not in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}:
                continue
            plan = self._read_plan(state.step_run_id)
            if plan is not None:
                candidates.append(plan)
        return lookup_completed_step(
            admission,
            keys,
            cache_policy,
            candidates,
            reader=self.reader,
            verify_source=self._verify_completed_source,
            check_cancelled=check_cancelled,
        )

    def reuse(
        self, hit: WholeStepCacheHit, *, duration_seconds: float | None = None
    ) -> StepResult:
        """Fence current units and publish one immutable historical selection."""
        step_run_id = hit.admission.step_run_id
        with self.committer._lock, self.tracker._lock:
            if self._read_plan(step_run_id) is not None:
                return self.recover(step_run_id)
            admission = self.tracker.read_admission(step_run_id)
            state = self.tracker.current_state(step_run_id)
            if state.cancellation_status is not None:
                raise CancelledError()
            if state.status != StepStatus.RUNNING or admission != hit.admission:
                msg = "Whole-step reuse requires its exact running admission"
                raise StoreIntegrityError(msg)
            source = hit.source
            if (
                not isinstance(source.selection, CurrentStepUnits)
                or source.step_number != admission.step_number
                or source.step_run_id == step_run_id
                or not eligible_step_status(source.result.status, hit.cache_policy)
            ):
                msg = "Whole-step reuse requires a distinct eligible original source"
                raise StoreIntegrityError(msg)
            self._verify_completed_source(source)
            with self.committer._read_snapshot() as read:
                if read_beyond_inputs(source, read):
                    msg = (
                        "A step that depends on the rest of the store cannot be reused"
                    )
                    raise StoreIntegrityError(msg)
                verify_step_inputs(
                    admission.assignments,
                    source.decision_admissions,
                    self.reader,
                    _read=read,
                )
                _verify_input_content(source, read)
            journal_result = self.committer.journal._verify_incremental(
                tuple(item.attempt.assignment for item in admission.assignments), ()
            )
            decisions = journal_result.states
            for reference in admission.assignments:
                selected = decisions[reference.attempt.assignment]
                if (
                    selected is None
                    or selected.attempt != reference.attempt
                    or selected.admission_digest != reference.record_digest
                    or selected.cancelled
                    or selected.winner is not None
                    or selected.reuse is not None
                ):
                    msg = "Whole-step reuse cannot replace a current decision or fence"
                    raise StoreIntegrityError(msg)
            fenced_states = self.committer.journal.cancel_many(
                [reference.attempt for reference in admission.assignments],
                reason="Step reused an earlier completed result",
                kind="whole_step_reuse",
            )
            fences = tuple(
                StepUnitFence(
                    admission=reference,
                    decision_sequence=fenced.sequence,
                )
                for reference, fenced in zip(
                    admission.assignments, fenced_states, strict=True
                )
            )
            self._checkpoint("reuse_fenced")
            selection = WholeStepReuse(
                source_step_run_id=source.step_run_id,
                source_plan_digest=source.plan_digest,
                cache_policy=hit.cache_policy,
                fences=fences,
            )
            result = reused_step_result(
                source,
                admission,
                step_name=state.step_name,
                duration_seconds=duration_seconds,
            )
            terminal = self.tracker.prepare_terminal_candidate(
                step_run_id,
                StepStatus.RUNNING,
                result.status,
                step_spec_id=admission.digest,
                result=result,
            )
            plan = publish_step_result_plan(
                admission,
                selection,
                result,
                terminal,
                delta_root=self.committer.delta_root,
                fs=self.committer.fs,
            )
            verify_step_reuse_source(
                plan,
                self.committer._controls(),
                {source.step_run_id: source},
                self.committer,
            )
            self._checkpoint("plan")
            return self._complete_published_plan(plan)

    def _verify_completed_source(self, plan: StepResultPlan) -> None:
        with self.committer._read_snapshot() as read:
            self._verify_source_completion(plan, read)

    def _verify_source_completion(
        self, plan: StepResultPlan, read: RetainedReadSnapshot
    ) -> str:
        read.require_committer(self.committer)
        if self._read_plan(plan.step_run_id) != plan:
            msg = "Whole-step cache source changed its immutable plan"
            raise StoreIntegrityError(msg)
        control = control_for(plan, read.controls)
        if control is None or control["state"] != "complete":
            msg = "Whole-step cache source is not complete"
            raise StoreIntegrityError(msg)
        state = read_step_attempt(read, plan.step_run_id).state
        self._verify_sources(plan, read, state)
        _verify_terminal(plan, read, state)
        return state.pipeline_run_id

    def publish_step_result(
        self,
        step_run_id: str,
        *,
        failures: Mapping[int, StepUnitFailure] | None = None,
        duration_seconds: float | None = None,
        failure_policy: FailurePolicy | None = None,
        infrastructure_error: str | None = None,
        extra_metadata: Mapping[str, Any] | None = None,
        verify_input_content: bool = False,
    ) -> StepResult:
        """Fence observed failures and publish one current, complete step summary."""
        with self.committer._lock, self.tracker._lock:
            if self._read_plan(step_run_id) is not None:
                return self.recover(step_run_id)
            journal_mutated = False
            controls = None
            control_state: tuple[str, int] | None = None
            terminal = None
            with self.committer._read_snapshot() as read:
                state = read_step_attempt(read, step_run_id).state
                if state.status in TERMINAL_STEP_STATUSES:
                    return state.to_step_result()
                admission = read_step_admission_for(self.committer, state)
                if not admission.assignments:
                    return state.to_step_result()
                if state.status != StepStatus.RUNNING:
                    msg = "Only a running step may publish terminal results"
                    raise StoreIntegrityError(msg)
                if state.cancellation_status == CancellationStatus.REQUESTED:
                    msg = (
                        "Step completion requires a final cancellation acknowledgement"
                    )
                    raise ValueError(msg)
                resolved_policy = (
                    admission.failure_policy
                    if failure_policy is None
                    else failure_policy
                )
                units, journal_mutated = self._resolve(admission, failures or {})
                succeeded = sum(unit.receipt is not None for unit in units)
                status = classify_step_status(
                    succeeded,
                    len(units) - succeeded,
                    resolved_policy,
                    infrastructure_error=infrastructure_error is not None,
                    cancellation_status=state.cancellation_status,
                )
                usable = status in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}
                disposition = (
                    (
                        StepDisposition.CACHE_HIT
                        if all(unit.reused for unit in units)
                        else StepDisposition.EXECUTED
                    )
                    if usable
                    else None
                )
                error = (
                    infrastructure_error
                    or "; ".join(unit.error for unit in units if unit.error)
                    or state.error
                )
                if state.cancellation_status == CancellationStatus.UNKNOWN:
                    error = error or "Assignment cleanup could not be confirmed"
                cancelled = status == StepStatus.CANCELLED
                output_types = _output_types(admission, units, read) if usable else {}
                result = StepResult(
                    step_run_id=step_run_id,
                    step_number=state.step_number,
                    step_name=state.step_name,
                    status=status,
                    disposition=disposition,
                    cancellation_status=state.cancellation_status,
                    error=error or None,
                    total_count=0 if cancelled else len(units),
                    succeeded_count=0 if cancelled else succeeded,
                    failed_count=0 if cancelled else len(units) - succeeded,
                    output_roles=frozenset(output_types),
                    output_types=output_types,
                    duration_seconds=duration_seconds,
                    metadata={
                        **state.metadata,
                        **(_unit_metadata(units, read) if usable else {}),
                        **(dict(extra_metadata) if extra_metadata else {}),
                        ADMISSION_DIGEST: admission.digest,
                    },
                )
                if not journal_mutated:
                    terminal, controls, control_state = (
                        self._capture_terminal_candidate(
                            read,
                            step_run_id,
                            admission,
                            units,
                            result,
                            verify_input_content=verify_input_content,
                        )
                    )
            if journal_mutated:
                with self.committer._read_snapshot() as read:
                    terminal, controls, control_state = (
                        self._capture_terminal_candidate(
                            read,
                            step_run_id,
                            admission,
                            units,
                            result,
                            verify_input_content=verify_input_content,
                        )
                    )
            assert terminal is not None
            assert controls is not None
            assert control_state is not None
            plan = publish_step_result_plan(
                admission,
                CurrentStepUnits(
                    units=units,
                    failure_policy=resolved_policy,
                    infrastructure_error=infrastructure_error,
                ),
                result,
                terminal,
                delta_root=self.committer.delta_root,
                fs=self.committer.fs,
            )
            self._checkpoint("plan")
            live_controls = self.committer._snapshot(TablePath.LOGICAL_COMMITS.value)
            if (live_controls.table_id, live_controls.version) != control_state:
                return self._complete_published_plan(plan)
            return self._complete_published_plan(
                plan,
                controls=controls,
                controls_snapshot=live_controls,
                verify_before_planned=False,
            )

    def recover(self, step_run_id: str) -> StepResult:
        """Complete only the frozen selected units; never accept an orphan delivery."""
        with self.committer._lock, self.tracker._lock:
            plan = self._read_plan(step_run_id)
            if plan is None:
                msg = "Step has no frozen terminal result plan"
                raise StoreIntegrityError(msg)
            return self._complete_published_plan(plan, verify_input_content=True)

    def _complete_published_plan(
        self,
        plan: StepResultPlan,
        *,
        terminal_table: DiskTable | None = None,
        controls: object | None = None,
        controls_snapshot: DeltaSnapshot | None = None,
        verify_before_planned: bool = True,
        verify_input_content: bool = False,
    ) -> StepResult:
        step_run_id = plan.step_run_id
        with ExitStack() as captured:
            if verify_before_planned:
                with self.committer._read_snapshot() as read:
                    history = read_step_attempt(read, step_run_id)
                    state = history.state
                    source = self._verify_sources(plan, read, state)
                    resolved_controls = read.controls
                    control = control_for(plan, resolved_controls)
                    if control is not None and control["state"] == "complete":
                        _verify_terminal(plan, read, state)
                        if self.capture_selection and plan.result.failed_count:
                            self.completed_source = source
                        return plan.result
                    if control is not None and control["state"] != "planned":
                        msg = "Step result plan is not eligible for recovery"
                        raise StoreIntegrityError(msg)
                    if verify_input_content:
                        _verify_input_content(source[1], read)
                    terminal = (
                        terminal_table
                        if terminal_table is not None
                        else captured.enter_context(
                            capture_step_terminal(
                                plan,
                                delta_root=self.committer.delta_root,
                                fs=self.committer.fs,
                            )
                        )
                    )
                    self._validate_terminal(plan, terminal, history)
            else:
                assert isinstance(controls, pl.DataFrame)
                resolved_controls = controls
                control = control_for(plan, resolved_controls)
                if control is not None and control["state"] != "planned":
                    msg = "Step result plan is not eligible for recovery"
                    raise StoreIntegrityError(msg)
                terminal = (
                    terminal_table
                    if terminal_table is not None
                    else captured.enter_context(
                        capture_step_terminal(
                            plan,
                            delta_root=self.committer.delta_root,
                            fs=self.committer.fs,
                        )
                    )
                )
            if control is None:
                append_table_files(
                    controls_snapshot
                    if controls_snapshot is not None
                    else self.committer._snapshot(TablePath.LOGICAL_COMMITS.value),
                    [planned_control(plan)],
                    step_number=plan.step_number,
                    statistics_columns=["logical_commit_id"],
                )
                resolved_controls = self.committer._controls()
                self._checkpoint("planned")
            apply_table_effect(
                plan,
                plan.terminal,
                terminal,
                resolved_controls,
                read_snapshot=self.committer._snapshot,
            )
            self._checkpoint("terminal")
        with self.committer._read_snapshot() as read:
            state = read_step_attempt(read, step_run_id).state
            source = self._verify_sources(plan, read, state)
        self.committer.complete_plans((plan,))
        with self.committer._read_snapshot() as read:
            state = read_step_attempt(read, step_run_id).state
            _verify_terminal(plan, read, state)
        self._checkpoint("complete")
        if self.capture_selection and plan.result.failed_count:
            self.completed_source = source
        return plan.result

    def outputs(self, step_run_id: str) -> tuple[AcceptedRole, ...]:
        """Read only completed current selections in unit and role occurrence order."""
        with self.committer._read_snapshot() as read:
            state = read_step_attempt(read, step_run_id).state
            plan = selected_terminal_plan(read, step_run_id)
            if plan is not None:
                return read_scientific_outputs(plan, read, state)
            if state.status == StepStatus.SKIPPED:
                return ()
            msg = "Step has no completed result membership"
            raise StoreIntegrityError(msg)

    def _resolve(
        self, admission: StepAdmission, failures: Mapping[int, StepUnitFailure]
    ) -> tuple[tuple[StepUnitResolution, ...], bool]:
        if any(index not in range(len(admission.assignments)) for index in failures):
            msg = "Failure refers to an unadmitted unit"
            raise ValueError(msg)
        resolutions = []
        journal_mutated = False
        for index, reference in enumerate(admission.assignments):
            state = self.committer.journal.state(reference.attempt.assignment)
            if state is None:
                msg = "Step unit admission changed before completion"
                raise StoreIntegrityError(msg)
            selected_admission = AdmissionReference(
                attempt=state.attempt, record_digest=state.admission_digest
            )
            validate_unit_admission(reference, selected_admission)
            record = read_admission_record(
                selected_admission,
                delta_root=self.committer.delta_root,
                fs=self.committer.fs,
            )
            if record.step_number != admission.step_number:
                msg = "Retried unit has another outer step number"
                raise StoreIntegrityError(msg)
            if index in failures and state.winner is None and state.reuse is None:
                delivery = failures[index].failed_delivery
                if delivery is not None and delivery.attempt != state.attempt:
                    msg = "Failed delivery differs from the current unit admission"
                    raise StoreIntegrityError(msg)
                if not state.cancelled:
                    journal_mutated = True
                state = self.committer.journal.cancel(
                    selected_admission.attempt,
                    reason=failures[index].error,
                    kind="failure",
                    failed_delivery=delivery,
                )
            selected = state.reuse or state.winner
            if selected is not None:
                resolutions.append(
                    StepUnitResolution(
                        admission=selected_admission,
                        decision_sequence=selected.decision_sequence,
                        receipt=selected.receipt,
                        reused=state.reuse is not None,
                    )
                )
            elif index in failures:
                resolutions.append(
                    StepUnitResolution(
                        admission=selected_admission,
                        decision_sequence=state.sequence,
                        error=failures[index].error,
                        failed_delivery=failures[index].failed_delivery,
                    )
                )
            else:
                msg = "Step unit has no accepted result or observed failure"
                raise StoreIntegrityError(msg)
        return tuple(resolutions), journal_mutated

    def _capture_terminal_candidate(
        self,
        read: RetainedReadSnapshot,
        step_run_id: str,
        admission: StepAdmission,
        units: tuple[StepUnitResolution, ...],
        result: StepResult,
        *,
        verify_input_content: bool = False,
    ) -> tuple[pl.DataFrame, pl.DataFrame, tuple[str, int]]:
        history = read_step_attempt(read, step_run_id)
        if read_step_admission_for(self.committer, history.state) != admission:
            msg = "Step admission changed during unit resolution"
            raise StoreIntegrityError(msg)
        for receipt in dict.fromkeys(
            unit.receipt for unit in units if unit.receipt is not None
        ):
            read.verified_plan(receipt)
        if verify_input_content:
            _verify_units_input_content(units, read)
        terminal = self.tracker._terminal_candidate(
            step_run_id,
            StepStatus.RUNNING,
            result.status,
            step_spec_id=admission.digest,
            result=result,
            history=history,
        )
        control_snap = read.snapshot(TablePath.LOGICAL_COMMITS.value)
        return terminal, read.controls, (control_snap.table_id, control_snap.version)

    def _verify_sources(
        self, plan: StepResultPlan, read: RetainedReadSnapshot, state: StepState
    ) -> tuple[str, StepResultPlan]:
        read.require_committer(self.committer)
        _verify_plan_admission(plan, read, state)
        journal_result = self.committer.journal._verify_incremental(
            tuple(item.attempt.assignment for item in plan.decision_admissions),
            plan.selected_receipts,
        )
        states = journal_result.states
        winners = journal_result.winners
        verify_step_decisions(plan, states, winners)
        if isinstance(plan.selection, WholeStepReuse):
            source = canonical_step_source(plan, self.committer)
            verify_step_reuse_source(
                plan, read.controls, {source.step_run_id: source}, self.committer
            )
            source_run_id = self._verify_source_completion(source, read)
            verify_step_inputs(
                plan.decision_admissions,
                source.decision_admissions,
                self.reader,
                _read=read,
            )
            return source_run_id, source
        for receipt in dict.fromkeys(plan.selected_receipts):
            read.verified_plan(receipt)
        return state.pipeline_run_id, plan

    def _validate_terminal(
        self,
        plan: StepResultPlan,
        terminal: DiskTable,
        history: StepAttemptHistory,
    ) -> None:
        current = history.state
        row = terminal.get_row(plan.terminal.row_keys[0])
        saved = decode_step_state(row)
        _validate_identity(saved, plan.admission)
        if (
            saved.to_step_result() != plan.result
            or saved.step_spec_id != plan.admission.digest
        ):
            msg = "Terminal snapshot disagrees with current unit summary"
            raise StoreIntegrityError(msg)
        expected = self.tracker._terminal_candidate(
            plan.step_run_id,
            StepStatus.RUNNING,
            plan.result.status,
            step_spec_id=plan.admission.digest,
            result=plan.result,
            history=history,
        ).row(0, named=True)
        ignored = {"timestamp", "state_sequence"}
        if saved.model_dump(exclude=ignored) != decode_step_state(expected).model_dump(
            exclude=ignored
        ):
            msg = "Terminal snapshot changed its pending step owner"
            raise StoreIntegrityError(msg)
        if saved.state_sequence != current.state_sequence + 1:
            msg = "Terminal snapshot has a stale lifecycle sequence"
            raise StoreIntegrityError(msg)

    def _read_plan(self, step_run_id: str) -> StepResultPlan | None:
        return read_step_result_plan(
            self.committer.delta_root, step_run_id, self.committer.fs
        )

    def _checkpoint(self, event: str) -> None:
        if self.checkpoint is not None:
            self.checkpoint(event)
