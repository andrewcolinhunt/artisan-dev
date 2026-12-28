"""Coordinate finite admitted work through the shared step lifecycle."""

from __future__ import annotations

import json
import logging
import os
import threading
import time
from collections import deque
from collections.abc import Iterable, Sequence
from concurrent.futures import CancelledError, Future
from contextlib import ExitStack, suppress
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from functools import partial
from typing import TYPE_CHECKING, Literal
from uuid import uuid4

from artisan.composites.base.compiled import CompiledPlan
from artisan.execution.assignment_transport import (
    AdmittedAssignment,
    AssignmentDispatch,
)
from artisan.execution.exceptions import (
    AssignmentExecutionError,
    AssignmentInfrastructureError,
    WorkerExitError,
)
from artisan.execution.external_access import capture_external_access
from artisan.execution.progress import MAX_PROGRESS_BYTES
from artisan.execution.recording.commands import CommandRecorder
from artisan.execution.recording.delivery_diagnostics import (
    publish_delivery_diagnostics,
)
from artisan.execution.recording.dispatch_receipts import write_dispatch_receipt
from artisan.execution.recording.progress_diagnostics import write_unit_progress
from artisan.execution.recording.retained_replay import (
    record_replay_configuration,
    record_replay_diagnostic,
    record_selected_failed_replay_diagnostic,
)
from artisan.orchestration._run_display import StepProgress
from artisan.orchestration.engine.pipeline_inputs import (
    capture_stored_associations,
    resolve_step_inputs,
    resolve_stored_inputs,
)
from artisan.orchestration.engine.pipeline_submission import CapturedStepRequest
from artisan.orchestration.engine.retained_inputs import (
    UnitInputs,
    prepare_step_inputs,
    prepare_stored_inputs,
)
from artisan.orchestration.engine.retained_step_results import RetainedStepResults
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.orchestration.engine.zip_ancestry import check_zip_ancestry
from artisan.orchestration.retained_replay import RetainedReplayPreparation
from artisan.orchestration.runners.assignment import (
    AssignmentHandle,
    AssignmentLaunchError,
    AssignmentRunner,
    AssignmentSoftware,
    ConfiguredCallsSoftware,
)
from artisan.schemas.enums import CachePolicy, FailurePolicy
from artisan.schemas.execution.admission import AdmissionReference
from artisan.schemas.execution.assignment import AssignmentAttempt, SealedDelivery
from artisan.schemas.execution.assignment_decision import CancelKind
from artisan.schemas.execution.batch_strategy import BatchStrategy
from artisan.schemas.execution.cache_reuse import (
    CACHE_REUSE_KEY,
    CacheReuse,
    MissReason,
)
from artisan.schemas.execution.dispatch_receipt import DispatchEvent, DispatchReceipt
from artisan.schemas.execution.progress import UnitProgress
from artisan.schemas.execution.retained_replay import RetainedReplayDiagnostic
from artisan.schemas.execution.step_admission import StepAdmission
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.execution.worker_ownership import (
    OwnershipState,
    WorkerOwner,
    launch_cleanup_unknown,
)
from artisan.schemas.operation_config.runner_resources import RunnerResources
from artisan.schemas.orchestration.step_lifecycle import (
    TERMINAL_STEP_STATUSES,
    CancellationAcknowledgement,
    CancellationStatus,
    StepStatus,
)
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage.cache.retained_identity import (
    ineligible_reason,
    with_match_key,
)
from artisan.storage.cache.retained_lookup import (
    RetainedCacheHit,
    UnitLookup,
    admitted_match_keys,
    lookup_units,
)
from artisan.storage.cache.retained_reuse import verify_cache_source
from artisan.storage.core.fixed_store_view import capture_store_view
from artisan.storage.io.admission import (
    ProducerVerifier,
    publish_admission,
    publish_reference_admission,
)
from artisan.storage.io.retained_commit import RetainedCommitter, acceptance_groups
from artisan.storage.io.retained_plan import RetainedCommitPlan
from artisan.storage.io.retained_seal import validate_staged_delivery_location
from artisan.storage.io.step_infrastructure_error import (
    publish_step_infrastructure_error,
)
from artisan.storage.io.step_result_plan import StepUnitFailure
from artisan.utils._command_supervisor import CLEANUP_SECONDS
from artisan.utils.command_supervisor import CommandOwnershipError
from artisan.utils.configuration_secrets import sensitive_environment
from artisan.utils.external_tools import redact_values

if TYPE_CHECKING:
    from artisan.orchestration._step_queue import RunSteps

_LOGGER = logging.getLogger(__name__)
LOCAL_PROGRESS_POLL_SECONDS = 2.0
MAX_WORKER_CRASHES_IN_A_ROW = 3
_UNIT_CANCELLED = "Unit cancelled before controller acceptance"
_UNIT_DECIDED = CancellationAcknowledgement(
    CancellationStatus.REJECTED, "Unit was superseded or already accepted"
)


@dataclass
class _RunningPack:
    """One launched pack, and what its worker left behind if it exited early."""

    units: dict[AssignmentAttempt, AdmittedAssignment]
    handles: tuple[AssignmentHandle, ...]
    exit_cause: str | None = None
    exit_failed_unit: bool = False
    unstarted: list[AdmittedAssignment] = field(default_factory=list)


class UnitStep:
    """Run a step attempt and retain its workers until cleanup is confirmed."""

    replay_diagnostic: RetainedReplayDiagnostic | None

    def execute(self, run: RunSteps, *, plan: CompiledPlan | None) -> StepResult:
        """Run the queued attempt and publish its terminal result."""
        started = time.monotonic()
        try:
            self.check_cancelled()
            source = self.source
            if isinstance(source, CapturedStepRequest):
                run.wait_to_start(self, source.inputs)
                units = self._resolve_units(source, run, plan)
                if units is None:
                    return run.skip_empty_inputs(self)
                assert plan is not None
                prepared = units
            else:
                assert plan is not None
                prepared = (
                    UnitInputs(source.identity, source.boundary, source.artifacts),
                )
            self.check_cancelled()
            _validate_partition_owners(prepared, self.record)
            if not prepared:
                return self.tracker.admit(
                    self._step_admission(plan, software_digest=None, assignments=())
                ).to_step_result()
            software = self.runner.resolve(
                plan,
                self.runner_resources,
                application_modules=self.dispatch.application_modules,
            )
            if plan.called_operations and not (
                isinstance(software, ConfiguredCallsSoftware)
                and software.supports_configured_calls
            ):
                msg = "Selected runner does not support configured operation calls"
                raise ValueError(msg)
            self.check_cancelled()
            if isinstance(source, RetainedReplayPreparation):
                self.replay_diagnostic = source.validate_selection(
                    self.tracker.committer, software.software_digest
                )
                self.check_cancelled()
            admissions = self._publish_unit_admissions(plan, prepared, software)
        except CancelledError:
            return self._cancel_unadmitted()
        except AssignmentLaunchError as error:
            self._retain_owners(error.handles, error.worker_owners)
            if launch_cleanup_unknown(
                error.cancellation.status,
                has_owner=bool(error.handles or error.worker_owners),
            ):
                self._closure_unknown = True
            if error.handles:
                message = "Software resolution returned scientific assignment handles"
                return self._finish_error(ValueError(message), started)
            return self._finish_error(error, started)
        except Exception as error:
            return self.fail_before_admission(error)
        try:
            admission = self._step_admission(
                plan,
                software_digest=software.software_digest,
                assignments=admissions,
            )
            self.tracker.admit(admission)
            self._step_admitted = True
            reason = ineligible_reason(
                skip_cache=self.skip_cache,
                cacheable=admission.recipe.cacheable,
                software_cacheable=software.software_cacheable,
            )
            if reason is not None:
                self._count_reuse(CacheReuse(), reason, len(admissions))
            unrecorded = not software.software_cacheable and admission.recipe.cacheable
            if self.progress and unrecorded:
                self.progress.unrecorded_runner = self.runner.name
            self.check_cancelled()
            if self.progress:
                self.progress.total = len(admissions)
                self.progress.activity = "running"
            hits: tuple[RetainedCacheHit, ...] = ()
            if reason is None:
                keys = admitted_match_keys(admissions, self.tracker.committer.journal)
                whole = self.results.lookup(
                    self.record.step_run_id,
                    self.cache_policy,
                    keys,
                    check_cancelled=self.check_cancelled,
                )
                self.check_cancelled()
                if whole is not None:
                    return self.results.reuse(
                        whole, duration_seconds=time.monotonic() - started
                    )
                lookup = lookup_units(
                    admissions,
                    keys,
                    reader=self.reader,
                    check_cancelled=self.check_cancelled,
                )
                hits = lookup.hits
                self._count_lookup(len(admissions), lookup)
            pending = self._record_reuse_and_select_misses(plan, admissions, hits)
            observed, infrastructure_error = self._dispatch_and_collect(
                pending, software
            )
            failures = self._terminal_failures(observed)
            self._settle_cancellation()
            result = self.results.publish_step_result(
                self.record.step_run_id,
                failures=failures,
                duration_seconds=time.monotonic() - started,
                failure_policy=self.failure_policy,
                infrastructure_error=(
                    None if self._user_cancelled else infrastructure_error
                ),
                extra_metadata=self._reuse_metadata(),
            )
            if self.replay_diagnostic is not None:
                for failure in failures.values():
                    if failure.failed_delivery is not None:
                        record_selected_failed_replay_diagnostic(
                            failure.failed_delivery,
                            self.replay_diagnostic,
                            committer=self.tracker.committer,
                        )
            return result
        except Exception as error:
            return self._finish_error(error, started)

    def __init__(
        self,
        record: StepStartRecord,
        *,
        source: CapturedStepRequest | RetainedReplayPreparation,
        tracker: RetainedStepTracker,
        runner: AssignmentRunner,
        dispatch: AssignmentDispatch,
        storage: StorageConfig | None = None,
        replay_resources: RunnerResources | None = None,
    ) -> None:
        self.progress: StepProgress | None = None
        self._reuse: CacheReuse | None = None
        self.record = record
        self.source = source
        self.tracker = tracker
        self.results = RetainedStepResults(tracker)
        self.reader = self.results.reader
        self.runner = runner
        self.dispatch = dispatch
        self.storage = StorageConfig() if storage is None else storage
        if isinstance(source, CapturedStepRequest):
            self.runner_resources = source.resources
            self.batch_strategy = source.batch_strategy
            self.skip_cache = source.skip_cache
            self.cache_policy = source.cache_policy
            self.failure_policy = source.failure_policy
            self.recorder = source.recorder
            replay = None
        else:
            self.runner_resources = (
                replay_resources or RunnerResources.model_validate({})
            ).model_copy(deep=True)
            self.batch_strategy = BatchStrategy.model_validate({})
            self.skip_cache = True
            self.cache_policy = CachePolicy.ALL_SUCCEEDED
            self.failure_policy = FailurePolicy.CONTINUE
            self.recorder = CommandRecorder()
            replay = source
        self.replay_diagnostic = None
        if replay is not None and (
            record.step_run_id != replay.identity.step_run_id
            or record.replay_of_execution_run_id != replay.delivery.delivery_id
        ):
            msg = "Diagnostic execution requires its exact fresh replay owner"
            raise ValueError(msg)
        self.recorder._learn_json(self.storage)
        self._sensitive_runtime_env = sensitive_environment(
            dispatch.runtime_env, dispatch.public_runtime_env
        )
        self._sensitive_runtime_values = tuple(self._sensitive_runtime_env.values())
        self.recorder.add_sensitive_data(self._sensitive_runtime_values)
        self.lock = threading.RLock()
        self._stop = threading.Event()
        self._admissions: list[AdmissionReference] = []
        self._admission_by_attempt: dict[AssignmentAttempt, AdmissionReference] = {}
        self._launching: tuple[AssignmentAttempt, ...] = ()
        self._handles: list[AssignmentHandle] = []
        self._unit_decisions: dict[AssignmentAttempt, threading.RLock] = {}
        self._cancelled_units: dict[AssignmentAttempt, CancellationAcknowledgement] = {}
        self._worker_owners: list[WorkerOwner] = []
        self.future: Future[StepResult] | None = None
        self._cancel_deadline: float | None = None
        self._user_cancelled = False
        self._cancel_answered = threading.Event()
        self._closure_unknown = False
        self._step_admitted = False
        self._infrastructure_error_recorded = False
        self._worker_crashes_in_a_row = 0
        self._observed_failures: dict[
            int, tuple[AssignmentHandle, StepUnitFailure]
        ] = {}
        self._dispatch_receipts: dict[int, DispatchReceipt] = {}
        self._step_dispatch = replace(
            dispatch,
            on_dispatch_event=self._handle_dispatch_event,
            on_unit_progress=self._handle_unit_progress,
        )

    @classmethod
    def from_replay(
        cls,
        replay: RetainedReplayPreparation,
        *,
        committer: RetainedCommitter,
        runner: AssignmentRunner,
        dispatch: AssignmentDispatch,
        storage: StorageConfig | None = None,
        runner_resources: RunnerResources | None = None,
    ) -> UnitStep:
        """Run one frozen unit under a fresh, isolated diagnostic pipeline owner."""
        recipe = replay.plan.recipe
        record = StepStartRecord(
            step_run_id=replay.identity.step_run_id,
            replay_of_execution_run_id=replay.delivery.delivery_id,
            step_number=replay.source.admission.step_number,
            step_name=recipe.definition.name,
            operation_class=f"{recipe.definition.module}.{recipe.definition.qualname}",
            params_json=recipe.params_json,
            input_refs_json="{}",
            compute_backend=runner.name,
            compute_options_json=json.dumps(
                {"dynamic_output_roles": recipe.runtime_defined_outputs}
            ),
            output_roles_json=json.dumps(sorted(item.role for item in recipe.outputs)),
            output_types_json=json.dumps(
                {item.role: item.artifact_type for item in recipe.outputs}
            ),
        )
        return cls(
            record,
            source=replay,
            tracker=RetainedStepTracker(committer, f"replay-{uuid4().hex}"),
            runner=runner,
            dispatch=replace(dispatch, runtime_env=replay.runtime_env),
            storage=storage,
            replay_resources=runner_resources,
        )

    def _resolve_units(
        self,
        source: CapturedStepRequest,
        run: RunSteps,
        plan: CompiledPlan | None,
    ) -> tuple[UnitInputs, ...] | None:
        """Resolve the submitted inputs into units, or None if all are empty."""
        check_cancelled = partial(run.check_cancellation, self)
        if source.is_curator:
            stored = resolve_stored_inputs(
                source.inputs,
                record=self.record,
                committer=self.tracker.committer,
                storage=self.storage,
                check_cancelled=check_cancelled,
                input_specs=source.definition.inputs,
            )
            if stored and not any(stored.values()):
                return None
            if source.pairs_by_position():
                check_zip_ancestry(
                    stored, self.tracker.committer, setting="pairing", lineage=False
                )
            check_cancelled()
            assert plan is not None
            associated = capture_stored_associations(
                stored, plan.recipe, self.tracker.committer
            )
            return (
                prepare_stored_inputs(
                    stored, plan.recipe, associated, step_run_id=self.record.step_run_id
                ),
            )
        roles = resolve_step_inputs(
            source.inputs,
            record=self.record,
            committer=self.tracker.committer,
            storage=self.storage,
            check_cancelled=check_cancelled,
            input_specs=source.definition.inputs,
        )
        if roles and not any(roles.values()):
            return None
        check_cancelled()
        assert plan is not None
        return prepare_step_inputs(
            plan.recipe,
            roles,
            step_run_id=self.record.step_run_id,
            reader=self.reader,
            constants=plan.constants,
        )

    def _publish_unit_admissions(
        self,
        plan: CompiledPlan,
        prepared: Sequence[UnitInputs],
        software: AssignmentSoftware,
    ) -> tuple[AdmissionReference, ...]:
        committer = self.tracker.committer
        verify_producer = committer.producer_verifier(
            (
                item.producer
                for unit in prepared
                if unit.artifacts is not None
                for item in unit.boundary.input_attribution
                if item.producer is not None
            ),
            check_cancelled=self.check_cancelled,
        )
        references = []
        for unit in prepared:
            self.check_cancelled()
            references.append(
                _publish_assignment(
                    unit, plan, self.record, software, committer, verify_producer
                )
            )
        self.check_cancelled()
        try:
            committer.journal.admit_many(references)
        except Exception:
            # A write can be durable although it raised; those units need a fence.
            states = committer.journal.states(
                tuple(reference.attempt.assignment for reference in references)
            )
            self._own_admissions(
                reference
                for reference in references
                if states[reference.attempt.assignment] is not None
            )
            raise
        self._own_admissions(references)
        self.check_cancelled()
        return tuple(references)

    def _own_admissions(self, references: Iterable[AdmissionReference]) -> None:
        with self.lock:
            for reference in references:
                self._admissions.append(reference)
                self._admission_by_attempt[reference.attempt] = reference

    def _step_admission(
        self,
        plan: CompiledPlan,
        *,
        software_digest: str | None,
        assignments: tuple[AdmissionReference, ...],
    ) -> StepAdmission:
        return StepAdmission(
            step_run_id=self.record.step_run_id,
            step_number=self.record.step_number,
            recipe=plan.recipe,
            software_digest=software_digest,
            assignments=assignments,
            failure_policy=self.failure_policy,
        )

    def _record_reuse_and_select_misses(
        self,
        plan: CompiledPlan,
        admissions: tuple[AdmissionReference, ...],
        hits: Iterable[RetainedCacheHit],
    ) -> tuple[AdmittedAssignment, ...]:
        reused = set()
        for hit in hits:
            if self._stop.is_set():
                break
            self.tracker.committer.journal.reuse(
                hit.admission,
                hit.receipt,
                verify_source=partial(verify_cache_source, reader=self.reader),
            )
            reused.add(hit.admission.attempt.assignment)
            assert self._reuse is not None
            self._reuse.record_reuse()
            if self.progress:
                self.progress.observe(
                    hit.admission.attempt.assignment.unit_index, "reused"
                )
        return tuple(
            AdmittedAssignment(plan, reference)
            for reference in admissions
            if reference.attempt.assignment not in reused
        )

    def _count_reuse(self, reuse: CacheReuse, reason: MissReason, count: int) -> None:
        reuse.add(reason, count)
        self._reuse = reuse
        if self.progress:
            self.progress.reuse = reuse

    def _count_lookup(self, units: int, lookup: UnitLookup) -> None:
        """Give every unit one reason; hits wait until their reuse is recorded."""
        reuse = CacheReuse()
        reuse.add(MissReason.SEARCHED_STORE, lookup.searched_store)
        reuse.add(MissReason.NO_MATCH, units - len(lookup.hits) - lookup.searched_store)
        self._count_reuse(reuse, MissReason.STOPPED_BEFORE_REUSE, len(lookup.hits))

    def _reuse_metadata(self) -> dict[str, object] | None:
        if self._reuse is None:
            return None
        counts = self._reuse.model_dump(mode="json")
        return {CACHE_REUSE_KEY: counts}

    def _dispatch_and_collect(
        self, assignments: Sequence[AdmittedAssignment], software: AssignmentSoftware
    ) -> tuple[dict[int, StepUnitFailure], str | None]:
        size = self.batch_strategy.units_per_worker
        pending = deque(
            tuple(assignments[index : index + size])
            for index in range(0, len(assignments), size)
        )
        active: list[_RunningPack] = []
        observed: set[AssignmentAttempt] = set()
        progress_poll: dict[
            AssignmentAttempt, tuple[float, tuple[int, int] | None]
        ] = {}
        failures: dict[int, StepUnitFailure] = {}
        failed_pack_attempts: set[AssignmentAttempt] = set()
        stop_reason: str | None = None
        infrastructure_error: str | None = None
        limit = self.batch_strategy.max_workers or len(pending)
        while pending or active:
            while (
                pending
                and len(active) < limit
                and not self._stop.is_set()
                and stop_reason is None
            ):
                launched = self._launch_next(pending.popleft(), software, failures)
                if launched is not None:
                    active.append(launched)
            finished: list[SealedDelivery] = []
            try:
                for running in active:
                    ready = [
                        handle
                        for handle in reversed(running.handles)
                        if handle.attempt not in observed and handle.done()
                    ]
                    for handle in reversed(ready):
                        unit_infra_error = self._collect_finished_unit(
                            handle,
                            running,
                            failures,
                            finished,
                            failed_pack_attempts=failed_pack_attempts,
                        )
                        observed.add(handle.attempt)
                        if unit_infra_error is not None:
                            if infrastructure_error is None:
                                infrastructure_error = unit_infra_error
                                self._record_infrastructure_error(infrastructure_error)
                            stop_reason = (
                                "a unit infrastructure failure stopped dispatch"
                            )
                            failed_pack_attempts.update(running.units)
                    for handle in running.handles:
                        if handle.attempt not in observed:
                            self._poll_local_handle_progress(handle, progress_poll)
            finally:
                self._accept_finished(finished, failures)
            retained = []
            for running in active:
                ownership = self._pack_ownership(running.handles)
                if ownership == OwnershipState.UNKNOWN:
                    self._closure_unknown = True
                    self._record_infrastructure_error(
                        "Assignment cleanup could not be confirmed",
                        suppress_errors=True,
                    )
                    self._stop.set()
                if ownership != OwnershipState.CLOSED or any(
                    attempt not in observed for attempt in running.units
                ):
                    retained.append(running)
                    continue
                if running.exit_cause is None:
                    continue
                self._worker_crashes_in_a_row += 1
                if running.unstarted:
                    self._release_unstarted(running.unstarted)
                    observed.difference_update(
                        unit.admission.attempt for unit in running.unstarted
                    )
                    pending.append(tuple(running.unstarted))
                if self.failure_policy == FailurePolicy.FAIL_FAST:
                    if infrastructure_error is None and not running.exit_failed_unit:
                        infrastructure_error = running.exit_cause
                        self._record_infrastructure_error(infrastructure_error)
                elif (
                    stop_reason is None
                    and self._worker_crashes_in_a_row >= MAX_WORKER_CRASHES_IN_A_ROW
                ):
                    stop_reason = (
                        f"{MAX_WORKER_CRASHES_IN_A_ROW} worker crashes in a row "
                        "stopped dispatch"
                    )
                    infrastructure_error = f"{stop_reason}. Last: {running.exit_cause}"
                    self._record_infrastructure_error(infrastructure_error)
            active = retained
            if self._stop.is_set():
                stop_reason = "execution stopped"
            if stop_reason is not None:
                dropped = [unit for pack in pending for unit in pack]
                if dropped:
                    drop_reason = f"not started: {stop_reason}"
                    drop_kind: CancelKind = (
                        "step_cancel"
                        if self._user_cancelled
                        else (
                            "infrastructure"
                            if infrastructure_error is not None
                            else "failure"
                        )
                    )
                    to_cancel = [
                        unit.admission.attempt
                        for unit in dropped
                        if unit.admission.attempt not in self._cancelled_units
                    ]
                    if to_cancel:
                        self.tracker.committer.journal.cancel_many(
                            to_cancel, reason=drop_reason, kind=drop_kind
                        )
                    for unit in dropped:
                        attempt = unit.admission.attempt
                        failures[attempt.assignment.unit_index] = StepUnitFailure(
                            error=_UNIT_CANCELLED
                            if attempt in self._cancelled_units
                            else drop_reason
                        )
                pending.clear()
            if self._stop.is_set():
                cancel_kind: CancelKind
                if self._user_cancelled:
                    cancel_reason = "Step cancelled by user"
                    cancel_kind = "step_cancel"
                elif self._closure_unknown:
                    cancel_reason = "Assignment cleanup could not be confirmed"
                    cancel_kind = "infrastructure"
                    self._record_infrastructure_error(
                        cancel_reason, suppress_errors=True
                    )
                else:
                    cancel_reason = "Stopped after sibling unit failed"
                    cancel_kind = "failure"
                outcome = self._cancel_live(reason=cancel_reason, kind=cancel_kind)
                if outcome.status == CancellationStatus.UNKNOWN:
                    for running in active:
                        for attempt in running.units:
                            failures.setdefault(
                                attempt.assignment.unit_index,
                                StepUnitFailure(
                                    error="Assignment cleanup could not be confirmed"
                                ),
                            )
                    break
            if active:
                time.sleep(0.02)
        return failures, infrastructure_error

    def _launch_next(
        self,
        pack: tuple[AdmittedAssignment, ...],
        software: AssignmentSoftware,
        failures: dict[int, StepUnitFailure],
    ) -> _RunningPack | None:
        """Launch the units of one pack that nobody cancelled while they waited.

        A unit from a crashed worker can already be cancelled by its identity. Its
        decision stays locked until the new handle is known, so a cancellation finds
        either no worker or the new one.
        """
        with ExitStack() as decisions:
            for unit in pack:
                decision = self._unit_decisions.get(unit.admission.attempt)
                if decision is not None:
                    decisions.enter_context(decision)
            units = {}
            for unit in pack:
                attempt = unit.admission.attempt
                if attempt in self._cancelled_units:
                    failures[attempt.assignment.unit_index] = StepUnitFailure(
                        error=_UNIT_CANCELLED
                    )
                else:
                    units[attempt] = unit
            if not units:
                return None
            handles = self._launch_pack(tuple(units.values()), software)
        return _RunningPack(units, handles) if handles else None

    def _release_unstarted(self, units: Sequence[AdmittedAssignment]) -> None:
        """Close the dispatch receipts of units that go back to the queue."""
        for unit in units:
            attempt = unit.admission.attempt
            self._record_fallback_dispatch(
                attempt, ended=True, ownership_state="closed"
            )
            with self.lock:
                self._dispatch_receipts.pop(attempt.assignment.unit_index, None)

    def _pack_ownership(
        self, handles: Sequence[AssignmentHandle | WorkerOwner]
    ) -> OwnershipState:
        states = [handle.ownership_state() for handle in handles]
        if OwnershipState.UNKNOWN in states:
            return OwnershipState.UNKNOWN
        if OwnershipState.PENDING in states:
            return OwnershipState.PENDING
        return OwnershipState.CLOSED

    def _launch_pack(
        self,
        pack: tuple[AdmittedAssignment, ...],
        software: AssignmentSoftware,
    ) -> tuple[AssignmentHandle, ...]:
        attempts = tuple(unit.admission.attempt for unit in pack)
        expected = set(attempts)
        with self.lock:
            self.check_cancelled()
            self._launching = attempts
        try:
            handles = self.runner.launch(
                pack, software=software, dispatch=self._step_dispatch
            )
        except AssignmentLaunchError as error:
            with self.lock:
                self._retain_owners(
                    error.handles, error.worker_owners, expected=expected
                )
                actual = tuple(handle.attempt for handle in error.handles)
                if len(set(actual)) != len(actual) or set(actual) - expected:
                    self._closure_unknown = True
                    msg = "Runner startup error returned foreign or duplicate assignment ownership"
                    raise ValueError(msg) from error
                if launch_cleanup_unknown(
                    error.cancellation.status,
                    has_owner=bool(error.handles or error.worker_owners),
                ):
                    self._closure_unknown = True
                else:
                    self._launching = ()
            raise
        except Exception:
            # Providers must report any started work through AssignmentLaunchError.
            with self.lock:
                self._launching = ()
            raise
        with self.lock:
            self._retain_owners(handles, expected=expected)
            actual = tuple(handle.attempt for handle in handles)
            if expected - set(actual):
                self._closure_unknown = True
            else:
                self._launching = ()
            if actual != attempts:
                msg = "Runner returned changed or incomplete assignment ownership"
                raise ValueError(msg)
        if self.runner.name != "modal":
            for handle in handles:
                self._record_fallback_dispatch(handle.attempt, ended=False)
        return handles

    def _progress_sensitive_values(self) -> tuple[str, ...]:
        return tuple(
            dict.fromkeys(
                (
                    *self.recorder.sensitive_values,
                    *self._sensitive_runtime_values,
                )
            )
        )

    def _handle_unit_progress(
        self, attempt: AssignmentAttempt, progress: UnitProgress
    ) -> None:
        """Mirror validated diagnostic progress from a provider callback."""
        committer = self.tracker.committer
        unit_index = attempt.assignment.unit_index
        snapshot = write_unit_progress(
            committer.delta_root,
            self.record.step_run_id,
            unit_index,
            progress,
            fs=committer.fs,
            sensitive_values=self._progress_sensitive_values(),
        )
        if snapshot is not None and self.progress is not None:
            self.progress.observe_progress(unit_index, snapshot)

    def _poll_local_handle_progress(
        self,
        handle: AssignmentHandle,
        poll_state: dict[AssignmentAttempt, tuple[float, tuple[int, int] | None]],
    ) -> None:
        progress_path_fn = getattr(handle, "progress_file_path", None)
        if not callable(progress_path_fn):
            return
        now = time.monotonic()
        last_checked, last_stat = poll_state.get(handle.attempt, (0.0, None))
        if last_checked > 0.0 and (now - last_checked) < LOCAL_PROGRESS_POLL_SECONDS:
            return
        path = progress_path_fn()
        if path is None:
            return
        try:
            st = path.stat()
        except OSError:
            return
        stat_key = (st.st_mtime_ns, st.st_size)
        poll_state[handle.attempt] = (now, stat_key)
        if stat_key == last_stat:
            return
        try:
            with path.open("rb") as stream:
                raw = stream.read(MAX_PROGRESS_BYTES + 1)
        except OSError:
            return
        committer = self.tracker.committer
        unit_index = handle.attempt.assignment.unit_index
        snapshot = write_unit_progress(
            committer.delta_root,
            self.record.step_run_id,
            unit_index,
            raw,
            fs=committer.fs,
            sensitive_values=self._progress_sensitive_values(),
        )
        if snapshot is not None and self.progress is not None:
            self.progress.observe_progress(unit_index, snapshot)

    def _handle_dispatch_event(self, event: DispatchEvent) -> None:
        """Persist provider-reported dispatch handles immediately as diagnostic JSON."""
        unit_index = event.attempt.assignment.unit_index
        now = datetime.now(UTC)
        with self.lock:
            existing = self._dispatch_receipts.get(unit_index)
            submitted_at = existing.submitted_at if existing is not None else now
            ended_at = (
                now
                if event.ended
                else (existing.ended_at if existing is not None else None)
            )
            receipt = DispatchReceipt(
                pipeline_run_id=self.tracker._pipeline_run_id,
                step_run_id=self.record.step_run_id,
                step_number=self.record.step_number,
                unit_index=unit_index,
                assignment_id=event.attempt.assignment.assignment_id,
                attempt=event.attempt.attempt,
                generation=event.attempt.generation,
                driver_pid=os.getpid(),
                submitted_at=submitted_at,
                ended_at=ended_at,
                provider=event.provider,
                remote_handle_id=(
                    event.remote_handle_id
                    if event.remote_handle_id is not None
                    else (existing.remote_handle_id if existing else None)
                ),
                task_id=(
                    event.task_id
                    if event.task_id is not None
                    else (existing.task_id if existing else None)
                ),
                app_name=(
                    event.app_name
                    if event.app_name is not None
                    else (existing.app_name if existing else None)
                ),
                environment_name=(
                    event.environment_name
                    if event.environment_name is not None
                    else (existing.environment_name if existing else None)
                ),
                callback_apps=(
                    dict(event.callback_apps)
                    if event.callback_apps
                    else (dict(existing.callback_apps) if existing else {})
                ),
                last_observed_phase=(
                    event.last_observed_phase
                    if event.last_observed_phase is not None
                    else (existing.last_observed_phase if existing else None)
                ),
                ownership_state=(
                    event.ownership_state
                    if event.ownership_state is not None
                    else (existing.ownership_state if existing else None)
                ),
            )
            self._dispatch_receipts[unit_index] = receipt
        try:
            write_dispatch_receipt(
                receipt,
                delta_root=self.tracker.committer.delta_root,
                fs=self.tracker.committer.fs,
            )
        except Exception as error:
            with suppress(Exception):
                _LOGGER.warning(
                    "Dispatch receipt write failed for %s unit %d (%s)",
                    self.record.step_run_id,
                    unit_index,
                    type(error).__name__,
                )

    def _record_fallback_dispatch(
        self,
        attempt: AssignmentAttempt,
        *,
        ended: bool,
        ownership_state: Literal["pending", "closed", "unknown"] = "pending",
    ) -> None:
        unit_index = attempt.assignment.unit_index
        with self.lock:
            existing = self._dispatch_receipts.get(unit_index)
            if not ended and existing is not None:
                return
            if ended and existing is not None and existing.ended_at is not None:
                return
        self._handle_dispatch_event(
            DispatchEvent(
                attempt=attempt,
                provider=self.runner.name,
                ownership_state=ownership_state,
                ended=ended,
            )
        )

    def _retain_owners(
        self,
        handles: Sequence[AssignmentHandle],
        owners: Sequence[WorkerOwner] = (),
        *,
        expected: set[AssignmentAttempt] | None = None,
    ) -> None:
        with self.lock:
            self._handles.extend(handles)
            for handle in handles:
                if expected is not None and handle.attempt in expected:
                    self._unit_decisions.setdefault(handle.attempt, threading.RLock())
            for owner in (
                *owners,
                *(handle.worker_owner for handle in handles),
            ):
                if owner is not None and not any(
                    owner is existing for existing in self._worker_owners
                ):
                    self._worker_owners.append(owner)

    def _publish_handle_diagnostics(self, handle: AssignmentHandle) -> None:
        """Persist optional inline worker diagnostics without affecting result authority."""
        ownership = handle.ownership_state()
        self._record_fallback_dispatch(
            handle.attempt,
            ended=True,
            ownership_state=(
                "closed"
                if ownership == OwnershipState.CLOSED
                else "unknown"
                if ownership == OwnershipState.UNKNOWN
                else "pending"
            ),
        )
        committer = self.tracker.committer
        try:
            diagnostics = handle.delivery_diagnostics()
            if diagnostics is None:
                return
            if diagnostics.delivery.attempt != handle.attempt:
                return
            publish_delivery_diagnostics(
                diagnostics, delta_root=committer.delta_root, fs=committer.fs
            )
        except Exception as error:
            with suppress(Exception):
                _LOGGER.warning(
                    "Execution diagnostics unavailable for assignment %s (%s)",
                    handle.attempt.assignment.assignment_id,
                    type(error).__name__,
                )

    def _collect_finished_unit(
        self,
        handle: AssignmentHandle,
        running: _RunningPack,
        failures: dict[int, StepUnitFailure],
        finished: list[SealedDelivery],
        *,
        failed_pack_attempts: set[AssignmentAttempt] | None = None,
    ) -> str | None:
        """Record why a unit failed, or add its delivery to those to accept."""
        committer = self.tracker.committer
        admission_ref = self._admission_by_attempt.get(handle.attempt)
        try:
            receipt = handle.result(timeout=0)
        except CommandOwnershipError:
            self._publish_handle_diagnostics(handle)
            self._closure_unknown = True
            raise
        except AssignmentInfrastructureError as error:
            self._publish_handle_diagnostics(handle)
            if self.failure_policy != FailurePolicy.CONTINUE:
                raise
            diagnostic = self._diagnostic(error)
            index = handle.attempt.assignment.unit_index
            if self.progress:
                self.progress.failure(diagnostic, index, None)
            committer.journal.cancel(
                handle.attempt, reason=diagnostic, kind="infrastructure"
            )
            failures[index] = StepUnitFailure(error=diagnostic)
            return diagnostic
        except WorkerExitError as error:
            self._record_worker_exit(handle, error, running, failures)
            return None
        except CancelledError as error:
            self._publish_handle_diagnostics(handle)
            with self._unit_decisions[handle.attempt]:
                if handle.attempt in self._cancelled_units:
                    failures[handle.attempt.assignment.unit_index] = StepUnitFailure(
                        error=_UNIT_CANCELLED
                    )
                    return None
            pack_aborted = (
                failed_pack_attempts is not None
                and handle.attempt in failed_pack_attempts
            )
            if not self._stop.is_set() and not pack_aborted:
                raise
            index = handle.attempt.assignment.unit_index
            diagnostic = (
                "Unit skipped after pack infrastructure failure"
                if pack_aborted
                else self._diagnostic(error)
            )
            cancel_kind: CancelKind = (
                "step_cancel"
                if self._user_cancelled
                else ("infrastructure" if pack_aborted else "failure")
            )
            committer.journal.cancel(
                handle.attempt, reason=diagnostic, kind=cancel_kind
            )
            failures[index] = StepUnitFailure(error=diagnostic)
            if self.failure_policy == FailurePolicy.FAIL_FAST:
                self._stop.set()
            return None
        except AssignmentExecutionError as error:
            self._publish_handle_diagnostics(handle)
            delivery = error.delivery
            if delivery is not None and delivery.attempt != handle.attempt:
                msg = "Runner returned a failed delivery for another assignment attempt"
                raise ValueError(msg) from error
            if delivery is not None and admission_ref is not None:
                record_replay_configuration(
                    delivery,
                    self._sensitive_runtime_env,
                    admission=admission_ref,
                    delta_root=committer.delta_root,
                    fs=committer.fs,
                )
            failure = StepUnitFailure(
                error=self._diagnostic(error),
                failed_delivery=delivery,
            )
            index = handle.attempt.assignment.unit_index
            self._observed_failures[index] = handle, failure
            if self.progress:
                self.progress.failure(failure.error, index, delivery)
            committer.journal.cancel(
                handle.attempt,
                reason=failure.error,
                kind="failure",
                failed_delivery=delivery,
            )
            failures[index] = StepUnitFailure(error=failure.error)
            if self.failure_policy == FailurePolicy.FAIL_FAST:
                self._stop.set()
            return None
        except Exception:
            self._publish_handle_diagnostics(handle)
            raise
        if receipt.delivery.attempt != handle.attempt:
            msg = "Runner returned a delivery for another assignment attempt"
            raise ValueError(msg)
        validate_staged_delivery_location(receipt, self.dispatch.staging_root)
        self._publish_handle_diagnostics(handle)
        if admission_ref is not None:
            record_replay_configuration(
                receipt,
                self._sensitive_runtime_env,
                admission=admission_ref,
                delta_root=committer.delta_root,
                fs=committer.fs,
            )
        finished.append(receipt)
        return None

    def _accept_finished(
        self,
        finished: Sequence[SealedDelivery],
        failures: dict[int, StepUnitFailure],
    ) -> None:
        """Commit the units that finished since the last pass, in bounded groups.

        A unit's decision stays locked until its group has committed, so cancelling
        it either wins beforehand or finds it accepted. Cancelling the step stops a
        group so that the request can use the store. Its recorded winners are
        finished one by one once that request has been answered, because the same
        cancellation may still have to reach other steps.
        """
        committer = self.tracker.committer
        for group in acceptance_groups(
            finished, delta_root=committer.delta_root, fs=committer.fs
        ):
            with ExitStack() as decisions:
                for receipt in group:
                    decisions.enter_context(
                        self._unit_decisions[receipt.delivery.attempt]
                    )
                self._accept_group(group, failures)

    def _accept_group(
        self,
        group: Sequence[SealedDelivery],
        failures: dict[int, StepUnitFailure],
    ) -> None:
        committer = self.tracker.committer
        current = []
        for receipt in group:
            state = committer.journal.state(receipt.delivery.attempt.assignment)
            if state is not None and state.cancelled and state.winner is None:
                self._record_fenced(receipt, failures)
            else:
                current.append(receipt)
        if not current:
            return
        accept = partial(
            committer.accept_group, preserve_staging=self.dispatch.preserve_staging
        )
        outcomes: list[RetainedCommitPlan | Exception] = []
        try:
            outcomes += accept(current, check_cancelled=self._check_user_cancelled)
        except CancelledError:
            current = self._fence_unclaimed(current, failures)
            if not current:
                return
            self._cancel_answered.wait(CLEANUP_SECONDS)
            for receipt in current:
                outcomes += accept([receipt])
                # The store's lock is not fair: a waiting thread needs time to take it.
                time.sleep(0.01)
        refusals = []
        for receipt, outcome in zip(current, outcomes, strict=True):
            if isinstance(outcome, Exception):
                refusals.append(outcome)
                continue
            self._worker_crashes_in_a_row = 0
            if self.progress:
                self.progress.observe(
                    receipt.delivery.attempt.assignment.unit_index, "accepted"
                )
            if self.replay_diagnostic is not None:
                record_replay_diagnostic(
                    receipt,
                    self.replay_diagnostic,
                    delta_root=committer.delta_root,
                    fs=committer.fs,
                )
        if refusals:
            raise refusals[0]

    def _fence_unclaimed(
        self,
        receipts: Sequence[SealedDelivery],
        failures: dict[int, StepUnitFailure],
    ) -> list[SealedDelivery]:
        """Fence units of a stopped group; return those already recorded as winners."""
        states = self.tracker.committer.journal.cancel_many(
            [receipt.delivery.attempt for receipt in receipts],
            reason="Assignment was fenced before controller acceptance",
            kind="step_cancel",
        )
        claimed = []
        for receipt, state in zip(receipts, states, strict=True):
            if state.winner is None:
                self._record_fenced(receipt, failures)
            else:
                claimed.append(receipt)
        return claimed

    @staticmethod
    def _record_fenced(
        receipt: SealedDelivery, failures: dict[int, StepUnitFailure]
    ) -> None:
        failures[receipt.delivery.attempt.assignment.unit_index] = StepUnitFailure(
            error="Assignment was fenced before controller acceptance"
        )

    def _record_worker_exit(
        self,
        handle: AssignmentHandle,
        error: WorkerExitError,
        running: _RunningPack,
        failures: dict[int, StepUnitFailure],
    ) -> None:
        """Fail the unit the worker was running; keep a unit it never began."""
        attempt = handle.attempt
        index = attempt.assignment.unit_index
        running.exit_cause = self._diagnostic(error)
        if self.failure_policy == FailurePolicy.FAIL_FAST:
            self._stop.set()
        with self._unit_decisions[attempt]:
            if attempt in self._cancelled_units:
                failure = _UNIT_CANCELLED
            elif error.started:
                running.exit_failed_unit = True
                failure = f"Unit {index}: {running.exit_cause}"
                if self.progress:
                    self.progress.failure(failure, index)
            else:
                running.unstarted.append(running.units[attempt])
                return
            self._publish_handle_diagnostics(handle)
            self.tracker.committer.journal.cancel(
                attempt, reason=failure, kind="failure"
            )
            failures[index] = StepUnitFailure(error=failure)

    @property
    def handles(self) -> tuple[AssignmentHandle, ...]:
        """Keep transport owners reachable after partial startup or unknown closure."""
        with self.lock:
            return tuple(self._handles)

    def dispatched_attempts(self) -> tuple[AssignmentAttempt, ...]:
        with self.lock:
            return tuple(self._unit_decisions)

    def ownership_state(self) -> OwnershipState:
        """Keep unresolved owners visible independently of the completed step future."""
        with self.lock:
            if self._closure_unknown:
                return OwnershipState.UNKNOWN
            if self._launching or self.future is None or not self.future.done():
                return OwnershipState.PENDING
        return self._pack_ownership((*self.handles, *self.worker_owners))

    @property
    def worker_owners(self) -> tuple[WorkerOwner, ...]:
        """Retain transport authority even when startup returned no unit handle."""
        with self.lock:
            return tuple(self._worker_owners)

    def cancel(self) -> CancellationAcknowledgement:
        """Fence current units before requesting provider cleanup; never retry."""
        with self.lock:
            if self.future is None:
                msg = "Submit the step before requesting cancellation"
                raise RuntimeError(msg)
            if self.future.done():
                if self.ownership_state() != OwnershipState.CLOSED:
                    self._request_worker_closure(time.monotonic() + CLEANUP_SECONDS)
                    return CancellationAcknowledgement(
                        CancellationStatus.UNKNOWN,
                        "Step result is complete but worker cleanup is unresolved",
                    )
                return CancellationAcknowledgement(
                    CancellationStatus.REJECTED, "Step execution already completed"
                )
            self._user_cancelled = True
            self._stop.set()
            self._cancel_deadline = self._cancel_deadline or (
                time.monotonic() + CLEANUP_SECONDS
            )
        try:
            return self._request_cancellation(self._cancel_deadline)
        finally:
            self._cancel_answered.set()

    def _request_cancellation(self, deadline: float) -> CancellationAcknowledgement:
        state = self._record_cancellation(CancellationStatus.REQUESTED)
        if state.status in TERMINAL_STEP_STATUSES:
            if state.cancellation_status == CancellationStatus.UNKNOWN or (
                self._pack_ownership((*self.handles, *self.worker_owners))
                != OwnershipState.CLOSED
            ):
                self._request_worker_closure(deadline)
                return CancellationAcknowledgement(
                    CancellationStatus.UNKNOWN,
                    "Terminal step still retains unresolved worker cleanup",
                )
            return CancellationAcknowledgement(
                CancellationStatus.REJECTED,
                "Step has already selected its terminal result",
            )
        outcome = self._cancel_live(reason="Step cancelled by user", kind="step_cancel")
        if time.monotonic() >= deadline:
            self._closure_unknown = True
            return CancellationAcknowledgement(
                CancellationStatus.UNKNOWN,
                "Controller work has not settled before the cleanup deadline",
            )
        return outcome

    def cancel_unit(self, attempt: AssignmentAttempt) -> CancellationAcknowledgement:
        """Fence one dispatched attempt and ask only its newest worker to stop it."""
        with self.lock:
            decision = self._unit_decisions.get(attempt)
        if decision is None:
            return CancellationAcknowledgement(
                CancellationStatus.REJECTED, "Unit was not dispatched by this step"
            )
        while not decision.acquire(timeout=0.05):
            # Its group may still be committing, but a recorded winner is final.
            if self._is_decided(attempt):
                return _UNIT_DECIDED
        try:
            prior = self._cancelled_units.get(attempt)
            if prior and prior.status in {
                CancellationStatus.UNKNOWN,
                CancellationStatus.CONFIRMED,
            }:
                return prior
            if self._is_decided(attempt):
                return _UNIT_DECIDED
            self.tracker.committer.journal.cancel(
                attempt, reason=_UNIT_CANCELLED, kind="failure"
            )
            handle = next(
                item for item in reversed(self.handles) if item.attempt == attempt
            )
            try:
                outcome = handle.cancel()
            except Exception:
                outcome = CancellationAcknowledgement(
                    CancellationStatus.UNKNOWN,
                    "Runner did not acknowledge unit cancellation",
                )
            if outcome.status == CancellationStatus.REJECTED:
                ownership = handle.ownership_state()
                if handle.done() and ownership == OwnershipState.CLOSED:
                    outcome = CancellationAcknowledgement(
                        CancellationStatus.CONFIRMED,
                        "Unit closed before result acceptance",
                    )
                elif handle.done() and ownership == OwnershipState.PENDING:
                    outcome = CancellationAcknowledgement(
                        CancellationStatus.REQUESTED,
                        "Unit was fenced; its worker is still closing",
                    )
                else:
                    outcome = CancellationAcknowledgement(
                        CancellationStatus.UNKNOWN,
                        "Unit was fenced but closure is unconfirmed",
                    )
            self._cancelled_units[attempt] = outcome
            if outcome.status == CancellationStatus.UNKNOWN:
                self._closure_unknown = True
            return outcome
        finally:
            decision.release()

    def _is_decided(self, attempt: AssignmentAttempt) -> bool:
        state = self.tracker.committer.journal.state(attempt.assignment)
        return (
            state is None
            or state.attempt != attempt
            or state.winner is not None
            or state.reuse is not None
        )

    def _cancel_live(
        self, *, reason: str, kind: CancelKind
    ) -> CancellationAcknowledgement:
        with self.lock:
            references = tuple(self._admissions)
            handles = tuple(self._handles)
            self._cancel_deadline = self._cancel_deadline or (
                time.monotonic() + CLEANUP_SECONDS
            )
        if references:
            self.tracker.committer.journal.cancel_many(
                [reference.attempt for reference in references],
                reason=reason,
                kind=kind,
            )
        outcomes = []
        for handle in handles:
            try:
                outcomes.append(handle.cancel())
            except Exception:
                self._closure_unknown = True
        if any(item.status == CancellationStatus.UNKNOWN for item in outcomes):
            self._closure_unknown = True
        self._request_worker_closure(self._cancel_deadline)
        expired = time.monotonic() >= self._cancel_deadline
        if self._closure_unknown or (expired and not self._handles_settled()):
            self._closure_unknown = True
            return CancellationAcknowledgement(
                CancellationStatus.UNKNOWN, "Assignment cleanup could not be confirmed"
            )
        return CancellationAcknowledgement(
            CancellationStatus.REQUESTED, "Waiting for execution and provider cleanup"
        )

    def _request_worker_closure(self, deadline: float) -> None:
        for owner in self.worker_owners:
            try:
                owner.request_close(deadline)
            except Exception:
                self._closure_unknown = True

    def _settle_cancellation(self) -> None:
        if self._closure_unknown:
            self._record_cancellation(CancellationStatus.REQUESTED)
            self._record_cancellation(CancellationStatus.UNKNOWN)
        elif self._user_cancelled:
            self._record_cancellation(CancellationStatus.REQUESTED)
            self._record_cancellation(CancellationStatus.CONFIRMED)

    def _finish_error(self, error: Exception, started: float) -> StepResult:
        diagnostic = self._diagnostic(error)
        if self.progress and not self._user_cancelled:
            self.progress.failure(diagnostic, step_error=True)
        if not self._user_cancelled:
            self._record_infrastructure_error(diagnostic, suppress_errors=True)
        self._stop.set()
        cancel_reason = "Step cancelled by user" if self._user_cancelled else diagnostic
        cancel_kind: CancelKind = (
            "step_cancel" if self._user_cancelled else "infrastructure"
        )
        while True:
            outcome = self._cancel_live(reason=cancel_reason, kind=cancel_kind)
            if outcome.status == CancellationStatus.UNKNOWN or self._handles_settled():
                break
            time.sleep(0.02)
        failures = self._terminal_failures(
            {
                reference.attempt.assignment.unit_index: StepUnitFailure(
                    error=diagnostic
                )
                for reference in self._admissions
            }
        )
        self._settle_cancellation()
        state = self.tracker.current_state(self.record.step_run_id)
        if state.status == StepStatus.PENDING:
            return (
                self._cancel_unadmitted()
                if self._user_cancelled
                else self.fail_before_admission(error)
            )
        return self.results.publish_step_result(
            state.step_run_id,
            failures=failures,
            duration_seconds=time.monotonic() - started,
            failure_policy=self.failure_policy,
            infrastructure_error=None if self._user_cancelled else diagnostic,
            extra_metadata=self._reuse_metadata(),
        )

    def _record_infrastructure_error(
        self, error: str, *, suppress_errors: bool = False
    ) -> None:
        if not self._step_admitted or self._infrastructure_error_recorded:
            return
        committer = self.tracker.committer
        try:
            with committer._lock:
                publish_step_infrastructure_error(
                    self.record.step_run_id,
                    error,
                    delta_root=committer.delta_root,
                    fs=committer.fs,
                )
            self._infrastructure_error_recorded = True
        except Exception:
            if not suppress_errors:
                raise
            with suppress(Exception):
                _LOGGER.warning(
                    "Could not record step infrastructure error for %s",
                    self.record.step_run_id,
                    exc_info=True,
                )

    def _terminal_failures(
        self, failures: dict[int, StepUnitFailure]
    ) -> dict[int, StepUnitFailure]:
        selected = dict(failures)
        for index, (handle, failure) in self._observed_failures.items():
            try:
                owner = handle.worker_owner
                owners = (handle,) if owner is None else (handle, owner)
                closed = self._pack_ownership(owners) == OwnershipState.CLOSED
            except Exception:
                closed = False
            if not closed:
                self._closure_unknown = True
            selected[index] = (
                failure if closed else StepUnitFailure(error=failure.error)
            )
        return selected

    def _handles_settled(self) -> bool:
        with self.lock:
            if self._launching:
                return False
            handles = tuple(self._handles)
            owners = tuple(self._worker_owners)
        try:
            ownership = self._pack_ownership((*handles, *owners))
            if ownership == OwnershipState.UNKNOWN:
                self._closure_unknown = True
            return all(handle.done() for handle in handles) and (
                ownership == OwnershipState.CLOSED
            )
        except Exception:
            self._closure_unknown = True
            return False

    def _record_cancellation(self, status: CancellationStatus) -> StepState:
        with self.tracker.committer._lock, self.tracker._lock:
            state = self.tracker.current_state(self.record.step_run_id)
            if (
                status == CancellationStatus.REQUESTED
                and state.cancellation_status is not None
            ):
                status = state.cancellation_status
            current = self.results.record_cancellation(
                self.record.step_run_id,
                CancellationAcknowledgement(status),
            )
        if self.progress:
            self.progress.cancelling = (
                current.cancellation_status == CancellationStatus.REQUESTED
            )
        return current

    def check_cancelled(self) -> None:
        if self._stop.is_set():
            raise CancelledError()

    def _check_user_cancelled(self) -> None:
        if self._user_cancelled:
            raise CancelledError()

    def _cancel_unadmitted(self) -> StepResult:
        self._cancel_live(
            reason="Step cancelled before its units were admitted",
            kind="step_cancel",
        )
        self._settle_cancellation()
        state = self.tracker.current_state(self.record.step_run_id)
        if self._closure_unknown and state.status == StepStatus.PENDING:
            state = self.tracker.transition(
                state.step_run_id, state.status, StepStatus.RUNNING
            )
        result = StepResult(
            step_run_id=state.step_run_id,
            step_number=state.step_number,
            step_name=state.step_name,
            status=StepStatus.FAILED if self._closure_unknown else StepStatus.CANCELLED,
            cancellation_status=CancellationStatus.UNKNOWN
            if self._closure_unknown
            else CancellationStatus.CONFIRMED,
            error="Controller cleanup could not be confirmed"
            if self._closure_unknown
            else "Step cancelled before its units were admitted",
        )
        return self.tracker.transition(
            state.step_run_id, state.status, result.status, result=result
        ).to_step_result()

    def fail_before_admission(self, error: Exception) -> StepResult:
        if self._user_cancelled:
            return self._cancel_unadmitted()
        if self.progress:
            self.progress.failure(self._diagnostic(error), step_error=True)
        if self._admissions:
            self.tracker.committer.journal.cancel_many(
                [reference.attempt for reference in self._admissions],
                reason=self._diagnostic(error),
                kind="infrastructure",
            )
        state = self.tracker.current_state(self.record.step_run_id)
        if state.status in TERMINAL_STEP_STATUSES:
            return state.to_step_result()
        if state.status == StepStatus.PENDING:
            state = self.tracker.transition(
                state.step_run_id, state.status, StepStatus.RUNNING
            )
        result = StepResult(
            step_run_id=state.step_run_id,
            step_number=state.step_number,
            step_name=state.step_name,
            status=StepStatus.FAILED,
            cancellation_status=state.cancellation_status,
            error=self._diagnostic(error),
        )
        return self.tracker.transition(
            state.step_run_id, state.status, result.status, result=result
        ).to_step_result()

    def _diagnostic(self, error: Exception) -> str:
        message = str(error) or type(error).__name__
        if isinstance(error, AssignmentExecutionError):
            call = "/".join(error.call_path) or "<root>"
            phase = f" [{error.phase}]" if error.phase is not None else ""
            message = f"Call {call}{phase}: {message}"
        return redact_values(
            self.recorder.sanitize(message), self._sensitive_runtime_values
        )


def _publish_assignment(
    prepared: UnitInputs,
    plan: CompiledPlan,
    record: StepStartRecord,
    software: AssignmentSoftware,
    committer: RetainedCommitter,
    verify_producer: ProducerVerifier,
) -> AdmissionReference:
    attempt = AssignmentAttempt(
        assignment=prepared.assignment,
        attempt=0,
        generation=0,
        recipe_digest=plan.recipe.digest,
        software_digest=software.software_digest,
        software_cacheable=software.software_cacheable,
        input_context_digest=prepared.boundary.input_context_digest,
        replay_of_execution_run_id=record.replay_of_execution_run_id,
    )
    attempt = with_match_key(attempt, plan.recipe, prepared.boundary)
    if prepared.artifacts is None:
        with committer._read_snapshot() as read:
            return publish_reference_admission(
                attempt,
                plan.recipe,
                prepared.boundary,
                step_number=record.step_number,
                delta_root=committer.delta_root,
                fs=committer.fs,
                verify_stored=read.require_stored,
                view=capture_store_view(read),
            )
    return publish_admission(
        attempt,
        plan.recipe,
        prepared.boundary,
        prepared.artifacts,
        step_number=record.step_number,
        delta_root=committer.delta_root,
        files_root=committer.files_root,
        fs=committer.fs,
        artifact_fs=committer.fs,
        verify_producer=verify_producer,
        external_access=capture_external_access(
            attempt, prepared.artifacts.values(), software
        ),
    )


def _validate_partition_owners(
    prepared: Sequence[UnitInputs], record: StepStartRecord
) -> None:
    if any(
        unit.assignment.step_run_id != record.step_run_id
        or unit.assignment.unit_index != index
        for index, unit in enumerate(prepared)
    ):
        msg = "Input resolver changed the pending step's ordered assignment owners"
        raise ValueError(msg)
