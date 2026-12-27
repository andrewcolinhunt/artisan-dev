"""Coordinate one whole-stream curator through admission and durable acceptance."""

from __future__ import annotations

import threading
import time
from collections.abc import Sequence
from concurrent.futures import CancelledError, Future
from functools import partial
from typing import TYPE_CHECKING, cast

from artisan.execution.assignment_transport import CuratorDispatch
from artisan.execution.curator_worker import AdmittedCurator
from artisan.execution.recording.durable import configuration_recorder
from artisan.execution.recording.parquet_writer import StagingResult
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.operations.curator.declare_lineage import DeclareLineage
from artisan.orchestration._run_display import StepProgress
from artisan.orchestration.curator_replay import (
    CuratorReplayPreparation,
    prepare_curator_replay_admission,
)
from artisan.orchestration.engine.curator_inputs import prepare_curator_inputs
from artisan.orchestration.engine.pipeline_inputs import resolve_curator_inputs
from artisan.orchestration.engine.pipeline_submission import CapturedStepRequest
from artisan.orchestration.engine.retained_curator import CuratorResults
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.orchestration.engine.zip_ancestry import check_zip_ancestry
from artisan.orchestration.runners.assignment import AssignmentSoftware
from artisan.orchestration.runners.curator import (
    CuratorHandle,
    CuratorLaunchError,
    CuratorRunner,
)
from artisan.schemas.enums import GroupByStrategy
from artisan.schemas.execution.cache_reuse import CacheReuse
from artisan.schemas.execution.curator_admission import (
    CuratorAdmission,
    CuratorAdmissionReference,
)
from artisan.schemas.execution.replay import ReplayDiagnostic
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
from artisan.storage.cache.curator_lookup import (
    CuratorCacheHit,
    CuratorMiss,
    lookup_curator,
)
from artisan.storage.cache.retained_identity import ineligible_reason
from artisan.storage.core.curator_reader import CuratorReader
from artisan.storage.core.curator_staging import read_staged_curator_execution
from artisan.utils._command_supervisor import CLEANUP_SECONDS
from artisan.utils.command_supervisor import CommandOwnershipError
from artisan.utils.configuration_secrets import sensitive_environment
from artisan.utils.external_tools import redact_values

if TYPE_CHECKING:
    from artisan.orchestration._step_queue import RunSteps


class CuratorStep:
    """Run one curator stream and retain ownership through publication and cleanup."""

    _reference: CuratorAdmissionReference | None
    _replay_diagnostic: ReplayDiagnostic | None

    def execute(self, run: RunSteps) -> StepResult:
        """Run the queued attempt and publish its terminal result."""
        started = time.monotonic()
        try:
            self.check_cancelled()
            source = self.source
            if isinstance(source, CapturedStepRequest):
                run.wait_to_start(self, source.inputs)
                operation = cast(OperationDefinition, source.instantiate())
                inputs = resolve_curator_inputs(
                    source.inputs,
                    record=self.record,
                    committer=self.tracker.committer,
                    storage=self.dispatch.storage,
                    check_cancelled=partial(run.check_cancellation, self),
                    input_specs=operation.inputs,
                )
                if inputs and not any(inputs.values()):
                    return run.skip_empty_inputs(self)
                if (
                    isinstance(operation, DeclareLineage)
                    and operation.params.pairing == GroupByStrategy.ZIP
                ):
                    check_zip_ancestry(
                        inputs, self.tracker.committer, setting="pairing", lineage=False
                    )
                run.check_cancellation(self)
            else:
                operation = source.operation
            self.check_cancelled()
            software = self.runner.resolve_curator(
                operation,
                self.runner_resources,
                application_modules=self.dispatch.application_modules,
            )
            self.check_cancelled()
            if isinstance(source, CuratorReplayPreparation):
                admission, self._replay_diagnostic = prepare_curator_replay_admission(
                    source,
                    self.record,
                    software_digest=software.software_digest,
                    software_cacheable=software.software_cacheable,
                    committer=self.tracker.committer,
                )
            else:
                admission = prepare_curator_inputs(
                    operation,
                    self.record,
                    inputs,
                    software_digest=software.software_digest,
                    software_cacheable=software.software_cacheable,
                    committer=self.tracker.committer,
                )
            with self.tracker.committer._lock:
                self.check_cancelled()
                self._reference = self.results.admit(admission)
            self.check_cancelled()
            reason = ineligible_reason(
                skip_cache=self.skip_cache,
                cacheable=admission.cacheable,
                software_cacheable=admission.software_cacheable,
            )
            unrecorded = not admission.software_cacheable and admission.cacheable
            if self.progress and unrecorded:
                self.progress.unrecorded_runner = self.runner.name
            miss = None if reason is None else CuratorMiss(reason)
            if miss is None:
                found = lookup_curator(self._reference, reader=self.reader)
                self.check_cancelled()
                if isinstance(found, CuratorCacheHit):
                    return self.results.reuse(found)
                miss = found
            self._report_miss(miss)
            if self.progress:
                self.progress.activity = "running"
            handle = self._launch_curator(operation, self._reference, software)
            staged = self._wait_for_staged_result(handle)
            self.check_cancelled()
            return self._publish_staged_result(admission, staged, started)
        except CommandOwnershipError as error:
            self._closure_unknown = True
            return self.finish_failure(error)
        except CuratorLaunchError as error:
            if self._reference is None:
                self._retain(error.handles, error.worker_owners)
                if launch_cleanup_unknown(
                    error.cancellation.status,
                    has_owner=bool(error.handles or error.worker_owners),
                ):
                    self._closure_unknown = True
                if error.handles:
                    message = "Software resolution returned scientific curator handles"
                    return self.finish_failure(ValueError(message))
            return self.finish_failure(error)
        except Exception as error:
            return self.finish_failure(error)

    def __init__(
        self,
        record: StepStartRecord,
        *,
        source: CapturedStepRequest | CuratorReplayPreparation,
        tracker: RetainedStepTracker,
        runner: CuratorRunner,
        dispatch: CuratorDispatch,
        replay_resources: RunnerResources | None = None,
    ) -> None:
        self.progress: StepProgress | None = None
        self.record = record
        self.source = source
        self.tracker = tracker
        self.results = CuratorResults(
            tracker, dispatch.staging_root, preserve_staging=dispatch.preserve_staging
        )
        self.reader = CuratorReader(tracker.committer)
        self.runner = runner
        self.dispatch = dispatch
        if isinstance(source, CapturedStepRequest):
            self.runner_resources = source.resources
            self.skip_cache = source.skip_cache
            self.recorder = source.recorder
            replay = None
        else:
            self.runner_resources = (
                replay_resources or RunnerResources.model_validate({})
            ).model_copy(deep=True)
            self.skip_cache = True
            self.recorder = configuration_recorder(source.operation)
            self.recorder.add_sensitive_data(source.recorder.sensitive_values)
            replay = source
        if replay is not None and dict(dispatch.runtime_env) != replay.runtime_env:
            msg = "Curator replay must dispatch its restored runtime values"
            raise ValueError(msg)
        self._replay_diagnostic = None
        self.recorder._learn_json(dispatch.storage)
        self._sensitive_runtime_values = tuple(
            sensitive_environment(
                dispatch.runtime_env, dispatch.public_runtime_env
            ).values()
        )
        self.recorder.add_sensitive_data(self._sensitive_runtime_values)
        self.lock = threading.RLock()
        self._stop = threading.Event()
        self._launching: CuratorAdmissionReference | None = None
        self._reference = None
        self._handles: list[CuratorHandle] = []
        self._worker_owners: list[WorkerOwner] = []
        self.future: Future[StepResult] | None = None
        self._cancel_deadline: float | None = None
        self._user_cancelled = False
        self._closure_unknown = False

    def _report_miss(self, miss: CuratorMiss) -> None:
        """Show the reason in the run output; curator results do not store it."""
        if self.progress:
            reuse = CacheReuse()
            reuse.add(miss.reason, roles=miss.recomputed_inputs)
            self.progress.reuse = reuse

    def _launch_curator(
        self,
        operation: OperationDefinition,
        reference: CuratorAdmissionReference,
        software: AssignmentSoftware,
    ) -> CuratorHandle:
        call = AdmittedCurator(
            operation,
            reference,
            self._replay_diagnostic,
            sensitive_values=self.recorder.sensitive_values,
        )
        with self.lock:
            self.check_cancelled()
            self._launching = reference
        try:
            handle = self.runner.launch_curator(
                call, software=software, dispatch=self.dispatch
            )
        except CuratorLaunchError as error:
            with self.lock:
                self._retain(error.handles, error.worker_owners)
                if len(error.handles) > 1 or any(
                    handle.admission != reference for handle in error.handles
                ):
                    self._closure_unknown = True
                    msg = "Runner startup error returned foreign or duplicate curator ownership"
                    raise ValueError(msg) from error
                if launch_cleanup_unknown(
                    error.cancellation.status,
                    has_owner=bool(error.handles or error.worker_owners),
                ):
                    self._closure_unknown = True
                else:
                    self._launching = None
            raise
        except Exception:
            with self.lock:
                self._launching = None
            raise
        with self.lock:
            self._retain((handle,))
            if handle.admission != reference:
                self._closure_unknown = True
                msg = "Runner returned another curator admission"
                raise ValueError(msg)
            self._launching = None
        return handle

    def _retain(
        self, handles: Sequence[CuratorHandle], owners: Sequence[WorkerOwner] = ()
    ) -> None:
        with self.lock:
            self._handles.extend(handles)
            for owner in (*owners, *(handle.worker_owner for handle in handles)):
                if owner is not None and not any(
                    owner is existing for existing in self._worker_owners
                ):
                    self._worker_owners.append(owner)

    def _wait_for_staged_result(self, handle: CuratorHandle) -> StagingResult:
        while True:
            self.check_cancelled()
            state = self._owners_state()
            if state == OwnershipState.UNKNOWN:
                self._closure_unknown = True
                msg = "Curator worker cleanup could not be confirmed"
                raise CommandOwnershipError(msg)
            if handle.done() and state == OwnershipState.CLOSED:
                return handle.result(timeout=0)
            time.sleep(0.02)

    def _publish_staged_result(
        self, admission: CuratorAdmission, staged: StagingResult, started: float
    ) -> StepResult:
        outcome = staged.cancellation_acknowledgement
        if outcome is not None and outcome.status != CancellationStatus.REJECTED:
            if outcome.status == CancellationStatus.UNKNOWN:
                self._closure_unknown = True
            msg = "Curator worker reported cancellation before publication"
            raise RuntimeError(msg)
        if staged.execution_run_id is None:
            raise RuntimeError(staged.error or "Curator returned no sealed execution")
        result, timestamp = read_staged_curator_execution(
            admission,
            staged.execution_run_id,
            staging_root=self.dispatch.staging_root,
            committer=self.tracker.committer,
            duration_seconds=time.monotonic() - started,
        )
        if self.progress and result.error:
            self.progress.failure(self.recorder.sanitize(result.error))
        self.check_cancelled()
        assert self._reference is not None
        published = self.results.finish(
            self._reference, staged.execution_run_id, result
        )
        if self.progress and published == result and result.failed_count:
            self.progress.curator_log = (staged.execution_run_id, timestamp)
        return published

    @property
    def handles(self) -> tuple[CuratorHandle, ...]:
        """Retain invocation ownership after result delivery or failed startup."""
        with self.lock:
            return tuple(self._handles)

    @property
    def worker_owners(self) -> tuple[WorkerOwner, ...]:
        """Retain transport owners even when startup produced no invocation handle."""
        with self.lock:
            return tuple(self._worker_owners)

    def ownership_state(self) -> OwnershipState:
        """Report worker closure independently of the terminal future."""
        with self.lock:
            if self._closure_unknown:
                return OwnershipState.UNKNOWN
            if self.future is None or not self.future.done():
                return OwnershipState.PENDING
        return self._owners_state()

    def cancel(self) -> CancellationAcknowledgement:
        """Fence publication before asking retained owners to stop their workers."""
        with self.lock:
            if self.future is None:
                msg = "Submit the curator before requesting cancellation"
                raise RuntimeError(msg)
            if self.future.done():
                if self.ownership_state() == OwnershipState.CLOSED:
                    return CancellationAcknowledgement(
                        CancellationStatus.REJECTED, "Curator already completed"
                    )
                self._request_closure(time.monotonic() + CLEANUP_SECONDS)
                return CancellationAcknowledgement(
                    CancellationStatus.UNKNOWN, "Curator worker cleanup is unresolved"
                )
            self._user_cancelled = True
            self._stop.set()
            self._cancel_deadline = self._cancel_deadline or (
                time.monotonic() + CLEANUP_SECONDS
            )
        state = self._record_cancellation(CancellationStatus.REQUESTED)
        if (
            state.status in TERMINAL_STEP_STATUSES
            and self._owners_state() == OwnershipState.CLOSED
            and not self._closure_unknown
        ):
            return CancellationAcknowledgement(
                CancellationStatus.REJECTED, "Curator already selected its result"
            )
        self._request_closure(self._cancel_deadline)
        if self._closure_unknown or time.monotonic() >= self._cancel_deadline:
            self._closure_unknown = True
            return CancellationAcknowledgement(
                CancellationStatus.UNKNOWN, "Curator cleanup could not be confirmed"
            )
        return CancellationAcknowledgement(
            CancellationStatus.REQUESTED, "Waiting for curator execution and cleanup"
        )

    def finish_failure(self, error: Exception) -> StepResult:
        message = redact_values(
            self.recorder.sanitize(str(error) or type(error).__name__),
            self._sensitive_runtime_values,
        )
        if self.progress and not self._user_cancelled:
            self.progress.failure(message, step_error=True)
        self._stop.set()
        with self.lock:
            self._cancel_deadline = self._cancel_deadline or (
                time.monotonic() + CLEANUP_SECONDS
            )
        while True:
            self._request_closure(self._cancel_deadline)
            if self._closure_unknown or self._owners_settled():
                break
            if time.monotonic() >= self._cancel_deadline:
                self._closure_unknown = True
                break
            time.sleep(0.02)
        if self._closure_unknown or self._user_cancelled:
            self._record_cancellation(CancellationStatus.REQUESTED)
            self._record_cancellation(
                CancellationStatus.UNKNOWN
                if self._closure_unknown
                else CancellationStatus.CONFIRMED
            )
        state = self.tracker.current_state(self.record.step_run_id)
        if state.status in TERMINAL_STEP_STATUSES:
            return state.to_step_result()
        if self._reference is not None:
            return self.results.finish_without_execution(self._reference, error=message)
        cancelled = state.cancellation_status == CancellationStatus.CONFIRMED
        if not cancelled and state.status == StepStatus.PENDING:
            state = self.tracker.transition(
                state.step_run_id, state.status, StepStatus.RUNNING
            )
        result = StepResult(
            step_run_id=state.step_run_id,
            step_number=state.step_number,
            step_name=state.step_name,
            status=StepStatus.CANCELLED if cancelled else StepStatus.FAILED,
            cancellation_status=state.cancellation_status,
            error=message,
        )
        return self.tracker.transition(
            state.step_run_id, state.status, result.status, result=result
        ).to_step_result()

    def _record_cancellation(self, status: CancellationStatus) -> StepState:
        with self.tracker.committer._lock, self.tracker._lock:
            state = self.tracker.current_state(self.record.step_run_id)
            if (
                status == CancellationStatus.REQUESTED
                and state.cancellation_status is not None
            ):
                status = state.cancellation_status
            current = self.results.record_cancellation(
                self.record.step_run_id, CancellationAcknowledgement(status)
            )
        if self.progress:
            self.progress.cancelling = (
                current.cancellation_status == CancellationStatus.REQUESTED
            )
        return current

    def _owners_state(self) -> OwnershipState:
        try:
            with self.lock:
                if self._launching is not None:
                    return OwnershipState.PENDING
                owners: tuple[CuratorHandle | WorkerOwner, ...] = (
                    *self._handles,
                    *self._worker_owners,
                )
            states = [item.ownership_state() for item in owners]
        except Exception:
            self._closure_unknown = True
            return OwnershipState.UNKNOWN
        if OwnershipState.UNKNOWN in states:
            return OwnershipState.UNKNOWN
        if OwnershipState.PENDING in states:
            return OwnershipState.PENDING
        return OwnershipState.CLOSED

    def _owners_settled(self) -> bool:
        try:
            state = self._owners_state()
            if state == OwnershipState.UNKNOWN:
                self._closure_unknown = True
            return state == OwnershipState.CLOSED and all(
                item.done() for item in self.handles
            )
        except Exception:
            self._closure_unknown = True
            return False

    def _request_closure(self, deadline: float) -> None:
        for handle in self.handles:
            try:
                outcome = handle.cancel()
                if outcome.status == CancellationStatus.UNKNOWN:
                    self._closure_unknown = True
            except Exception:
                self._closure_unknown = True
        for owner in self.worker_owners:
            try:
                owner.request_close(deadline)
            except Exception:
                self._closure_unknown = True

    def check_cancelled(self) -> None:
        if self._stop.is_set():
            raise CancelledError()
