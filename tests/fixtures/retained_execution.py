"""Real native science and sealed storage behind a small controller-test runner."""

from __future__ import annotations

import threading
from collections.abc import Sequence
from concurrent.futures import Future
from dataclasses import dataclass, field

from fsspec.implementations.local import LocalFileSystem

from artisan.composites.base.compiled import CompiledPlan
from artisan.execution.admitted_worker import open_view
from artisan.execution.assignment_transport import (
    AdmittedAssignment,
    AssignmentDispatch,
    WorkerExecutionContext,
)
from artisan.execution.composition import PlanExecution, execute_compiled_plan
from artisan.execution.compute.local import LocalExecuteRouter
from artisan.execution.curator_unit import execute_curator_unit
from artisan.execution.exceptions import AssignmentExecutionError
from artisan.execution.executor import Executor
from artisan.execution.scientific_failure import assignment_science
from artisan.execution.worker_reply import capture_delivery_diagnostics_slot
from artisan.orchestration.runners.assignment import (
    AssignmentSoftware,
)
from artisan.schemas.execution.assignment import (
    AssignmentAttempt,
    DeliveryIdentity,
    StagedDelivery,
    SuccessfulDelivery,
)
from artisan.schemas.execution.delivery_diagnostics import DeliveryDiagnostics
from artisan.schemas.execution.worker_ownership import OwnershipState, WorkerOwner
from artisan.schemas.operation_config.runner_resources import RunnerResources
from artisan.schemas.orchestration.step_lifecycle import (
    CancellationAcknowledgement,
    CancellationStatus,
)
from artisan.storage.core.artifact_store import ArtifactStore
from artisan.storage.io.admission import CapturedAdmission, load_staged_admission
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_seal import stage_retained_result
from artisan.storage.io.streamed_seal import StreamedResult, stage_streamed_result
from artisan.utils.command_supervisor import close_command_scope


@dataclass(frozen=True)
class NativeSoftware:
    software_digest: str = "c" * 64
    software_cacheable: bool = True
    application_modules: tuple[str, ...] = ()


@dataclass(frozen=True)
class NativeHandle:
    attempt: AssignmentAttempt
    future: Future[StagedDelivery]
    _diagnostics: list[DeliveryDiagnostics] = field(
        default_factory=list, repr=False, compare=False, kw_only=True
    )

    @property
    def worker_owner(self) -> WorkerOwner | None:
        return None

    def result(self, timeout: float | None = None) -> StagedDelivery:
        return self.future.result(timeout=timeout)

    def delivery_diagnostics(self) -> DeliveryDiagnostics | None:
        return self._diagnostics[0] if self._diagnostics else None

    def done(self) -> bool:
        return self.future.done()

    def ownership_state(self) -> OwnershipState:
        return OwnershipState.CLOSED if self.future.done() else OwnershipState.PENDING

    def cancel(self) -> CancellationAcknowledgement:
        if self.future.cancel():
            return CancellationAcknowledgement(CancellationStatus.CONFIRMED)
        return CancellationAcknowledgement(
            CancellationStatus.REJECTED
            if self.future.done()
            else CancellationStatus.UNKNOWN
        )


class BaseNativeRunner:
    """Execute each submitted pack sequentially in one thread of this test process."""

    name = "native-test"

    def __init__(self) -> None:
        self.packs: list[tuple[int, ...]] = []
        self.resolutions = 0

    def resolve(
        self,
        plan: CompiledPlan,
        runner_resources: RunnerResources,
        *,
        application_modules: tuple[str, ...] = (),
    ) -> NativeSoftware:
        plan.instantiate()
        self.resolutions += 1
        return NativeSoftware()

    def launch(
        self,
        assignments: Sequence[AdmittedAssignment],
        *,
        software: AssignmentSoftware,
        dispatch: AssignmentDispatch,
    ) -> tuple[NativeHandle, ...]:
        self.packs.append(
            tuple(unit.admission.attempt.assignment.unit_index for unit in assignments)
        )
        handles = tuple(
            NativeHandle(unit.admission.attempt, Future()) for unit in assignments
        )
        threading.Thread(
            target=self._execute, args=(tuple(assignments), handles, dispatch)
        ).start()
        return handles

    def _execute(
        self,
        assignments: tuple[AdmittedAssignment, ...],
        handles: tuple[NativeHandle, ...],
        dispatch: AssignmentDispatch,
    ) -> None:
        for assignment, handle in zip(assignments, handles, strict=True):
            if not handle.future.set_running_or_notify_cancel():
                continue
            with capture_delivery_diagnostics_slot() as slot:
                try:
                    result = self._invoke(assignment, dispatch)
                except BaseException as error:
                    if slot:
                        handle._diagnostics.append(slot[0])
                    handle.future.set_exception(error)
                else:
                    if slot:
                        handle._diagnostics.append(slot[0])
                    handle.future.set_result(result)

    def _invoke(
        self, assignment: AdmittedAssignment, dispatch: AssignmentDispatch
    ) -> StagedDelivery:
        delivery = DeliveryIdentity.new(assignment.admission.attempt)
        try:
            return self._deliver(assignment, dispatch, delivery)
        except AssignmentExecutionError as error:
            raise AssignmentExecutionError(
                str(error),
                phase=error.phase,
                call_path=error.call_path,
                delivery=delivery,
                error_envelope=error.error_envelope,
            ) from None

    def _deliver(
        self,
        assignment: AdmittedAssignment,
        dispatch: AssignmentDispatch,
        delivery: DeliveryIdentity,
    ) -> StagedDelivery:
        context = WorkerExecutionContext.from_dispatch(assignment, dispatch)
        fs = LocalFileSystem()
        with (
            load_staged_admission(
                assignment.admission,
                admission_dir=context.admission_dir,
                carriers_root=context.carriers_root,
            ) as captured,
            Executor(working_root=context.working_root) as executor,
            assignment_science(),
        ):
            store = open_view(captured.record, context)
            result = self._run_plan(
                assignment.plan, captured, delivery, executor, store
            )
            assert close_command_scope()
            staging_root = str(context.output_staging_root)
            successful = SuccessfulDelivery(
                delivery=delivery,
                computation_complete=True,
                cleanup_complete=True,
                read_beyond_inputs=store is not None and store.read_beyond_inputs,
            )
            if isinstance(result, StreamedResult):
                return stage_streamed_result(
                    staging_root,
                    successful,
                    result,
                    pipeline_run_id=captured.record.pipeline_run_id,
                    step_number=captured.record.step_number,
                    fs=fs,
                )
            return stage_retained_result(
                staging_root,
                successful,
                result.projection,
                result.retained_artifacts,
                pipeline_run_id=captured.record.pipeline_run_id,
                step_number=captured.record.step_number,
                fs=fs,
                metadata=result.metadata,
            )

    @staticmethod
    def _run_plan(
        plan: CompiledPlan,
        captured: CapturedAdmission,
        delivery: DeliveryIdentity,
        executor: Executor,
        artifact_store: ArtifactStore | None,
    ) -> PlanExecution | StreamedResult:
        boundary = captured.record.boundary
        artifacts = captured.artifacts
        if artifacts is None:
            assert artifact_store is not None
            return execute_curator_unit(
                plan,
                boundary,
                executor,
                invocation_id=delivery.attempt.assignment.assignment_id,
                step_number=captured.record.step_number,
                artifact_store=artifact_store,
            )
        roots = {
            address for values in boundary.input_roles().values() for address in values
        }
        return execute_compiled_plan(
            plan,
            {
                role: [artifacts[address] for address in values]
                for role, values in boundary.input_roles().items()
            },
            executor,
            invocation_id=delivery.attempt.assignment.assignment_id,
            execute_adapter=lambda _operation, _path: LocalExecuteRouter(),
            context_artifacts={
                address: artifact
                for address, artifact in artifacts.items()
                if address not in roots
            },
            frozen_context=boundary.frozen_context,
            input_attribution=boundary.input_attribution,
            expected_input_context_digest=delivery.attempt.input_context_digest,
            step_number=captured.record.step_number,
            fs=LocalFileSystem(),
        )


class NativeRunner(BaseNativeRunner):
    """In-process native runner holding a store committer for unit-step tests."""

    def __init__(self, committer: RetainedCommitter) -> None:
        super().__init__()
        self.committer = committer
