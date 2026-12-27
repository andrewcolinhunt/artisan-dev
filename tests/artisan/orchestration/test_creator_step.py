"""Controller submission preserves scientific boundaries and accepted ownership."""

from __future__ import annotations

import json
import threading
import time
from collections import Counter
from collections.abc import Mapping, Sequence
from concurrent.futures import CancelledError, Future, ThreadPoolExecutor
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from fixtures.composition_operations import (
    Iterate,
    PredictMeasure,
    Transform,
    coordinate,
    structure,
)
from fixtures.public_environment import (
    MESSAGE,
    PUBLIC_RUNTIME_ENV,
    REDACTED_MESSAGE,
    RUNTIME_ENV,
)
from fixtures.retained_execution import NativeHandle, NativeRunner, NativeSoftware

from artisan.composites.base.compiled import CompiledPlan
from artisan.composites.base.compiler import compile_definition
from artisan.composites.base.composite_definition import CompositeDefinition
from artisan.errors import StoreIntegrityError
from artisan.execution.assignment import Assignment
from artisan.execution.assignment_transport import (
    AdmittedAssignment,
    AssignmentDispatch,
)
from artisan.execution.composition import ExecuteAdapter
from artisan.execution.exceptions import (
    AssignmentExecutionError,
    AssignmentInfrastructureError,
    WorkerExitError,
)
from artisan.operations.base import OperationDefinition
from artisan.orchestration import _creator_step
from artisan.orchestration._creator_step import CreatorStep
from artisan.orchestration._run_display import StepProgress
from artisan.orchestration._step_queue import RunSteps
from artisan.orchestration.engine.pipeline_inputs import normalize_pipeline_inputs
from artisan.orchestration.engine.pipeline_submission import (
    freeze_submission,
)
from artisan.orchestration.engine.retained_inputs import (
    UnitInputs,
)
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.orchestration.retained_replay import Definition, prepare_retained_replay
from artisan.orchestration.runners.assignment import (
    AssignmentHandle,
    AssignmentLaunchError,
    AssignmentSoftware,
)
from artisan.orchestration.step_future import StepFuture
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.enums import CachePolicy, FailurePolicy
from artisan.schemas.execution.admission import AdmissionReference
from artisan.schemas.execution.assignment import (
    AssignmentIdentity,
    DeliveryIdentity,
    SealedDelivery,
)
from artisan.schemas.execution.batch_strategy import BatchStrategy
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.execution.worker_ownership import OwnershipState, WorkerOwner
from artisan.schemas.operation_config.runner_resources import RunnerResources
from artisan.schemas.orchestration.step_lifecycle import (
    CancellationAcknowledgement,
    CancellationStatus,
    StepDisposition,
    StepStatus,
)
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.schemas.orchestration.step_state import StepState
from artisan.schemas.specs.input_models import PreprocessInput
from artisan.storage.cache import retained_lookup
from artisan.storage.core.retained_reader import AcceptedArtifact
from artisan.storage.io.admission import ProducerVerifier
from artisan.storage.io.delta_files import DeltaSnapshot
from artisan.storage.io.retained_commit import RetainedCommitter, _CheckedDelivery
from artisan.storage.io.retained_plan import RetainedCommitPlan
from artisan.storage.io.retained_read import RetainedReadSnapshot
from artisan.storage.io.retained_store import create_retained_store
from artisan.storage.io.step_result_plan import StepUnitFailure


def _execution(
    root: Path,
    definition: type[CompositeDefinition] | type[OperationDefinition],
    inputs: Mapping[str, Sequence[Artifact | AcceptedArtifact]],
    *,
    step_number: int = 0,
    step_run_id: str | None = None,
    runner: NativeRunner | None = None,
    batch: BatchStrategy | None = None,
    preserve_staging: bool = False,
    runtime_env: Mapping[str, str] | None = None,
    public_runtime_env: tuple[str, ...] = (),
) -> CreatorStep:
    storage = StorageConfig()
    committer = (
        runner.committer
        if runner is not None
        else create_retained_store(
            str(root / "store"), str(root / "store" / "files"), fs=storage.filesystem()
        )
    )
    tracker = RetainedStepTracker(committer, "synthetic-pipeline")
    runner = runner or NativeRunner(committer)
    plan = compile_definition(definition)
    identity = step_run_id or f"{step_number + 1:032x}"
    record = StepStartRecord(
        step_run_id=identity,
        step_number=step_number,
        step_name=definition.name,
        operation_class=f"{plan.recipe.definition.module}.{plan.recipe.definition.qualname}",
        params_json=plan.recipe.params_json,
        input_refs_json="{}",
        compute_backend=runner.name,
        compute_options_json="{}",
        output_roles_json=json.dumps(sorted(item.role for item in plan.recipe.outputs)),
        output_types_json=json.dumps(
            {item.role: item.artifact_type for item in plan.recipe.outputs}
        ),
    )
    return CreatorStep(
        record,
        source=freeze_submission(
            definition,
            batch_strategy=batch,
            inputs=normalize_pipeline_inputs(
                inputs, store_identity=committer.store_identity
            ),
        ),
        tracker=tracker,
        runner=runner,
        dispatch=AssignmentDispatch(
            Path(committer.delta_root) / "_artisan" / "admissions",
            Path(committer.files_root),
            root / "staging",
            root / "workers",
            runtime_env=runtime_env or {},
            public_runtime_env=public_runtime_env,
            preserve_staging=preserve_staging,
        ),
        storage=storage,
    )


@pytest.mark.parametrize(
    ("definition", "expected"), [(PredictMeasure, 1), (Iterate, 14)]
)
@pytest.mark.parametrize("preserve", [False, True])
def test_composite_step_publishes_exact_outputs(
    tmp_path: Path,
    definition: type[CompositeDefinition],
    expected: int,
    preserve: bool,
) -> None:
    execution = _execution(
        tmp_path,
        definition,
        {"structure": [structure(0)]},
        preserve_staging=preserve,
    )
    with ThreadPoolExecutor() as pool:
        final = RunSteps().submit(execution, pool).result(timeout=30)
    assert final.status == StepStatus.SUCCEEDED, final.model_dump_json()
    assert final.total_count == 1
    outputs = {
        item.role: item.occurrences
        for item in execution.results.outputs(execution.record.step_run_id)
    }
    selected = outputs["structure"][0]
    assert coordinate(selected.artifact) == expected
    metric = outputs["metrics"][0]
    assert execution.reader.associated(selected.reference, "metric") == (metric,)
    receipt = execution.handles[0].result()
    accepted = execution.reader.read(receipt)
    assert execution.tracker.committer.fs.exists(receipt.seal_uri) == preserve
    assert not accepted.support
    assert len(accepted.projection.occurrences) == 3
    if definition is Iterate:
        assert metric.artifact.values == {"selected": 14, "history": [2, 6, 14]}


def test_unqualified_software_can_execute_but_cannot_supply_or_consume_cache(
    tmp_path: Path,
) -> None:
    class ObservedRunner(NativeRunner):
        qualified = False

        def resolve(
            self,
            plan: CompiledPlan,
            runner_resources: RunnerResources,
            *,
            application_modules: tuple[str, ...] = (),
        ) -> NativeSoftware:
            return NativeSoftware(software_cacheable=self.qualified)

    initial = _execution(tmp_path, PredictMeasure, {"structure": [structure(0)]})
    runner = ObservedRunner(initial.tracker.committer)
    with ThreadPoolExecutor() as pool:
        for index, qualified in enumerate((False, False, True, True, False)):
            runner.qualified = qualified
            execution = _execution(
                tmp_path,
                PredictMeasure,
                {"structure": [structure(0)]},
                step_number=index,
                runner=runner,
            )
            result = RunSteps().submit(execution, pool).result()
            assert result.status == StepStatus.SUCCEEDED, result.error
            assert (result.disposition == StepDisposition.CACHE_HIT) == (index == 3)
            for handle in execution.handles:
                with execution.reader.capture_inputs(handle.result()) as captured:
                    assert captured.record.attempt.software_cacheable is qualified
    assert len(runner.packs) == 4


def test_pending_owner_precedes_operational_failure(tmp_path: Path) -> None:
    execution = _execution(tmp_path, PredictMeasure, {"structure": [structure(0)]})

    def fail(*args, **kwargs) -> AssignmentSoftware:
        assert (
            execution.tracker.current_state(execution.record.step_run_id).status
            == StepStatus.PENDING
        )
        message = "prepared software unavailable"
        raise RuntimeError(message)

    execution.runner.resolve = fail
    with ThreadPoolExecutor() as pool:
        final = RunSteps().submit(execution, pool).result()
    assert final.status == StepStatus.FAILED
    assert final.error == "prepared software unavailable"
    assert final.total_count == 0
    assert not execution.handles


def test_empty_input_skips_without_resolving_software(tmp_path: Path) -> None:
    execution = _execution(tmp_path, PredictMeasure, {"structure": []})
    with ThreadPoolExecutor() as pool:
        final = RunSteps().submit(execution, pool).result()
    assert final.status == StepStatus.SKIPPED
    assert isinstance(execution.runner, NativeRunner)
    assert execution.runner.resolutions == 0
    assert final.metadata == {"skip_reason": "empty_inputs"}


def test_pending_future_does_not_block_submit(tmp_path: Path) -> None:
    execution = _execution(tmp_path, PredictMeasure, {"structure": [structure(0)]})
    entered, release = threading.Event(), threading.Event()
    original = execution.runner.resolve

    def waiting(*args, **kwargs) -> AssignmentSoftware:
        entered.set()
        assert release.wait(10)
        return original(*args, **kwargs)

    execution.runner.resolve = waiting
    with ThreadPoolExecutor() as pool:
        future = RunSteps().submit(execution, pool)
        assert entered.wait(5)
        assert future.status == StepStatus.PENDING
        assert not future.done
        release.set()
        assert future.result(timeout=30).status == StepStatus.SUCCEEDED


class _GatedRunner(NativeRunner):
    def __init__(self, source: NativeRunner, *, blocked_index: int = 1) -> None:
        super().__init__(source.committer)
        self.blocked_index = blocked_index
        self.entered = threading.Event()
        self.release = threading.Event()

    def _invoke(
        self, assignment: AdmittedAssignment, dispatch: AssignmentDispatch
    ) -> SealedDelivery:
        if assignment.admission.attempt.assignment.unit_index == self.blocked_index:
            self.entered.set()
            assert self.release.wait(20)
        return super()._invoke(assignment, dispatch)


def _wait_for_dispatched_pair(
    execution: CreatorStep,
) -> tuple[AssignmentHandle, AssignmentHandle]:
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        handles = execution.handles
        if len(handles) == 2:
            return handles[0], handles[1]
        time.sleep(0.01)
    pytest.fail("Controller did not register both unit handles")


def test_cancel_one_dispatched_unit_preserves_sibling_and_accepted_result(
    tmp_path: Path,
) -> None:
    execution = _execution(
        tmp_path,
        PredictMeasure,
        {"structure": [structure(0), structure(1)]},
        batch=BatchStrategy(units_per_worker=2),
    )
    assert isinstance(execution.runner, NativeRunner)
    runner = _GatedRunner(execution.runner, blocked_index=0)
    execution.runner = runner
    with ThreadPoolExecutor() as pool:
        step = RunSteps().submit(execution, pool)
        try:
            assert runner.entered.wait(15)
            first, second = _wait_for_dispatched_pair(execution)
            assert (
                execution.cancel_unit(second.attempt).status
                == CancellationStatus.CONFIRMED
            )
            assert (
                execution.cancel_unit(second.attempt).status
                == CancellationStatus.CONFIRMED
            )
        finally:
            runner.release.set()
        result = step.result(timeout=30)
    assert (result.succeeded_count, result.failed_count) == (1, 1)
    assert execution.cancel_unit(first.attempt).status == CancellationStatus.REJECTED
    winner = runner.committer.journal.state(first.attempt.assignment)
    fenced = runner.committer.journal.state(second.attempt.assignment)
    assert winner is not None
    assert winner.winner is not None
    assert not winner.cancelled
    assert fenced is not None
    assert fenced.cancelled
    assert fenced.winner is None


def test_unit_with_unconfirmed_stop_rejects_late_result_and_keeps_uncertainty(
    tmp_path: Path,
) -> None:
    execution = _execution(
        tmp_path,
        PredictMeasure,
        {"structure": [structure(0), structure(1)]},
        batch=BatchStrategy(units_per_worker=2),
    )
    assert isinstance(execution.runner, NativeRunner)
    runner = _GatedRunner(execution.runner, blocked_index=0)
    execution.runner = runner
    with ThreadPoolExecutor() as pool:
        step = RunSteps().submit(execution, pool)
        try:
            assert runner.entered.wait(15)
            first, second = _wait_for_dispatched_pair(execution)
            assert (
                execution.cancel_unit(first.attempt).status
                == CancellationStatus.UNKNOWN
            )
        finally:
            runner.release.set()
        result = step.result(timeout=30)
    assert result.cancellation_status == CancellationStatus.UNKNOWN
    assert execution.cancel_unit(first.attempt).status == CancellationStatus.UNKNOWN
    fenced = runner.committer.journal.state(first.attempt.assignment)
    assert fenced is not None
    assert fenced.winner is None
    sibling = runner.committer.journal.state(second.attempt.assignment)
    assert sibling is not None
    assert sibling.winner is not None


def test_slow_sibling_acceptance_does_not_block_targeted_cancel(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    execution = _execution(
        tmp_path,
        PredictMeasure,
        {"structure": [structure(0), structure(1)]},
        batch=BatchStrategy(units_per_worker=2),
    )
    writing, release = threading.Event(), threading.Event()
    committer = execution.tracker.committer
    original = committer.accept_group

    def accept(
        receipts: Sequence[SealedDelivery], **options: Any
    ) -> tuple[RetainedCommitPlan | Exception, ...]:
        writing.set()
        assert release.wait(15)
        return original(receipts, **options)

    monkeypatch.setattr(committer, "accept_group", accept)
    with ThreadPoolExecutor() as pool:
        step = RunSteps().submit(execution, pool)
        try:
            assert writing.wait(15)
            _, second = _wait_for_dispatched_pair(execution)
            outcome = pool.submit(execution.cancel_unit, second.attempt).result(
                timeout=5
            )
            assert outcome.status in {
                CancellationStatus.CONFIRMED,
                CancellationStatus.UNKNOWN,
            }
        finally:
            release.set()
        result = step.result(timeout=30)
    assert result.succeeded_count == 1


def test_pack_slot_waits_for_every_member_and_preserves_unit_order(
    tmp_path: Path,
) -> None:
    execution = _execution(
        tmp_path,
        PredictMeasure,
        {"structure": [structure(index) for index in range(4)]},
        batch=BatchStrategy(units_per_worker=2, max_workers=1),
    )
    assert isinstance(execution.runner, NativeRunner)
    runner = _GatedRunner(execution.runner)
    execution.runner = runner
    with ThreadPoolExecutor() as pool:
        future = RunSteps().submit(execution, pool)
        try:
            assert runner.entered.wait(15)
            assert execution.handles[0].done()
            time.sleep(0.1)
            assert runner.packs == [(0, 1)]
            assert not future.done
        finally:
            runner.release.set()
        final = future.result(timeout=30)
    assert final.status == StepStatus.SUCCEEDED
    assert final.total_count == 4
    assert runner.packs == [(0, 1), (2, 3)]
    outputs = next(
        role.occurrences
        for role in execution.results.outputs(execution.record.step_run_id)
        if role.role == "structure"
    )
    assert [coordinate(item.artifact) for item in outputs] == [1, 2, 3, 4]
    assert (
        len({handle.result().delivery.delivery_id for handle in execution.handles}) == 4
    )


class _TransportOwner:
    def __init__(self) -> None:
        self.state = OwnershipState.PENDING
        self.close_on_request = False
        self.requests: list[float] = []

    def ownership_state(self) -> OwnershipState:
        return self.state

    def request_close(self, deadline: float) -> None:
        self.requests.append(deadline)
        if self.close_on_request:
            self.state = OwnershipState.CLOSED


@dataclass(frozen=True)
class _TransportHandle(NativeHandle):
    owner: WorkerOwner

    @property
    def worker_owner(self) -> WorkerOwner:
        return self.owner

    def ownership_state(self) -> OwnershipState:
        return self.owner.ownership_state()


class _TransportRunner(NativeRunner):
    def __init__(self, source: NativeRunner) -> None:
        super().__init__(source.committer)
        self.owner = _TransportOwner()

    def launch(
        self,
        assignments: Sequence[AdmittedAssignment],
        *,
        software: AssignmentSoftware,
        dispatch: AssignmentDispatch,
    ) -> tuple[NativeHandle, ...]:
        return tuple(
            _TransportHandle(handle.attempt, handle.future, self.owner)
            for handle in super().launch(
                assignments, software=software, dispatch=dispatch
            )
        )


@pytest.mark.parametrize("closure", [OwnershipState.CLOSED, OwnershipState.UNKNOWN])
def test_accepted_unit_retains_pack_capacity_until_transport_closes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, closure: OwnershipState
) -> None:
    execution = _execution(
        tmp_path,
        PredictMeasure,
        {"structure": [structure(0), structure(1)]},
        batch=BatchStrategy(units_per_worker=1, max_workers=1),
    )
    assert isinstance(execution.runner, NativeRunner)
    runner = _TransportRunner(execution.runner)
    execution.runner = runner
    accepted = threading.Event()
    original = execution.tracker.committer.accept_group

    def accept(
        receipts: Sequence[SealedDelivery], **options: Any
    ) -> tuple[RetainedCommitPlan | Exception, ...]:
        outcomes = original(receipts, **options)
        accepted.set()
        return outcomes

    monkeypatch.setattr(execution.tracker.committer, "accept_group", accept)
    with ThreadPoolExecutor() as pool:
        future = RunSteps().submit(execution, pool)
        try:
            assert accepted.wait(20)
            assert execution.handles[0].done()
            assert execution.handles[0].ownership_state() == OwnershipState.PENDING
            assert len(execution.reader.completed_plans()) == 1
            time.sleep(0.1)
            assert runner.packs == [(0,)]
            assert not future.done
        finally:
            runner.owner.state = closure
        final = future.result(timeout=30)
    assert execution.ownership_state() == closure
    if closure == OwnershipState.CLOSED:
        assert final.status == StepStatus.SUCCEEDED
        assert runner.packs == [(0,), (1,)]
        assert execution.cancel().status == CancellationStatus.REJECTED
    else:
        assert final.status == StepStatus.FAILED
        assert final.cancellation_status == CancellationStatus.UNKNOWN
        assert runner.packs == [(0,)]
        assert len(execution.handles) == 1
        assert execution.cancel().status == CancellationStatus.UNKNOWN
        assert not execution.results.outputs(execution.record.step_run_id)
        assert len(execution.reader.completed_plans()) == 1
        runner.owner.state = OwnershipState.CLOSED
        assert execution.ownership_state() == OwnershipState.UNKNOWN
        assert execution.cancel().status == CancellationStatus.UNKNOWN


class _CrashingRunner(_TransportRunner):
    """Report the first worker as crashed on its first unit; run every later pack."""

    def launch(
        self,
        assignments: Sequence[AdmittedAssignment],
        *,
        software: AssignmentSoftware,
        dispatch: AssignmentDispatch,
    ) -> tuple[NativeHandle, ...]:
        if self.packs:
            self.owner = _TransportOwner()
            self.owner.state = OwnershipState.CLOSED
            return super().launch(assignments, software=software, dispatch=dispatch)
        self.packs.append(tuple(range(len(assignments))))
        handles = tuple(
            _TransportHandle(unit.admission.attempt, Future(), self.owner)
            for unit in assignments
        )
        for index, handle in enumerate(handles):
            handle.future.set_exception(
                WorkerExitError("worker exited with code 7", started=index == 0)
            )
        return handles


def _start_with_a_crash(
    root: Path, pool: ThreadPoolExecutor
) -> tuple[CreatorStep, _CrashingRunner, StepFuture]:
    execution = _execution(
        root,
        PredictMeasure,
        {"structure": [structure(index) for index in range(3)]},
        batch=BatchStrategy(units_per_worker=3, max_workers=1),
    )
    assert isinstance(execution.runner, NativeRunner)
    runner = _CrashingRunner(execution.runner)
    execution.runner = runner
    future = RunSteps().submit(execution, pool)
    deadline = time.monotonic() + 15
    while len(execution.handles) != 3:
        assert time.monotonic() < deadline
        time.sleep(0.01)
    time.sleep(0.2)
    return execution, runner, future


@pytest.mark.parametrize("closure", [OwnershipState.CLOSED, OwnershipState.UNKNOWN])
def test_unstarted_units_run_again_only_after_their_worker_closed(
    tmp_path: Path, closure: OwnershipState
) -> None:
    with ThreadPoolExecutor() as pool:
        execution, runner, future = _start_with_a_crash(tmp_path, pool)
        crashed_owner = runner.owner
        try:
            assert runner.packs == [(0, 1, 2)]
            assert not future.done
        finally:
            crashed_owner.state = closure
        final = future.result(timeout=30)
    if closure == OwnershipState.CLOSED:
        assert runner.packs == [(0, 1, 2), (1, 2)]
        assert (final.status, final.succeeded_count) == (StepStatus.PARTIAL, 2)
        assert execution.ownership_state() == OwnershipState.CLOSED
    else:
        assert runner.packs == [(0, 1, 2)]
        assert (final.status, final.succeeded_count) == (StepStatus.FAILED, 0)
        assert final.cancellation_status == CancellationStatus.UNKNOWN


def test_cancelling_a_unit_whose_crashed_worker_is_closing_keeps_it_from_running(
    tmp_path: Path,
) -> None:
    with ThreadPoolExecutor() as pool:
        execution, runner, future = _start_with_a_crash(tmp_path, pool)
        attempt = execution.handles[1].attempt
        crashed_owner = runner.owner
        try:
            first = execution.cancel_unit(attempt).status
        finally:
            crashed_owner.state = OwnershipState.CLOSED
        assert first == CancellationStatus.REQUESTED
        assert execution.cancel_unit(attempt).status == CancellationStatus.CONFIRMED
        final = future.result(timeout=30)
    assert runner.packs == [(0, 1, 2), (2,)]
    assert (final.status, final.succeeded_count) == (StepStatus.PARTIAL, 1)
    fenced = runner.committer.journal.state(attempt.assignment)
    assert fenced is not None
    assert fenced.cancelled
    assert fenced.winner is None


def _seed_and_rerun(
    root: Path,
    pool: ThreadPoolExecutor,
    *,
    seeded: int,
    units: int,
    batch: BatchStrategy | None = None,
) -> CreatorStep:
    """Return a second step whose first ``seeded`` units have earlier results."""
    first = _execution(
        root,
        PredictMeasure,
        {"structure": [structure(index) for index in range(seeded)]},
        # Parallel in-process workers would share one command environment.
        batch=BatchStrategy(max_workers=1),
    )
    assert isinstance(first.runner, NativeRunner)
    seed = RunSteps().submit(first, pool).result(timeout=60)
    assert seed.status == StepStatus.SUCCEEDED, seed.error
    return _execution(
        root,
        PredictMeasure,
        {"structure": [structure(index) for index in range(units)]},
        step_number=1,
        runner=first.runner,
        batch=batch,
    )


def test_reuse_counts_add_up_when_cancelled_between_reuses(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with ThreadPoolExecutor() as pool:
        execution = _seed_and_rerun(
            tmp_path, pool, seeded=3, units=4, batch=BatchStrategy(max_workers=1)
        )
        journal = execution.tracker.committer.journal
        reuse = journal.reuse

        def reuse_then_cancel(*args: Any, **kwargs: Any) -> Any:
            recorded = reuse(*args, **kwargs)
            monkeypatch.setattr(journal, "reuse", reuse)
            pool.submit(execution.cancel)
            assert execution._stop.wait(10)
            return recorded

        monkeypatch.setattr(journal, "reuse", reuse_then_cancel)
        final = RunSteps().submit(execution, pool).result(timeout=60)
    assert final.status == StepStatus.CANCELLED, final.error
    counts = final.metadata["cache_reuse"]
    assert (counts["reused"], counts["stopped_before_reuse"]) == (1, 2)
    assert counts["no_match"] == 1


def test_reuse_counts_add_up_when_a_crashed_worker_requeues_units(
    tmp_path: Path,
) -> None:
    with ThreadPoolExecutor() as pool:
        execution = _seed_and_rerun(
            tmp_path,
            pool,
            seeded=2,
            units=5,
            batch=BatchStrategy(units_per_worker=3, max_workers=1),
        )
        assert isinstance(execution.runner, NativeRunner)
        runner = _CrashingRunner(execution.runner)
        execution.runner = runner
        future = RunSteps().submit(execution, pool)
        deadline = time.monotonic() + 15
        while len(execution.handles) != 3:
            assert time.monotonic() < deadline
            time.sleep(0.01)
        runner.owner.state = OwnershipState.CLOSED
        final = future.result(timeout=30)
    assert [len(pack) for pack in runner.packs] == [3, 2]
    assert (final.total_count, final.succeeded_count) == (5, 4), final.error
    counts = final.metadata["cache_reuse"]
    assert (counts["reused"], counts["no_match"]) == (2, 3)
    assert (
        sum(value for key, value in counts.items() if key != "recomputed_inputs") == 5
    )


def test_step_cancel_closes_shared_worker_after_all_unit_results(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    execution = _execution(
        tmp_path,
        PredictMeasure,
        {"structure": [structure(0), structure(1)]},
        batch=BatchStrategy(units_per_worker=2, max_workers=1),
    )
    assert isinstance(execution.runner, NativeRunner)
    runner = _TransportRunner(execution.runner)
    runner.owner.close_on_request = True
    execution.runner = runner
    independent = _TransportOwner()
    accepted = threading.Event()
    original = execution.tracker.committer.accept_group
    count = 0

    def accept(
        receipts: Sequence[SealedDelivery], **options: Any
    ) -> tuple[RetainedCommitPlan | Exception, ...]:
        nonlocal count
        outcomes = original(receipts, **options)
        count += len(receipts)
        if count == 2:
            accepted.set()
        return outcomes

    monkeypatch.setattr(execution.tracker.committer, "accept_group", accept)
    with ThreadPoolExecutor() as pool:
        future = RunSteps().submit(execution, pool)
        try:
            assert accepted.wait(20)
            assert all(handle.done() for handle in execution.handles)
            assert execution.worker_owners == (runner.owner,)
            assert execution.cancel().status == CancellationStatus.REQUESTED
            final = future.result(timeout=15)
        finally:
            runner.owner.state = OwnershipState.CLOSED
    assert final.status == StepStatus.CANCELLED
    assert final.cancellation_status == CancellationStatus.CONFIRMED
    assert execution.ownership_state() == OwnershipState.CLOSED
    assert runner.owner.requests
    assert not independent.requests
    assert independent.ownership_state() == OwnershipState.PENDING
    assert len(execution.reader.completed_plans()) == 2


def test_terminal_unknown_before_future_completion_still_retains_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    execution = _execution(tmp_path, PredictMeasure, {"structure": [structure(0)]})
    assert isinstance(execution.runner, NativeRunner)
    runner = _TransportRunner(execution.runner)
    execution.runner = runner
    persisted, release = threading.Event(), threading.Event()
    original_accept = execution.tracker.committer.accept_group
    original_publish = execution.results.publish_step_result

    def accept(
        receipts: Sequence[SealedDelivery], **options: Any
    ) -> tuple[RetainedCommitPlan | Exception, ...]:
        outcomes = original_accept(receipts, **options)
        runner.owner.state = OwnershipState.UNKNOWN
        return outcomes

    def finish(step_run_id: str, **kwargs: Any) -> StepResult:
        result = original_publish(step_run_id, **kwargs)
        persisted.set()
        assert release.wait(15)
        return result

    monkeypatch.setattr(execution.tracker.committer, "accept_group", accept)
    monkeypatch.setattr(execution.results, "publish_step_result", finish)
    with ThreadPoolExecutor() as pool:
        future = RunSteps().submit(execution, pool)
        try:
            assert persisted.wait(20)
            assert not future.done
            assert future.status == StepStatus.FAILED
            assert execution.cancel().status == CancellationStatus.UNKNOWN
            assert execution.worker_owners == (runner.owner,)
        finally:
            release.set()
        assert (
            future.result(timeout=15).cancellation_status == CancellationStatus.UNKNOWN
        )


def test_partial_assignment_cache_dispatches_only_misses(tmp_path: Path) -> None:
    first = _execution(tmp_path, PredictMeasure, {"structure": [structure(0)]})
    assert isinstance(first.runner, NativeRunner)
    with ThreadPoolExecutor() as pool:
        RunSteps().submit(first, pool).result()
        next_execution = _execution(
            tmp_path,
            PredictMeasure,
            {"structure": [structure(0), structure(5)]},
            step_number=1,
            runner=first.runner,
        )
        final = RunSteps().submit(next_execution, pool).result()
    assert final.status == StepStatus.SUCCEEDED
    assert final.total_count == 2
    assert final.disposition == StepDisposition.EXECUTED
    assert first.runner.packs == [(0,), (1,)]


class _FailingRunner(NativeRunner):
    def _invoke(
        self, assignment: AdmittedAssignment, dispatch: AssignmentDispatch
    ) -> SealedDelivery:
        if assignment.admission.attempt.assignment.unit_index == 1:
            message = "synthetic second-unit failure"
            raise AssignmentExecutionError(
                message, phase="execute", call_path=("second",)
            )
        return super()._invoke(assignment, dispatch)


@pytest.mark.parametrize(
    ("policy", "status"),
    [
        (FailurePolicy.CONTINUE, StepStatus.PARTIAL),
        (FailurePolicy.FAIL_FAST, StepStatus.FAILED),
    ],
)
def test_first_success_survives_second_failure_in_one_pack(
    tmp_path: Path, policy: FailurePolicy, status: StepStatus
) -> None:
    execution = _execution(
        tmp_path,
        PredictMeasure,
        {"structure": [structure(0), structure(1)]},
        batch=BatchStrategy(units_per_worker=2),
    )
    assert isinstance(execution.runner, NativeRunner)
    execution.runner = _FailingRunner(execution.runner.committer)
    execution.failure_policy = policy
    with ThreadPoolExecutor() as pool:
        final = RunSteps().submit(execution, pool).result()
    assert final.status == status
    assert "Call second [execute]" in (final.error or "")
    assert (final.total_count, final.succeeded_count, final.failed_count) == (2, 1, 1)
    if status == StepStatus.FAILED:
        assert not execution.results.outputs(execution.record.step_run_id)
        assert len(execution.reader.completed_plans()) == 1
        return
    outputs = next(
        role.occurrences
        for role in execution.results.outputs(execution.record.step_run_id)
        if role.role == "structure"
    )
    assert [coordinate(item.artifact) for item in outputs] == [1]


def test_step_completed_preserves_partial_before_per_unit_fallback(
    tmp_path: Path,
) -> None:
    inputs = {"structure": [structure(0), structure(1), structure(2)]}
    first = _execution(
        tmp_path, PredictMeasure, inputs, batch=BatchStrategy(units_per_worker=3)
    )
    assert isinstance(first.runner, NativeRunner)
    runner = _FailingRunner(first.runner.committer)
    first.runner = runner
    with ThreadPoolExecutor() as pool:
        partial = RunSteps().submit(first, pool).result()
        assert partial.status == StepStatus.PARTIAL
        reused = _execution(
            tmp_path, PredictMeasure, inputs, step_run_id="b" * 32, runner=runner
        )
        reused.cache_policy = CachePolicy.STEP_COMPLETED
        reused.failure_policy = FailurePolicy.FAIL_FAST
        cached = RunSteps().submit(reused, pool).result()
        assert cached.status == StepStatus.PARTIAL
        assert cached.disposition == StepDisposition.CACHE_HIT
        assert cached.error == partial.error
        assert (cached.total_count, cached.succeeded_count, cached.failed_count) == (
            3,
            2,
            1,
        )
        assert reused.results.outputs(cached.step_run_id) == first.results.outputs(
            partial.step_run_id
        )
        assert runner.packs == [(0, 1, 2)]
        retry = _execution(
            tmp_path, PredictMeasure, inputs, step_run_id="c" * 32, runner=runner
        )
        result = RunSteps().submit(retry, pool).result()
        assert result.status == StepStatus.PARTIAL
        assert result.disposition == StepDisposition.EXECUTED
        assert runner.packs == [(0, 1, 2), (1,)]


@pytest.mark.parametrize("change", ["failed_input", "order", "skip_cache"])
def test_whole_step_reuse_checks_failed_input_order_and_bypass(
    tmp_path: Path, change: str
) -> None:
    values = [structure(0), structure(1), structure(2)]
    first = _execution(
        tmp_path,
        PredictMeasure,
        {"structure": values},
        batch=BatchStrategy(units_per_worker=3),
    )
    assert isinstance(first.runner, NativeRunner)
    runner = _FailingRunner(first.runner.committer)
    first.runner = runner
    with ThreadPoolExecutor() as pool:
        assert RunSteps().submit(first, pool).result().status == StepStatus.PARTIAL
        current_values = (
            [values[0], structure(9), values[2]]
            if change == "failed_input"
            else values[::-1]
            if change == "order"
            else values
        )
        current = _execution(
            tmp_path,
            PredictMeasure,
            {"structure": current_values},
            step_run_id="b" * 32,
            runner=runner,
            batch=BatchStrategy(units_per_worker=3),
        )
        current.cache_policy = CachePolicy.STEP_COMPLETED
        current.skip_cache = change == "skip_cache"
        result = RunSteps().submit(current, pool).result()
        assert result.status == StepStatus.PARTIAL
        assert result.disposition == StepDisposition.EXECUTED
        assert runner.packs[-1] == ((0, 1, 2) if change == "skip_cache" else (1,))


class _CorruptTransportRunner(NativeRunner):
    failure_type: type[Exception] = ValueError

    def _invoke(
        self, assignment: AdmittedAssignment, dispatch: AssignmentDispatch
    ) -> SealedDelivery:
        if assignment.admission.attempt.assignment.unit_index == 1:
            message = "synthetic second-unit transport decode failure"
            raise self.failure_type(message)
        return super()._invoke(assignment, dispatch)


@pytest.mark.parametrize("failure_type", [ValueError, CancelledError])
def test_transport_failure_after_accepted_unit_is_infrastructure_failure(
    tmp_path: Path,
    failure_type: type[Exception],
) -> None:
    execution = _execution(
        tmp_path,
        PredictMeasure,
        {"structure": [structure(0), structure(1)]},
        batch=BatchStrategy(units_per_worker=2),
    )
    assert isinstance(execution.runner, NativeRunner)
    execution.runner = _CorruptTransportRunner(execution.runner.committer)
    execution.runner.failure_type = failure_type
    with ThreadPoolExecutor() as pool:
        final = RunSteps().submit(execution, pool).result()
    assert final.status == StepStatus.FAILED
    assert (final.total_count, final.succeeded_count, final.failed_count) == (2, 1, 1)
    assert "transport decode" in (final.error or "")
    assert not execution.results.outputs(execution.record.step_run_id)
    source = execution.reader.read(execution.handles[0].result())
    assert coordinate(source.output("structure")[0].artifact) == 1
    assert len(execution.reader.completed_plans()) == 1


class _FailingPreprocess(Transform):
    name = "controller_failing_preprocess"

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        if coordinate(inputs.input_artifacts["structure"][0]) == 1:
            message = "synthetic authored preprocess failure"
            raise ValueError(message)
        return super().preprocess(inputs)


def test_authored_preprocess_failure_is_a_scientific_unit_failure(
    tmp_path: Path,
) -> None:
    execution = _execution(
        tmp_path,
        _FailingPreprocess,
        {"structure": [structure(0), structure(1)]},
        batch=BatchStrategy(units_per_worker=2),
    )
    with ThreadPoolExecutor() as pool:
        final = RunSteps().submit(execution, pool).result()
    assert final.status == StepStatus.PARTIAL
    assert "Call <root> [preprocess]" in (final.error or "")
    assert (final.total_count, final.succeeded_count, final.failed_count) == (2, 1, 1)
    with pytest.raises(
        AssignmentExecutionError, match="authored preprocess"
    ) as captured:
        execution.handles[1].result()
    assert captured.value.phase == "preprocess"


class _DelayedDoneHandle:
    def __init__(self, handle: NativeHandle) -> None:
        self.handle = handle
        self.attempt = handle.attempt
        self.polls = 0
        self.reads = 0

    @property
    def worker_owner(self) -> WorkerOwner | None:
        return self.handle.worker_owner

    def result(self, timeout: float | None = None) -> SealedDelivery:
        self.reads += 1
        return self.handle.result(timeout)

    def delivery_diagnostics(self) -> object:
        return self.handle.delivery_diagnostics()

    def done(self) -> bool:
        self.polls += 1
        return self.polls > 1

    def cancel(self) -> CancellationAcknowledgement:
        return self.handle.cancel()

    def ownership_state(self) -> OwnershipState:
        return self.handle.ownership_state()


class _CompletedRunner:
    name = "completed-test"

    def __init__(self, delegate: NativeRunner) -> None:
        self.delegate = delegate
        self.handle: _DelayedDoneHandle | None = None

    def resolve(
        self,
        plan: CompiledPlan,
        runner_resources: RunnerResources,
        *,
        application_modules: tuple[str, ...] = (),
    ) -> AssignmentSoftware:
        return self.delegate.resolve(plan, runner_resources)

    def launch(
        self,
        assignments: Sequence[AdmittedAssignment],
        *,
        software: AssignmentSoftware,
        dispatch: AssignmentDispatch,
    ) -> tuple[AssignmentHandle, ...]:
        assert len(assignments) == 1
        future: Future[SealedDelivery] = Future()
        future.set_result(self.delegate._invoke(assignments[0], dispatch))
        self.handle = _DelayedDoneHandle(
            NativeHandle(assignments[0].admission.attempt, future)
        )
        return (self.handle,)


def test_handle_becoming_done_between_polls_is_collected(tmp_path: Path) -> None:
    execution = _execution(tmp_path, PredictMeasure, {"structure": [structure(0)]})
    assert isinstance(execution.runner, NativeRunner)
    runner = _CompletedRunner(execution.runner)
    execution.runner = runner
    with ThreadPoolExecutor() as pool:
        assert (
            RunSteps().submit(execution, pool).result().status == StepStatus.SUCCEEDED
        )
    assert runner.handle is not None
    assert runner.handle.reads == 1


def test_launch_error_without_cleanup_owner_keeps_ownership_unknown(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    execution = _execution(tmp_path, PredictMeasure, {"structure": [structure(0)]})

    def unacknowledged(
        assignments: Sequence[AdmittedAssignment],
        *,
        software: AssignmentSoftware,
        dispatch: AssignmentDispatch,
    ) -> tuple[AssignmentHandle, ...]:
        message = "Worker cleanup pending"
        raise AssignmentLaunchError(
            message,
            handles=(),
            cancellation=CancellationAcknowledgement(CancellationStatus.REQUESTED),
        )

    monkeypatch.setattr(execution.runner, "launch", unacknowledged)
    with ThreadPoolExecutor() as pool:
        result = RunSteps().submit(execution, pool).result(timeout=15)
    assert result.status == StepStatus.FAILED
    assert result.cancellation_status == CancellationStatus.UNKNOWN
    assert execution.ownership_state() == OwnershipState.UNKNOWN


def test_cancel_while_provider_is_returning_handles(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    execution = _execution(tmp_path, PredictMeasure, {"structure": [structure(0)]})
    entered, release = threading.Event(), threading.Event()
    launch = execution.runner.launch

    def delay_reply(
        assignments: Sequence[AdmittedAssignment],
        *,
        software: AssignmentSoftware,
        dispatch: AssignmentDispatch,
    ) -> tuple[AssignmentHandle, ...]:
        handles = launch(assignments, software=software, dispatch=dispatch)
        for handle in handles:
            handle.result(timeout=15)
        entered.set()
        assert release.wait(15)
        return handles

    monkeypatch.setattr(execution.runner, "launch", delay_reply)
    with ThreadPoolExecutor() as pool:
        future = RunSteps().submit(execution, pool)
        try:
            assert entered.wait(15)
            assert not execution.dispatched_attempts()
            assert execution.cancel().status == CancellationStatus.REQUESTED
            assert not execution._handles_settled()
        finally:
            release.set()
        result = future.result(timeout=15)
    assert result.status == StepStatus.CANCELLED
    assert (result.succeeded_count, result.failed_count) == (0, 0)
    assert execution.ownership_state() == OwnershipState.CLOSED
    assert not execution.results.outputs(result.step_run_id)


def test_cancel_pending_resolution_prevents_late_launch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    execution = _execution(tmp_path, PredictMeasure, {"structure": [structure(0)]})
    entered, release = threading.Event(), threading.Event()
    original = execution.runner.resolve

    def wait_for_release(*args, **kwargs) -> AssignmentSoftware:
        entered.set()
        assert release.wait(15)
        return original(*args, **kwargs)

    execution.runner.resolve = wait_for_release
    cancellations: list[CancellationStatus] = []
    record_cancellation = execution.results.record_cancellation

    def observe_cancellation(
        step_run_id: str, outcome: CancellationAcknowledgement
    ) -> StepState:
        cancellations.append(outcome.status)
        return record_cancellation(step_run_id, outcome)

    monkeypatch.setattr(execution.results, "record_cancellation", observe_cancellation)
    with ThreadPoolExecutor() as pool:
        future = RunSteps().submit(execution, pool)
        try:
            assert entered.wait(5)
            assert execution.cancel().status == CancellationStatus.REQUESTED
            assert execution.cancel().status == CancellationStatus.REQUESTED
            assert cancellations == [
                CancellationStatus.REQUESTED,
                CancellationStatus.REQUESTED,
            ]
        finally:
            release.set()
        final = future.result(timeout=15)
    assert final.status == StepStatus.CANCELLED
    assert final.cancellation_status == CancellationStatus.CONFIRMED
    assert final.error == "Step cancelled before its units were admitted"
    assert not execution.handles


def test_unknown_native_cancellation_retains_owner_and_rejects_late_seal(
    tmp_path: Path,
) -> None:
    execution = _execution(tmp_path, PredictMeasure, {"structure": [structure(0)]})
    assert isinstance(execution.runner, NativeRunner)
    runner = _GatedRunner(execution.runner, blocked_index=0)
    execution.runner = runner
    with ThreadPoolExecutor() as pool:
        future = RunSteps().submit(execution, pool)
        try:
            assert runner.entered.wait(15)
            assert execution.cancel().status == CancellationStatus.UNKNOWN
            final = future.result(timeout=15)
            assert final.status == StepStatus.FAILED
            assert final.cancellation_status == CancellationStatus.UNKNOWN
            assert not execution.results.outputs(execution.record.step_run_id)
            assert len(execution.handles) == 1
        finally:
            runner.release.set()
        receipt = execution.handles[0].result(timeout=15)
    with pytest.raises(StoreIntegrityError, match="ineligible"):
        execution.tracker.committer.accept(receipt)


class _PartialStartupRunner(_GatedRunner):
    def launch(
        self,
        assignments: Sequence[AdmittedAssignment],
        *,
        software: AssignmentSoftware,
        dispatch: AssignmentDispatch,
    ) -> tuple[NativeHandle, ...]:
        handles = super().launch(assignments[:1], software=software, dispatch=dispatch)
        assert self.entered.wait(10)
        message = "synthetic second-unit transport startup failure"
        raise AssignmentLaunchError(
            message,
            handles=handles,
            cancellation=CancellationAcknowledgement(CancellationStatus.UNKNOWN),
        )


def test_partial_startup_preserves_handle_and_fences_all_admitted_units(
    tmp_path: Path,
) -> None:
    execution = _execution(
        tmp_path,
        PredictMeasure,
        {"structure": [structure(0), structure(1)]},
        batch=BatchStrategy(units_per_worker=2),
    )
    assert isinstance(execution.runner, NativeRunner)
    runner = _PartialStartupRunner(execution.runner, blocked_index=0)
    execution.runner = runner
    with ThreadPoolExecutor() as pool:
        future = RunSteps().submit(execution, pool)
        try:
            final = future.result(timeout=20)
            assert final.status == StepStatus.FAILED
            assert final.cancellation_status == CancellationStatus.UNKNOWN
            assert final.total_count == 2
            assert len(execution.handles) == 1
            admission = execution.tracker.read_admission(execution.record.step_run_id)
            for reference in admission.assignments:
                state = execution.tracker.committer.journal.state(
                    reference.attempt.assignment
                )
                assert state is not None
                assert state.cancelled
        finally:
            runner.release.set()
        execution.handles[0].result(timeout=15)


@pytest.mark.parametrize("closure", [OwnershipState.CLOSED, OwnershipState.UNKNOWN])
def test_startup_error_retains_worker_without_unit_handles(
    tmp_path: Path, closure: OwnershipState
) -> None:
    execution = _execution(tmp_path, PredictMeasure, {"structure": [structure(0)]})
    assert isinstance(execution.runner, NativeRunner)
    owner = _TransportOwner()
    owner.close_on_request = closure == OwnershipState.CLOSED
    if closure == OwnershipState.UNKNOWN:
        owner.state = closure

    class StartupRunner(NativeRunner):
        def launch(
            self,
            assignments: Sequence[AdmittedAssignment],
            *,
            software: AssignmentSoftware,
            dispatch: AssignmentDispatch,
        ) -> tuple[NativeHandle, ...]:
            message = "Worker started before first unit submission failed"
            raise AssignmentLaunchError(
                message,
                handles=(),
                worker_owners=(owner,),
                cancellation=CancellationAcknowledgement(
                    CancellationStatus.UNKNOWN
                    if closure == OwnershipState.UNKNOWN
                    else CancellationStatus.REQUESTED
                ),
            )

    execution.runner = StartupRunner(execution.runner.committer)
    with ThreadPoolExecutor() as pool:
        final = RunSteps().submit(execution, pool).result()
    assert final.status == StepStatus.FAILED
    assert not execution.handles
    assert execution.worker_owners == (owner,)
    assert owner.requests
    assert execution.ownership_state() == closure
    assert execution.cancel().status == (
        CancellationStatus.UNKNOWN
        if closure == OwnershipState.UNKNOWN
        else CancellationStatus.REJECTED
    )


def test_pool_rejection_has_durable_pending_failure(tmp_path: Path) -> None:
    execution = _execution(tmp_path, PredictMeasure, {"structure": [structure(0)]})
    pool = ThreadPoolExecutor()
    pool.shutdown()
    final = RunSteps().submit(execution, pool).result()
    assert final.status == StepStatus.FAILED
    assert "shutdown" in (final.error or "")


@pytest.mark.parametrize("closure", list(OwnershipState))
def test_resolution_failure_retains_probe_until_cleanup_settles(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, closure: OwnershipState
) -> None:
    monkeypatch.setattr(_creator_step, "CLEANUP_SECONDS", 0.01)
    execution = _execution(tmp_path, PredictMeasure, {"structure": [structure(0)]})
    runner = execution.runner
    assert isinstance(runner, NativeRunner)
    owner = _TransportOwner()
    owner.state = closure

    def fail_resolution(
        plan: CompiledPlan,
        runner_resources: RunnerResources,
        *,
        application_modules: tuple[str, ...] = (),
    ) -> NativeSoftware:
        message = "Current software measurement failed"
        raise AssignmentLaunchError(
            message,
            handles=(),
            worker_owners=(owner,),
            cancellation=CancellationAcknowledgement(CancellationStatus.REQUESTED),
        )

    monkeypatch.setattr(runner, "resolve", fail_resolution)
    with ThreadPoolExecutor() as pool:
        result = RunSteps().submit(execution, pool).result()
    assert result.status == StepStatus.FAILED
    assert execution.worker_owners == (owner,)
    assert owner.requests
    assert len(set(owner.requests)) == 1
    assert not execution.handles
    assert not runner.packs
    assert not execution.tracker.committer.journal.all_states()
    with pytest.raises(StoreIntegrityError, match="no completed result membership"):
        execution.results.outputs(execution.record.step_run_id)
    unknown = closure != OwnershipState.CLOSED
    assert result.cancellation_status == (
        CancellationStatus.UNKNOWN if unknown else None
    )
    owner.state = OwnershipState.CLOSED
    assert execution.ownership_state() == (
        OwnershipState.UNKNOWN if unknown else OwnershipState.CLOSED
    )


def test_expired_pending_cancel_remains_unknown_without_late_launch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(_creator_step, "CLEANUP_SECONDS", 0.01)
    execution = _execution(tmp_path, PredictMeasure, {"structure": [structure(0)]})
    entered, release = threading.Event(), threading.Event()
    original = execution.runner.resolve

    def wait_for_release(*args, **kwargs) -> AssignmentSoftware:
        entered.set()
        assert release.wait(15)
        return original(*args, **kwargs)

    execution.runner.resolve = wait_for_release
    with ThreadPoolExecutor() as pool:
        future = RunSteps().submit(execution, pool)
        try:
            assert entered.wait(5)
            execution.cancel()
            time.sleep(0.02)
            assert execution.cancel().status == CancellationStatus.UNKNOWN
        finally:
            release.set()
        final = future.result(timeout=15)
    assert final.status == StepStatus.FAILED
    assert final.cancellation_status == CancellationStatus.UNKNOWN
    assert not execution.handles


def test_partial_cache_failure_fences_unselected_units(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = _execution(tmp_path, PredictMeasure, {"structure": [structure(0)]})
    assert isinstance(first.runner, NativeRunner)
    with ThreadPoolExecutor() as pool:
        RunSteps().submit(first, pool).result()
        execution = _execution(
            tmp_path,
            PredictMeasure,
            {"structure": [structure(0), structure(2)]},
            step_number=1,
            runner=first.runner,
        )

        record_reuse = execution._record_reuse_and_select_misses

        def record_then_fail(*args):
            record_reuse(*args)
            message = "synthetic cache read failure"
            raise RuntimeError(message)

        monkeypatch.setattr(
            execution, "_record_reuse_and_select_misses", record_then_fail
        )
        final = RunSteps().submit(execution, pool).result()
    assert final.status == StepStatus.FAILED
    assert (final.total_count, final.succeeded_count, final.failed_count) == (2, 1, 1)
    assert not execution.results.outputs(execution.record.step_run_id)
    assert not execution.handles
    admissions = execution.tracker.read_admission(
        execution.record.step_run_id
    ).assignments
    states = [
        execution.tracker.committer.journal.state(reference.attempt.assignment)
        for reference in admissions
    ]
    assert states[0] is not None
    assert states[0].reuse is not None
    assert states[1] is not None
    assert states[1].cancelled


class _ForeignStartupRunner(NativeRunner):
    def launch(
        self,
        assignments: Sequence[AdmittedAssignment],
        *,
        software: AssignmentSoftware,
        dispatch: AssignmentDispatch,
    ) -> tuple[NativeHandle, ...]:
        foreign = assignments[0].admission.attempt.model_copy(
            update={
                "assignment": AssignmentIdentity(step_run_id="f" * 32, unit_index=0)
            }
        )
        handle = NativeHandle(foreign, Future())
        message = "synthetic malformed provider ownership"
        raise AssignmentLaunchError(
            message,
            handles=(handle,),
            cancellation=CancellationAcknowledgement(CancellationStatus.CONFIRMED),
        )


def test_foreign_startup_handle_cannot_change_journal_authority(tmp_path: Path) -> None:
    execution = _execution(tmp_path, PredictMeasure, {"structure": [structure(0)]})
    assert isinstance(execution.runner, NativeRunner)
    execution.runner = _ForeignStartupRunner(execution.runner.committer)
    with ThreadPoolExecutor() as pool:
        future = RunSteps().submit(execution, pool)
        final = future.result()
    assert future.dispatched_attempts() == ()
    assert final.status == StepStatus.FAILED
    assert "foreign" in (final.error or "")
    assert len(execution.handles) == 1
    assert execution.handles[0].done()
    assert (
        execution.tracker.committer.journal.state(
            execution.handles[0].attempt.assignment
        )
        is None
    )


def test_cancel_between_dispatch_completion_and_claim_wins(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    execution = _execution(tmp_path, PredictMeasure, {"structure": [structure(0)]})
    committer = execution.tracker.committer
    original = committer.accept_group

    def cancel_before_claim(
        receipts: Sequence[SealedDelivery], **options: Any
    ) -> tuple[RetainedCommitPlan | Exception, ...]:
        execution.cancel()
        return original(receipts, **options)

    monkeypatch.setattr(committer, "accept_group", cancel_before_claim)
    with ThreadPoolExecutor() as pool:
        final = RunSteps().submit(execution, pool).result()
    assert final.status == StepStatus.CANCELLED
    assert final.cancellation_status == CancellationStatus.CONFIRMED
    assert not execution.results.outputs(execution.record.step_run_id)
    state = committer.journal.state(execution.handles[0].attempt.assignment)
    assert state is not None
    assert state.winner is None
    assert state.cancelled


def test_partial_admission_failure_admits_no_unit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    execution = _execution(
        tmp_path, PredictMeasure, {"structure": [structure(0), structure(1)]}
    )
    original = _creator_step._publish_assignment

    def fail_second(
        prepared: UnitInputs,
        plan: CompiledPlan,
        record: StepStartRecord,
        software: AssignmentSoftware,
        committer: RetainedCommitter,
        verify_producer: ProducerVerifier,
    ) -> AdmissionReference:
        if prepared.assignment.unit_index == 1:
            message = "synthetic input publication failure"
            raise RuntimeError(message)
        return original(prepared, plan, record, software, committer, verify_producer)

    monkeypatch.setattr(_creator_step, "_publish_assignment", fail_second)
    with ThreadPoolExecutor() as pool:
        final = RunSteps().submit(execution, pool).result()
    assert final.status == StepStatus.FAILED
    assert final.total_count == 0
    assert not execution.tracker.committer.journal.all_states()
    assert not execution.handles


def _registered(plan: CompiledPlan) -> dict[tuple[str, str], Definition]:
    identity = plan.recipe.definition
    definitions: dict[tuple[str, str], Definition] = {
        (identity.module, identity.qualname): plan.definition
    }
    for call in plan.calls:
        definitions.update(_registered(call.plan))
    return definitions


def test_replay_does_not_ask_for_public_variables(tmp_path: Path) -> None:
    first = _execution(
        tmp_path,
        PredictMeasure,
        {"structure": [structure(0)]},
        runtime_env=RUNTIME_ENV,
        public_runtime_env=PUBLIC_RUNTIME_ENV,
    )
    with ThreadPoolExecutor() as pool:
        RunSteps().submit(first, pool).result()
    replacements = {"API_KEY": RUNTIME_ENV["API_KEY"]}
    replay = prepare_retained_replay(
        first.tracker.committer,
        first.handles[0].result().delivery.delivery_id,
        registered_definitions=_registered(first.source.compile()),
        runtime_replacements=replacements,
    )
    assert replay.runtime_env == replacements


def test_diagnostic_replay_dispatches_frozen_inputs_without_cache_reuse(
    tmp_path: Path,
) -> None:
    first = _execution(tmp_path, Iterate, {"structure": [structure(0)]})
    assert isinstance(first.runner, NativeRunner)
    with ThreadPoolExecutor() as pool:
        RunSteps().submit(first, pool).result()
        source = first.handles[0].result()
        original_state = first.tracker.current_state(first.record.step_run_id)
        original_states = first.tracker.load_current_states(
            original_state.pipeline_run_id
        )
        original_outputs = first.results.outputs(first.record.step_run_id)
        from artisan.execution.recording.retained_replay import (
            record_replay_configuration,
        )

        record_replay_configuration(
            source,
            {},
            admission=first.reader.completed_plans()[0].admission,
            delta_root=first.tracker.committer.delta_root,
            fs=first.tracker.committer.fs,
        )
        replay = prepare_retained_replay(
            first.tracker.committer,
            source.delivery.delivery_id,
            registered_definitions=_registered(first.source.compile()),
            runtime_replacements={},
        )
        diagnostic = CreatorStep.from_replay(
            replay,
            committer=first.tracker.committer,
            runner=first.runner,
            dispatch=first.dispatch,
        )
        final = RunSteps().submit(diagnostic, pool).result()
    assert final.status == StepStatus.SUCCEEDED
    assert final.disposition == StepDisposition.EXECUTED
    assert (
        first.tracker.load_current_states(original_state.pipeline_run_id)
        == original_states
    )
    assert first.results.outputs(first.record.step_run_id) == original_outputs
    assert (
        diagnostic.tracker.current_state(replay.identity.step_run_id).pipeline_run_id
        != original_state.pipeline_run_id
    )
    assert len(diagnostic.handles) == 1
    receipt = diagnostic.handles[0].result()
    assert receipt.delivery.attempt.assignment == replay.identity
    assert (
        receipt.delivery.attempt.replay_of_execution_run_id
        == source.delivery.delivery_id
    )
    assert receipt.delivery.delivery_id != source.delivery.delivery_id
    assert len(first.reader.completed_plans()) == 1
    assert len(first.reader.completed_plans(ordinary=False)) == 2


def test_software_resolution_failure_precedes_available_cache_hit(
    tmp_path: Path,
) -> None:
    first = _execution(tmp_path, PredictMeasure, {"structure": [structure(0)]})
    assert isinstance(first.runner, NativeRunner)
    with ThreadPoolExecutor() as pool:
        RunSteps().submit(first, pool).result()
        next_execution = _execution(
            tmp_path,
            PredictMeasure,
            {"structure": [structure(0)]},
            step_number=1,
            runner=first.runner,
        )

        class MissingSoftware(NativeRunner):
            def resolve(
                self,
                plan: CompiledPlan,
                runner_resources: RunnerResources,
                *,
                application_modules: tuple[str, ...] = (),
            ) -> AssignmentSoftware:
                assert (
                    next_execution.tracker.current_state(
                        next_execution.record.step_run_id
                    ).status
                    == StepStatus.PENDING
                )
                message = "selected software is unavailable"
                raise ValueError(message)

        next_execution.runner = MissingSoftware(first.runner.committer)
        final = RunSteps().submit(next_execution, pool).result()
    assert final.status == StepStatus.FAILED
    assert final.error == "selected software is unavailable"
    assert final.total_count == 0
    assert not next_execution.handles


def test_controller_error_keeps_public_variables_readable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(*_args: object, **_kwargs: object) -> None:
        raise ValueError(MESSAGE)

    monkeypatch.setattr(NativeRunner, "resolve", fail)
    execution = _execution(
        tmp_path,
        PredictMeasure,
        {"structure": [structure(0)]},
        runtime_env=RUNTIME_ENV,
        public_runtime_env=PUBLIC_RUNTIME_ENV,
    )
    with ThreadPoolExecutor() as pool:
        result = RunSteps().submit(execution, pool).result()
    assert result.error == REDACTED_MESSAGE


class _AdmittedFailureSoftware(NativeSoftware):
    def verify(self, plan: CompiledPlan) -> None:
        plan.instantiate()

    def create_adapter(
        self,
        assignment: Assignment,
        *,
        working_root: Path,
        runtime_env: Mapping[str, str],
        public_runtime_env: tuple[str, ...] = (),
    ) -> ExecuteAdapter:
        from artisan.execution.compute.local import LocalExecuteRouter

        return lambda _operation, _path: LocalExecuteRouter()


class _AdmittedFailureRunner(NativeRunner):
    def _invoke(
        self, assignment: AdmittedAssignment, dispatch: AssignmentDispatch
    ) -> SealedDelivery:
        from typing import cast

        from artisan.execution.admitted_worker import execute_staged_assignment
        from artisan.execution.assignment import PreparedAssignmentSoftware
        from artisan.execution.assignment_reply import AssignmentReply
        from artisan.execution.assignment_transport import WorkerExecutionContext

        try:
            return execute_staged_assignment(
                assignment,
                cast(PreparedAssignmentSoftware, _AdmittedFailureSoftware()),
                WorkerExecutionContext.from_dispatch(assignment, dispatch),
                working_root=dispatch.working_root,
            )
        except AssignmentExecutionError as error:
            encoded = AssignmentReply.failed(
                assignment.attempt, error
            ).model_dump_json()
            return AssignmentReply.model_validate_json(encoded).result(
                assignment.attempt
            )


def test_real_closed_authored_failure_selects_source_without_optional_diagnostics(
    tmp_path: Path,
) -> None:
    from artisan.storage.core.execution_source import (
        FailedScientificExecutionSource,
        read_execution_source,
    )

    execution = _execution(tmp_path, _FailingPreprocess, {"structure": [structure(1)]})
    execution.runner = _AdmittedFailureRunner(execution.tracker.committer)
    with ThreadPoolExecutor() as pool:
        assert RunSteps().submit(execution, pool).result().status == StepStatus.FAILED
    with pytest.raises(AssignmentExecutionError) as observed:
        execution.handles[0].result()
    delivery = observed.value.delivery
    assert delivery is not None
    committer = execution.tracker.committer
    diagnostics = f"{committer.delta_root}/_artisan/diagnostics"
    assert committer.fs.exists(diagnostics)
    committer.fs.rm(diagnostics, recursive=True)
    source = read_execution_source(committer, delivery.delivery_id)
    assert isinstance(source, FailedScientificExecutionSource)
    assert source.unit.failed_delivery == delivery
    assert source.admission.recipe == execution.source.compile().recipe
    assert not source.plan.selected_receipts


class _IdentifiedFailureRunner(NativeRunner):
    def __init__(self, committer: RetainedCommitter) -> None:
        super().__init__(committer)
        self.owners: list[_TransportOwner] = []
        self.deliveries: list[DeliveryIdentity] = []
        self.foreign = False

    def launch(
        self,
        assignments: Sequence[AdmittedAssignment],
        *,
        software: AssignmentSoftware,
        dispatch: AssignmentDispatch,
    ) -> tuple[NativeHandle, ...]:
        from artisan.schemas.execution.assignment import DeliveryIdentity

        handles = []
        for assignment in assignments:
            attempt = assignment.attempt
            delivery = DeliveryIdentity.new(
                attempt.model_copy(update={"attempt": 9}) if self.foreign else attempt
            )
            self.deliveries.append(delivery)
            owner = _TransportOwner()
            self.owners.append(owner)
            future: Future[SealedDelivery] = Future()
            future.set_exception(
                AssignmentExecutionError(
                    "authored failure", phase="preprocess", delivery=delivery
                )
            )
            handles.append(_TransportHandle(attempt, future, owner))
        return tuple(handles)


@pytest.mark.parametrize("closure", [OwnershipState.CLOSED, OwnershipState.UNKNOWN])
def test_failed_source_waits_for_exact_shared_worker_closure(
    tmp_path: Path, closure: OwnershipState
) -> None:
    from artisan.storage.core.execution_source import read_execution_source

    execution = _execution(tmp_path, PredictMeasure, {"structure": [structure(0)]})
    runner = _IdentifiedFailureRunner(execution.tracker.committer)
    execution.runner = runner
    with ThreadPoolExecutor() as pool:
        future = RunSteps().submit(execution, pool)
        deadline = time.monotonic() + 20
        while not execution._observed_failures and time.monotonic() < deadline:
            time.sleep(0.01)
        try:
            assert execution._observed_failures
            assert not future.done
            assert (
                read_execution_source(
                    runner.committer, runner.deliveries[0].delivery_id
                )
                is None
            )
        finally:
            runner.owners[0].state = closure
        final = future.result(timeout=30)
    assert final.status == StepStatus.FAILED
    assert (
        read_execution_source(runner.committer, runner.deliveries[0].delivery_id)
        is not None
    ) == (closure == OwnershipState.CLOSED)


def test_unrelated_unknown_owner_does_not_erase_independent_closed_failed_source(
    tmp_path: Path,
) -> None:
    from artisan.storage.core.execution_source import read_execution_source

    execution = _execution(
        tmp_path,
        PredictMeasure,
        {"structure": [structure(0), structure(1)]},
        batch=BatchStrategy(units_per_worker=1, max_workers=2),
    )
    runner = _IdentifiedFailureRunner(execution.tracker.committer)
    execution.runner = runner
    with ThreadPoolExecutor() as pool:
        future = RunSteps().submit(execution, pool)
        deadline = time.monotonic() + 20
        while len(execution._observed_failures) < 2 and time.monotonic() < deadline:
            time.sleep(0.01)
        assert len(runner.owners) == 2
        runner.owners[0].state = OwnershipState.CLOSED
        runner.owners[1].state = OwnershipState.UNKNOWN
        final = future.result(timeout=30)
    assert final.cancellation_status == CancellationStatus.UNKNOWN
    assert (
        read_execution_source(runner.committer, runner.deliveries[0].delivery_id)
        is not None
    )
    assert (
        read_execution_source(runner.committer, runner.deliveries[1].delivery_id)
        is None
    )


def test_foreign_failed_delivery_cannot_be_selected_as_source(tmp_path: Path) -> None:
    from artisan.storage.core.execution_source import read_execution_source

    execution = _execution(tmp_path, PredictMeasure, {"structure": [structure(0)]})
    runner = _IdentifiedFailureRunner(execution.tracker.committer)
    runner.foreign = True
    execution.runner = runner
    with ThreadPoolExecutor() as pool:
        future = RunSteps().submit(execution, pool)
        deadline = time.monotonic() + 20
        while not runner.owners and time.monotonic() < deadline:
            time.sleep(0.01)
        runner.owners[0].state = OwnershipState.CLOSED
        final = future.result(timeout=30)
    assert final.status == StepStatus.FAILED
    assert "another assignment attempt" in (final.error or "")
    assert (
        read_execution_source(runner.committer, runner.deliveries[0].delivery_id)
        is None
    )


@pytest.mark.parametrize("raises", [False, True])
def test_final_failure_ownership_reread_persists_unknown_before_terminal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, raises: bool
) -> None:
    from artisan.storage.core.execution_source import read_execution_source

    execution = _execution(tmp_path, PredictMeasure, {"structure": [structure(0)]})
    runner = _IdentifiedFailureRunner(execution.tracker.committer)
    execution.runner = runner
    original = execution._dispatch_and_collect

    def dispatch(
        assignments: Sequence[AdmittedAssignment], software: AssignmentSoftware
    ) -> tuple[dict[int, StepUnitFailure], str | None]:
        failures = original(assignments, software)
        if raises:

            def unavailable() -> OwnershipState:
                message = "owner observation unavailable"
                raise OSError(message)

            monkeypatch.setattr(runner.owners[0], "ownership_state", unavailable)
        else:
            runner.owners[0].state = OwnershipState.UNKNOWN
        return failures

    monkeypatch.setattr(execution, "_dispatch_and_collect", dispatch)
    with ThreadPoolExecutor() as pool:
        future = RunSteps().submit(execution, pool)
        deadline = time.monotonic() + 20
        while not execution._observed_failures and time.monotonic() < deadline:
            time.sleep(0.01)
        runner.owners[0].state = OwnershipState.CLOSED
        final = future.result(timeout=30)
    assert final.cancellation_status == CancellationStatus.UNKNOWN
    assert execution.ownership_state() == OwnershipState.UNKNOWN
    assert (
        read_execution_source(runner.committer, runner.deliveries[0].delivery_id)
        is None
    )


class _IsolatedInfraRunner(NativeRunner):
    """Simulate per-pack async owners with configurable unit outcomes."""

    def __init__(
        self,
        committer: RetainedCommitter,
        *,
        infra_fail_units: set[int],
        science_fail_units: set[int] | tuple[int, ...] = (),
        unsolicited_cancel_units: set[int] | tuple[int, ...] = (),
        gated_units: set[int] | tuple[int, ...] = (),
        delay_close_units: set[int] | tuple[int, ...] = (),
        unknown_on_close_units: set[int] | tuple[int, ...] = (),
    ) -> None:
        super().__init__(committer)
        self.infra_fail_units = set(infra_fail_units)
        self.science_fail_units = set(science_fail_units)
        self.unsolicited_cancel_units = set(unsolicited_cancel_units)
        self.gated_units = set(gated_units)
        self.delay_close_units = set(delay_close_units)
        self.unknown_on_close_units = set(unknown_on_close_units)
        self.owners_by_pack: dict[tuple[int, ...], _TransportOwner] = {}
        self.science_deliveries: dict[int, DeliveryIdentity] = {}
        self.gated_entered = {idx: threading.Event() for idx in self.gated_units}
        self.release_gated = threading.Event()
        self.release_delayed_close = threading.Event()
        self.infra_done = threading.Event()
        self._invoke_lock = threading.Lock()
        self._threads: list[threading.Thread] = []

    def launch(
        self,
        assignments: Sequence[AdmittedAssignment],
        *,
        software: AssignmentSoftware,
        dispatch: AssignmentDispatch,
    ) -> tuple[AssignmentHandle, ...]:
        del software
        pack_indices = tuple(
            item.admission.attempt.assignment.unit_index for item in assignments
        )
        self.packs.append(pack_indices)
        owner = _TransportOwner()
        self.owners_by_pack[pack_indices] = owner
        futures: list[Future[SealedDelivery]] = [Future() for _ in assignments]
        handles = tuple(
            _TransportHandle(item.admission.attempt, fut, owner)
            for item, fut in zip(assignments, futures, strict=True)
        )

        def _run_pack() -> None:
            aborted = False
            for item, fut in zip(assignments, futures, strict=True):
                if not fut.set_running_or_notify_cancel():
                    continue
                idx = item.admission.attempt.assignment.unit_index
                if aborted:
                    fut.set_exception(CancelledError())
                    continue
                if idx in self.gated_units:
                    self.gated_entered[idx].set()
                    assert self.release_gated.wait(15)
                if idx in self.infra_fail_units:
                    fut.set_exception(
                        AssignmentInfrastructureError(
                            f"Output upload failed on unit {idx}"
                        )
                    )
                    self.infra_done.set()
                    aborted = True
                    continue
                if idx in self.science_fail_units:
                    delivery = DeliveryIdentity.new(item.admission.attempt)
                    self.science_deliveries[idx] = delivery
                    fut.set_exception(
                        AssignmentExecutionError(
                            f"authored failure on unit {idx}",
                            phase="execute",
                            delivery=delivery,
                        )
                    )
                    continue
                if idx in self.unsolicited_cancel_units:
                    fut.set_exception(CancelledError())
                    aborted = True
                    continue
                try:
                    with self._invoke_lock:
                        result = self._invoke(item, dispatch)
                    fut.set_result(result)
                except BaseException as exc:
                    fut.set_exception(exc)
                    aborted = True
            if any(idx in self.delay_close_units for idx in pack_indices):
                assert self.release_delayed_close.wait(15)
            if any(idx in self.unknown_on_close_units for idx in pack_indices):
                owner.state = OwnershipState.UNKNOWN
            else:
                owner.state = OwnershipState.CLOSED

        thread = threading.Thread(target=_run_pack, daemon=True)
        self._threads.append(thread)
        thread.start()
        return handles


def test_continue_isolates_closed_infrastructure_failure_and_caches_siblings_single_unit_packs(
    tmp_path: Path,
) -> None:
    inputs = {"structure": [structure(index) for index in range(4)]}
    execution = _execution(
        tmp_path,
        PredictMeasure,
        inputs,
        batch=BatchStrategy(units_per_worker=1, max_workers=3),
    )
    execution.failure_policy = FailurePolicy.CONTINUE
    runner = _IsolatedInfraRunner(
        execution.tracker.committer,
        infra_fail_units={1},
        gated_units={0, 2},
        delay_close_units={1},
    )
    execution.runner = runner
    with ThreadPoolExecutor() as pool:
        step = RunSteps().submit(execution, pool)
        try:
            assert runner.gated_entered[0].wait(10)
            assert runner.gated_entered[2].wait(10)
            assert runner.infra_done.wait(10)
            # Let controller observe failed unit 1 while pack (1,) is still PENDING.
            time.sleep(0.1)
            assert runner.owners_by_pack[(0,)].requests == []
            assert runner.owners_by_pack[(2,)].requests == []
            assert (3,) not in runner.packs
        finally:
            runner.release_delayed_close.set()
            runner.release_gated.set()
        final = step.result(timeout=30)

    assert final.status == StepStatus.FAILED
    assert final.cancellation_status is None
    assert execution.ownership_state() == OwnershipState.CLOSED
    assert (final.total_count, final.succeeded_count, final.failed_count) == (4, 2, 2)
    assert "Output upload failed on unit 1" in (final.error or "")
    assert not execution.results.outputs(execution.record.step_run_id)
    assert runner.owners_by_pack[(0,)].requests == []
    assert runner.owners_by_pack[(2,)].requests == []
    assert runner.packs == [(0,), (1,), (2,)]

    # Follow-up step reuses both accepted sibling units (0 and 2) from unit cache.
    retry_runner = NativeRunner(execution.tracker.committer)
    retry = _execution(
        tmp_path,
        PredictMeasure,
        inputs,
        step_run_id="c" * 32,
        runner=retry_runner,
        batch=BatchStrategy(units_per_worker=1, max_workers=1),
    )
    with ThreadPoolExecutor() as pool:
        retried = RunSteps().submit(retry, pool).result(timeout=30)
    assert retried.status == StepStatus.SUCCEEDED
    assert retry_runner.packs == [(1,), (3,)]


def test_continue_isolates_packed_infrastructure_failure_absorbing_trailing_cancelled_units(
    tmp_path: Path,
) -> None:
    inputs = {"structure": [structure(index) for index in range(4)]}
    execution = _execution(
        tmp_path,
        PredictMeasure,
        inputs,
        batch=BatchStrategy(units_per_worker=2, max_workers=2),
    )
    execution.failure_policy = FailurePolicy.CONTINUE
    runner = _IsolatedInfraRunner(
        execution.tracker.committer,
        infra_fail_units={0},
        gated_units={2},
    )
    execution.runner = runner
    with ThreadPoolExecutor() as pool:
        step = RunSteps().submit(execution, pool)
        try:
            assert runner.gated_entered[2].wait(10)
            assert runner.infra_done.wait(10)
            time.sleep(0.1)
            assert runner.owners_by_pack[(2, 3)].requests == []
        finally:
            runner.release_gated.set()
        final = step.result(timeout=30)

    assert final.status == StepStatus.FAILED
    assert final.cancellation_status is None
    assert execution.ownership_state() == OwnershipState.CLOSED
    assert (final.total_count, final.succeeded_count, final.failed_count) == (4, 2, 2)
    assert "Output upload failed on unit 0" in (final.error or "")
    assert runner.owners_by_pack[(2, 3)].requests == []

    # Follow-up step reuses accepted sibling pack (2, 3) and dispatches only (0, 1).
    retry_runner = NativeRunner(execution.tracker.committer)
    retry = _execution(
        tmp_path,
        PredictMeasure,
        inputs,
        step_run_id="d" * 32,
        runner=retry_runner,
        batch=BatchStrategy(units_per_worker=2, max_workers=2),
    )
    with ThreadPoolExecutor() as pool:
        retried = RunSteps().submit(retry, pool).result(timeout=30)
    assert retried.status == StepStatus.SUCCEEDED
    assert retry_runner.packs == [(0, 1)]


def test_fail_fast_infrastructure_failure_still_cancels_active_siblings(
    tmp_path: Path,
) -> None:
    inputs = {"structure": [structure(0), structure(1)]}
    execution = _execution(
        tmp_path,
        PredictMeasure,
        inputs,
        batch=BatchStrategy(units_per_worker=1, max_workers=2),
    )
    execution.failure_policy = FailurePolicy.FAIL_FAST
    runner = _IsolatedInfraRunner(
        execution.tracker.committer,
        infra_fail_units={0},
        gated_units={1},
    )
    execution.runner = runner
    with ThreadPoolExecutor() as pool:
        step = RunSteps().submit(execution, pool)
        try:
            assert runner.gated_entered[1].wait(10)
            assert runner.infra_done.wait(10)
            deadline = time.monotonic() + 5
            while (
                not runner.owners_by_pack[(1,)].requests and time.monotonic() < deadline
            ):
                time.sleep(0.01)
            assert runner.owners_by_pack[(1,)].requests
        finally:
            runner.release_gated.set()
        final = step.result(timeout=30)

    assert final.status == StepStatus.FAILED
    assert runner.owners_by_pack[(1,)].requests
    for thread in runner._threads:
        thread.join(timeout=5)


def test_continue_infrastructure_failure_still_marks_unknown_if_sibling_turns_unknown(
    tmp_path: Path,
) -> None:
    inputs = {"structure": [structure(0), structure(1)]}
    execution = _execution(
        tmp_path,
        PredictMeasure,
        inputs,
        batch=BatchStrategy(units_per_worker=1, max_workers=2),
    )
    execution.failure_policy = FailurePolicy.CONTINUE
    runner = _IsolatedInfraRunner(
        execution.tracker.committer,
        infra_fail_units={0},
        gated_units={1},
        unknown_on_close_units={1},
    )
    execution.runner = runner
    with ThreadPoolExecutor() as pool:
        step = RunSteps().submit(execution, pool)
        try:
            assert runner.gated_entered[1].wait(10)
            assert runner.infra_done.wait(10)
        finally:
            runner.release_gated.set()
        final = step.result(timeout=30)

    assert final.status == StepStatus.FAILED
    assert final.cancellation_status == CancellationStatus.UNKNOWN
    assert execution.ownership_state() == OwnershipState.UNKNOWN


def test_continue_does_not_swallow_unsolicited_cancel_from_unrelated_sibling_pack(
    tmp_path: Path,
) -> None:
    inputs = {"structure": [structure(0), structure(1), structure(2)]}
    execution = _execution(
        tmp_path,
        PredictMeasure,
        inputs,
        batch=BatchStrategy(units_per_worker=1, max_workers=3),
    )
    execution.failure_policy = FailurePolicy.CONTINUE
    unit_2_release = threading.Event()

    class _SplitGateRunner(_IsolatedInfraRunner):
        def _invoke(
            self, assignment: AdmittedAssignment, dispatch: AssignmentDispatch
        ) -> SealedDelivery:
            if assignment.admission.attempt.assignment.unit_index == 2:
                assert unit_2_release.wait(15)
            return super()._invoke(assignment, dispatch)

    runner = _SplitGateRunner(
        execution.tracker.committer,
        infra_fail_units={0},
        unsolicited_cancel_units={1},
        gated_units={1, 2},
    )
    execution.runner = runner
    with ThreadPoolExecutor() as pool:
        step = RunSteps().submit(execution, pool)
        try:
            assert runner.gated_entered[1].wait(10)
            assert runner.gated_entered[2].wait(10)
            assert runner.infra_done.wait(10)
            time.sleep(0.1)
            # Pack (0,) failure alone must not cancel active siblings.
            assert runner.owners_by_pack[(2,)].requests == []
            # Release gate so unit 1 raises unsolicited CancelledError while unit 2
            # stays blocked inside _invoke.
            runner.release_gated.set()
            deadline = time.monotonic() + 5
            while (
                not runner.owners_by_pack[(2,)].requests and time.monotonic() < deadline
            ):
                time.sleep(0.01)
            assert runner.owners_by_pack[(2,)].requests
        finally:
            runner.release_gated.set()
            unit_2_release.set()
        final = step.result(timeout=30)

    assert final.status == StepStatus.FAILED
    for thread in runner._threads:
        thread.join(timeout=5)


def test_continue_mixed_infrastructure_and_scientific_failure_retains_failed_delivery(
    tmp_path: Path,
) -> None:
    inputs = {"structure": [structure(0), structure(1), structure(2)]}
    execution = _execution(
        tmp_path,
        PredictMeasure,
        inputs,
        batch=BatchStrategy(units_per_worker=1, max_workers=3),
    )
    execution.failure_policy = FailurePolicy.CONTINUE
    runner = _IsolatedInfraRunner(
        execution.tracker.committer,
        infra_fail_units={0},
        science_fail_units={1},
        gated_units={1, 2},
    )
    execution.runner = runner
    with ThreadPoolExecutor() as pool:
        step = RunSteps().submit(execution, pool)
        try:
            assert runner.gated_entered[1].wait(10)
            assert runner.gated_entered[2].wait(10)
            assert runner.infra_done.wait(10)
            time.sleep(0.05)
        finally:
            runner.release_gated.set()
        final = step.result(timeout=30)

    assert final.status == StepStatus.FAILED
    assert final.cancellation_status is None
    assert execution.ownership_state() == OwnershipState.CLOSED
    assert (final.total_count, final.succeeded_count, final.failed_count) == (3, 1, 2)
    assert "Output upload failed on unit 0" in (final.error or "")

    plan = execution.results._read_plan(execution.record.step_run_id)
    assert plan is not None
    by_index = {
        unit.admission.attempt.assignment.unit_index: unit
        for unit in plan.selection.units
    }
    assert by_index[0].failed_delivery is None
    assert by_index[1].failed_delivery == runner.science_deliveries[1]
    assert by_index[2].receipt is not None
    for thread in runner._threads:
        thread.join(timeout=5)


def _count_calls(
    monkeypatch: pytest.MonkeyPatch, owner: object, *names: str
) -> Counter[str]:
    """Count calls to existing methods without changing what they do."""
    counts: Counter[str] = Counter()

    def count(name: str) -> None:
        original = getattr(owner, name)

        def counted(*args: Any, **kwargs: Any) -> Any:
            counts[name] += 1
            return original(*args, **kwargs)

        monkeypatch.setattr(owner, name, counted)

    for name in names:
        count(name)
    return counts


def _launch_until_finished(
    monkeypatch: pytest.MonkeyPatch, execution: CreatorStep
) -> None:
    """Return a worker's units only once all have finished, so they form one pass."""
    launch = execution.runner.launch

    def launch_and_wait(*args: Any, **kwargs: Any) -> tuple[AssignmentHandle, ...]:
        handles = launch(*args, **kwargs)
        deadline = time.monotonic() + 60
        while not all(handle.done() for handle in handles):
            assert time.monotonic() < deadline
            time.sleep(0.01)
        return handles

    monkeypatch.setattr(execution.runner, "launch", launch_and_wait)


def _delta_commits(execution: CreatorStep) -> int:
    store = Path(execution.tracker.committer.delta_root)
    return sum(1 for _ in store.rglob("_delta_log/*.json"))


def _commits_of_step(root: Path, monkeypatch: pytest.MonkeyPatch, *, units: int) -> int:
    execution = _execution(
        root,
        PredictMeasure,
        {"structure": [structure(index) for index in range(units)]},
        batch=BatchStrategy(units_per_worker=units),
    )
    _launch_until_finished(monkeypatch, execution)
    before = _delta_commits(execution)
    with ThreadPoolExecutor() as pool:
        result = RunSteps().submit(execution, pool).result(timeout=120)
    assert result.status == StepStatus.SUCCEEDED, result.error
    assert result.succeeded_count == units
    return _delta_commits(execution) - before


def test_sixteen_units_make_no_more_delta_commits_than_one(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    one = _commits_of_step(tmp_path / "one", monkeypatch, units=1)
    assert _commits_of_step(tmp_path / "many", monkeypatch, units=16) <= one


@dataclass(frozen=True)
class _WaveHandle(NativeHandle):
    """Look unfinished until every unit of the same wave has finished."""

    wave: list[Future[SealedDelivery]]
    size: int

    def done(self) -> bool:
        return len(self.wave) == self.size and all(item.done() for item in self.wave)


class _WaveRunner(NativeRunner):
    """Finish one-unit workers in waves, with chosen units failing on their first run."""

    def __init__(
        self,
        source: NativeRunner,
        failures: Mapping[int, Exception],
        *,
        units: int,
        size: int,
    ) -> None:
        super().__init__(source.committer)
        self.failures = dict(failures)
        self.remaining = units
        self.size = size
        self.expected = 0
        self.wave: list[Future[SealedDelivery]] = []
        self.invocation = threading.Lock()

    def _invoke(
        self, assignment: AdmittedAssignment, dispatch: AssignmentDispatch
    ) -> SealedDelivery:
        with self.invocation:
            return super()._invoke(assignment, dispatch)

    def launch(
        self,
        assignments: Sequence[AdmittedAssignment],
        *,
        software: AssignmentSoftware,
        dispatch: AssignmentDispatch,
    ) -> tuple[NativeHandle, ...]:
        (unit,) = assignments
        if len(self.wave) == self.expected:
            self.wave = []
            self.expected = min(self.size, self.remaining) or 1
        self.remaining = max(0, self.remaining - 1)
        failure = self.failures.pop(unit.admission.attempt.assignment.unit_index, None)
        if failure is None:
            (handle,) = super().launch(
                assignments, software=software, dispatch=dispatch
            )
            future = handle.future
        else:
            future = Future()
            future.set_exception(failure)
        self.wave.append(future)
        return (_WaveHandle(unit.admission.attempt, future, self.wave, self.expected),)


def _wave_execution(
    root: Path, failures: Mapping[int, Exception], *, units: int, size: int
) -> tuple[CreatorStep, _WaveRunner]:
    execution = _execution(
        root,
        PredictMeasure,
        {"structure": [structure(index) for index in range(units)]},
        batch=BatchStrategy(units_per_worker=1, max_workers=size),
    )
    assert isinstance(execution.runner, NativeRunner)
    runner = _WaveRunner(execution.runner, failures, units=units, size=size)
    execution.runner = runner
    return execution, runner


def _accepted_units(execution: CreatorStep) -> set[int]:
    return {
        plan.receipt.delivery.attempt.assignment.unit_index
        for plan in execution.reader.completed_plans()
    }


@pytest.mark.parametrize(
    ("failure", "policy", "accepted"),
    [
        (
            WorkerExitError("worker exited with code 7", started=True),
            FailurePolicy.CONTINUE,
            {0, 1, 3},
        ),
        (
            WorkerExitError("unit exceeded its time limit", started=True),
            FailurePolicy.FAIL_FAST,
            {0, 1, 3},
        ),
        (
            WorkerExitError("worker exited with code 7", started=False),
            FailurePolicy.CONTINUE,
            {0, 1, 2, 3},
        ),
        (
            AssignmentInfrastructureError("transport failed"),
            FailurePolicy.CONTINUE,
            {0, 1, 3},
        ),
        (
            AssignmentInfrastructureError("transport failed"),
            FailurePolicy.FAIL_FAST,
            {0, 1},
        ),
    ],
    ids=["crash", "time-limit", "requeue", "infrastructure", "raised"],
)
def test_unit_that_waits_for_its_group_survives_a_failure_beside_it(
    tmp_path: Path, failure: Exception, policy: FailurePolicy, accepted: set[int]
) -> None:
    execution, _ = _wave_execution(tmp_path, {2: failure}, units=4, size=4)
    execution.failure_policy = policy
    with ThreadPoolExecutor() as pool:
        final = RunSteps().submit(execution, pool).result(timeout=60)
    assert _accepted_units(execution) == accepted
    assert final.succeeded_count == len(accepted)


def test_unit_that_waits_for_its_group_ends_a_row_of_crashes(tmp_path: Path) -> None:
    crash = partial(WorkerExitError, "worker exited with code 7", started=True)
    execution, runner = _wave_execution(
        tmp_path, {index: crash() for index in range(3)}, units=6, size=2
    )
    with ThreadPoolExecutor() as pool:
        final = RunSteps().submit(execution, pool).result(timeout=60)
    assert len(runner.packs) == 3
    assert (final.status, final.succeeded_count) == (StepStatus.PARTIAL, 3)


def _pause_at(
    monkeypatch: pytest.MonkeyPatch, execution: CreatorStep, boundary: str
) -> tuple[threading.Event, threading.Event]:
    """Hold the first unit of a group commit at one boundary until released."""
    reached, release = threading.Event(), threading.Event()

    def checkpoint(event: str, _receipt: SealedDelivery, _table: str | None) -> None:
        if event == boundary and not reached.is_set():
            reached.set()
            assert release.wait(20)

    monkeypatch.setattr(execution.tracker.committer, "_checkpoint", checkpoint)
    return reached, release


def test_progress_shows_units_only_after_their_group_committed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    execution, _ = _wave_execution(tmp_path, {}, units=4, size=4)
    observed: list[tuple[int, set[int]]] = []
    execution.progress = Mock(spec=StepProgress)
    execution.progress.observe.side_effect = lambda index, state: (
        observed.append((index, _accepted_units(execution)))
        if state == "accepted"
        else None
    )
    reached, release = _pause_at(monkeypatch, execution, "planned")
    with ThreadPoolExecutor() as pool:
        future = RunSteps().submit(execution, pool)
        try:
            assert reached.wait(30)
            assert observed == []
        finally:
            release.set()
        assert future.result(timeout=30).status == StepStatus.SUCCEEDED
    assert observed == [(index, {0, 1, 2, 3}) for index in range(4)]


def _boundaries(
    monkeypatch: pytest.MonkeyPatch, execution: CreatorStep
) -> list[tuple[str, int]]:
    """Record each boundary that a group commit reaches, with the unit there."""
    reached: list[tuple[str, int]] = []
    checkpoint = execution.tracker.committer._checkpoint

    def record(event: str, receipt: SealedDelivery, table: str | None) -> None:
        reached.append((event, receipt.delivery.attempt.assignment.unit_index))
        checkpoint(event, receipt, table)

    monkeypatch.setattr(execution.tracker.committer, "_checkpoint", record)
    return reached


@pytest.mark.parametrize("boundary", ["claimed", "plan", "planned", "table"])
def test_step_cancel_is_answered_before_a_group_commit_ends(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, boundary: str
) -> None:
    execution, _ = _wave_execution(tmp_path, {}, units=5, size=4)
    arrived, release = _pause_at(monkeypatch, execution, boundary)
    reached = _boundaries(monkeypatch, execution)
    with ThreadPoolExecutor() as pool:
        future = RunSteps().submit(execution, pool)
        try:
            assert arrived.wait(30)
            answer = pool.submit(
                lambda: (execution.cancel(), [event for event, _ in reached])
            )
            while not execution._user_cancelled:
                time.sleep(0.01)
        finally:
            release.set()
        acknowledgement, events = answer.result(timeout=30)
        final = future.result(timeout=30)
    assert acknowledgement.status == CancellationStatus.REQUESTED
    assert "complete" not in events
    assert final.status == StepStatus.CANCELLED
    assert final.cancellation_status == CancellationStatus.CONFIRMED
    assert _accepted_units(execution) == {0, 1, 2, 3}
    assert [unit for event, unit in reached if event == "complete"] == [0, 1, 2, 3]


def test_step_cancel_frees_the_store_between_recorded_winners(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    execution, _ = _wave_execution(tmp_path, {}, units=4, size=4)
    committer = execution.tracker.committer
    arrived, release = _pause_at(monkeypatch, execution, "claimed")
    accept = committer.accept_group
    seen_by_others: list[set[int]] = []
    with ThreadPoolExecutor() as pool:

        def accept_and_read_elsewhere(*args: Any, **kwargs: Any) -> Any:
            outcomes = accept(*args, **kwargs)
            reading = pool.submit(_accepted_units, execution)
            seen_by_others.append(reading.result(timeout=30))
            return outcomes

        monkeypatch.setattr(committer, "accept_group", accept_and_read_elsewhere)
        future = RunSteps().submit(execution, pool)
        try:
            assert arrived.wait(30)
            answer = pool.submit(execution.cancel)
            while not execution._user_cancelled:
                time.sleep(0.01)
        finally:
            release.set()
        assert answer.result(timeout=30).status == CancellationStatus.REQUESTED
        assert future.result(timeout=30).status == StepStatus.CANCELLED
    assert seen_by_others == [{0}, {0, 1}, {0, 1, 2}, {0, 1, 2, 3}]


def test_step_cancel_fences_all_units_in_one_write(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    execution = _execution(
        tmp_path,
        PredictMeasure,
        {"structure": [structure(index) for index in range(6)]},
        batch=BatchStrategy(units_per_worker=6),
    )
    assert isinstance(execution.runner, NativeRunner)
    runner = _GatedRunner(execution.runner, blocked_index=0)
    execution.runner = runner
    journal = execution.tracker.committer.journal
    writes: list[list[str]] = []
    write = journal._write
    monkeypatch.setattr(
        journal,
        "_write",
        lambda snapshot, events: (
            writes.append([event.action for event in events]),
            write(snapshot, events),
        ),
    )
    with ThreadPoolExecutor() as pool:
        future = RunSteps().submit(execution, pool)
        try:
            assert runner.entered.wait(20)
            execution.cancel()
        finally:
            runner.release.set()
        assert future.result(timeout=30).status != StepStatus.SUCCEEDED
    assert writes == [["admit"] * 6, ["cancel"] * 6]


def test_unit_cancel_is_answered_once_its_group_recorded_the_winners(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    execution, _ = _wave_execution(tmp_path, {}, units=4, size=4)
    arrived, release = _pause_at(monkeypatch, execution, "claimed")
    with ThreadPoolExecutor() as pool:
        future = RunSteps().submit(execution, pool)
        try:
            assert arrived.wait(30)
            attempt = execution.handles[1].attempt
            answer = pool.submit(execution.cancel_unit, attempt).result(timeout=10)
        finally:
            release.set()
        final = future.result(timeout=30)
    assert answer.status == CancellationStatus.REJECTED
    assert final.status == StepStatus.SUCCEEDED


def test_unit_cancel_during_the_checks_of_its_group_waits_for_the_outcome(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    execution, _ = _wave_execution(tmp_path, {}, units=4, size=4)
    journal = execution.tracker.committer.journal
    claim = journal.claim_many
    checked, release = threading.Event(), threading.Event()

    def claim_when_released(*args: Any) -> Any:
        checked.set()
        assert release.wait(20)
        return claim(*args)

    monkeypatch.setattr(journal, "claim_many", claim_when_released)
    with ThreadPoolExecutor() as pool:
        future = RunSteps().submit(execution, pool)
        try:
            assert checked.wait(30)
            attempt = execution.handles[1].attempt
            answer = pool.submit(execution.cancel_unit, attempt)
            time.sleep(0.2)
            assert not answer.done()
        finally:
            release.set()
        assert answer.result(timeout=30).status == CancellationStatus.REJECTED
        final = future.result(timeout=30)
    assert final.succeeded_count == 4


def test_step_cancel_does_not_wait_for_the_checks_of_a_whole_group(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    execution, _ = _wave_execution(tmp_path, {}, units=4, size=4)
    committer = execution.tracker.committer
    check = committer._check_delivery
    checked, cancelled = [], threading.Event()

    def check_until_cancelled(
        receipt: SealedDelivery, *args: Any
    ) -> _CheckedDelivery | RetainedCommitPlan:
        checked.append(receipt)
        assert cancelled.wait(20)
        return check(receipt, *args)

    monkeypatch.setattr(committer, "_check_delivery", check_until_cancelled)
    with ThreadPoolExecutor() as pool:
        future = RunSteps().submit(execution, pool)
        while not checked:
            assert not future.done
            time.sleep(0.01)
        step = pool.submit(execution.cancel)
        while not execution._user_cancelled:
            time.sleep(0.01)
        cancelled.set()
        assert step.result(timeout=30).status == CancellationStatus.REQUESTED
        final = future.result(timeout=30)
    assert len(checked) == 1
    assert final.status == StepStatus.CANCELLED
    assert final.cancellation_status == CancellationStatus.CONFIRMED
    assert _accepted_units(execution) == set()


class _StopAfterAdmissionError(Exception):
    """End a step once its admissions are durable, before cache lookup."""


@pytest.mark.parametrize("per_unit", [1, 100])
def test_step_admission_verifies_one_producer_once_and_writes_the_journal_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, per_unit: int
) -> None:
    first = _execution(
        tmp_path,
        Transform,
        {"structure": [structure(index) for index in range(100)]},
        batch=BatchStrategy(artifacts_per_unit=100),
    )
    assert isinstance(first.runner, NativeRunner)
    with ThreadPoolExecutor() as pool:
        produced = RunSteps().submit(first, pool).result()
        assert produced.status == StepStatus.SUCCEEDED, produced.error
        (outputs,) = first.results.outputs(first.record.step_run_id)
        execution = _execution(
            tmp_path,
            Transform,
            {"structure": outputs.occurrences},
            step_number=1,
            runner=first.runner,
            batch=BatchStrategy(artifacts_per_unit=per_unit),
        )
        committer = execution.tracker.committer
        counts = _count_calls(
            monkeypatch, committer, "_control_proof", "_verify_complete_effects"
        )
        observed: dict[str, int] = {}
        publish = execution._publish_unit_admissions

        def observe(*args: Any) -> tuple[AdmissionReference, ...]:
            counts.clear()
            before = committer.journal._snapshot().version
            admissions = publish(*args)
            observed.update(
                counts,
                units=len(admissions),
                journal_commits=committer.journal._snapshot().version - before,
            )
            raise _StopAfterAdmissionError

        monkeypatch.setattr(execution, "_publish_unit_admissions", observe)
        RunSteps().submit(execution, pool).result()
    assert observed == {
        "units": 100 // per_unit,
        "_control_proof": 1,
        "_verify_complete_effects": 1,
        "journal_commits": 1,
    }


@pytest.mark.parametrize(("cacheable", "captures"), [(True, 3), (False, 0)])
def test_cache_lookup_reads_each_unit_once_and_nothing_for_unreusable_software(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    cacheable: bool,
    captures: int,
) -> None:
    execution = _execution(
        tmp_path,
        Transform,
        {"structure": [structure(index) for index in range(3)]},
        batch=BatchStrategy(units_per_worker=3),
    )
    monkeypatch.setattr(
        execution.runner,
        "resolve",
        lambda *args, **kwargs: NativeSoftware(software_cacheable=cacheable),
    )
    observed: Counter[str] = Counter()
    capture = retained_lookup.capture_admission

    def counted(*args: Any, **kwargs: Any) -> Any:
        observed["captures"] += 1
        return capture(*args, **kwargs)

    monkeypatch.setattr(retained_lookup, "capture_admission", counted)
    with ThreadPoolExecutor() as pool:
        result = RunSteps().submit(execution, pool).result()
    assert result.status == StepStatus.SUCCEEDED, result.error
    assert observed["captures"] == captures


def test_step_file_reads_do_not_depend_on_its_number_of_artifacts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    reads: Counter[str] = Counter()
    file_frames = DeltaSnapshot._file_frames

    def counted(self: DeltaSnapshot, *args: Any) -> Any:
        reads["files"] += 1
        return file_frames(self, *args)

    monkeypatch.setattr(DeltaSnapshot, "_file_frames", counted)

    def reads_for(count: int) -> int:
        batch = BatchStrategy(artifacts_per_unit=count)
        root = tmp_path / str(count)
        inputs = {"structure": [structure(index) for index in range(count)]}
        first = _execution(root, Transform, inputs, batch=batch)
        assert isinstance(first.runner, NativeRunner)
        with ThreadPoolExecutor() as pool:
            assert RunSteps().submit(first, pool).result().succeeded_count == 1
            (outputs,) = first.results.outputs(first.record.step_run_id)
            second = _execution(
                root,
                Transform,
                {"structure": outputs.occurrences},
                step_number=1,
                runner=first.runner,
                batch=batch,
            )
            reads.clear()
            assert RunSteps().submit(second, pool).result().succeeded_count == 1
        return reads["files"]

    assert reads_for(40) == reads_for(4)


def _consumer_of_separate_producers(
    root: Path, count: int, pool: ThreadPoolExecutor
) -> CreatorStep:
    """Prepare a step whose one-artifact units each name their own producer."""
    each = BatchStrategy(artifacts_per_unit=1, units_per_worker=count)
    first = _execution(
        root,
        Transform,
        {"structure": [structure(index) for index in range(count)]},
        batch=each,
    )
    assert isinstance(first.runner, NativeRunner)
    assert RunSteps().submit(first, pool).result().status == StepStatus.SUCCEEDED
    (outputs,) = first.results.outputs(first.record.step_run_id)
    return _execution(
        root,
        Transform,
        {"structure": outputs.occurrences},
        step_number=1,
        runner=first.runner,
        batch=each,
    )


@pytest.mark.parametrize("read", [0, 1])
def test_cancelling_a_wide_step_stops_its_producer_checks(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, read: int
) -> None:
    """Cancel in the second producer check of the admission or cache-key read."""
    verified: list[RetainedReadSnapshot] = []
    verify = RetainedReadSnapshot._verified_occurrences
    with ThreadPoolExecutor() as pool:
        execution = _consumer_of_separate_producers(tmp_path, 4, pool)
        cancelling: list[Future[CancellationAcknowledgement]] = []

        def cancel_during(self: RetainedReadSnapshot, producer: Any) -> Any:
            verified.append(self)
            reads = list(dict.fromkeys(verified))
            if len(reads) == read + 1 and verified.count(self) == 2:
                cancelling.append(pool.submit(execution.cancel))
                assert execution._stop.wait(30)
            return verify(self, producer)

        monkeypatch.setattr(
            RetainedReadSnapshot, "_verified_occurrences", cancel_during
        )
        result = RunSteps().submit(execution, pool).result()
        (cancelled,) = cancelling
        assert cancelled.result().status != CancellationStatus.UNKNOWN
    assert verified.count(verified[-1]) == 2
    assert len(set(verified)) == read + 1
    assert result.cancellation_status == CancellationStatus.CONFIRMED
    assert execution.ownership_state() == OwnershipState.CLOSED
    assert not execution.handles


def test_step_fails_when_a_producer_changes_after_launch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with ThreadPoolExecutor() as pool:
        execution = _consumer_of_separate_producers(tmp_path, 1, pool)
        committer = execution.tracker.committer
        launch = execution.runner.launch

        def change_then_launch(*args: Any, **kwargs: Any) -> Any:
            changed = 0
            table = Path(committer.delta_root) / "provenance/retained_occurrences"
            for data_file in table.rglob("*.parquet"):
                rows = pq.read_table(data_file)
                index = rows.schema.get_field_index("artifact_type")
                field = rows.schema.field(index)
                other = pa.array(["metric"] * rows.num_rows, field.type)
                pq.write_table(rows.set_column(index, field, other), data_file)
                changed += 1
            assert changed
            return launch(*args, **kwargs)

        monkeypatch.setattr(execution.runner, "launch", change_then_launch)
        result = RunSteps().submit(execution, pool).result()
    assert result.status == StepStatus.FAILED
    assert "conflicting" in (result.error or "")
    (admission,) = execution.tracker.read_admission(result.step_run_id).assignments
    state = committer.journal.state(admission.attempt.assignment)
    assert state is not None
    assert state.winner is None


def test_units_are_fenced_when_their_durable_admission_raises(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    execution = _execution(
        tmp_path, Transform, {"structure": [structure(index) for index in range(3)]}
    )
    journal = execution.tracker.committer.journal
    admit_many = journal.admit_many

    def lose_reply(admissions: Sequence[AdmissionReference]) -> None:
        admit_many(admissions)
        message = "synthetic lost reply"
        raise OSError(message)

    monkeypatch.setattr(journal, "admit_many", lose_reply)
    with ThreadPoolExecutor() as pool:
        result = RunSteps().submit(execution, pool).result()
    assert result.status == StepStatus.FAILED
    assert "synthetic lost reply" in (result.error or "")
    states = journal.all_states()
    assert len(states) == 3
    assert all(state.cancelled for state in states)
    assert not execution.handles
