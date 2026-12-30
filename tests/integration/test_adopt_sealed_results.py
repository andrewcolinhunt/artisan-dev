"""Integration tests for adopting staged unit results after a controller crash."""

from __future__ import annotations

import errno
import fcntl
import os
import shutil
import time
from collections.abc import Sequence
from concurrent.futures import Future
from contextlib import closing
from pathlib import Path
from typing import Any
from uuid import uuid4

import polars as pl
import pytest
from fixtures.competing_writer import competing_writer
from fixtures.interrupted_pipeline import (
    interrupt_pipeline,
    open_pipeline,
    submit_consolidation,
    submit_declare_lineage,
    submit_filter,
    submit_ingest_pipeline_step,
    submit_merge,
    submit_source,
)
from fixtures.retained_pipeline import NativePipelineRunner
from fsspec.implementations.local import LocalFileSystem

from artisan.errors import (
    PersistenceIntegrityError,
    StoreIntegrityError,
    StoreInUseError,
)
from artisan.execution.assignment_transport import (
    AdmittedAssignment,
    AssignmentDispatch,
)
from artisan.execution.exceptions import (
    AssignmentExecutionError,
    AssignmentInfrastructureError,
    WorkerExitError,
)
from artisan.operations.examples import (
    DataGenerator,
    DataTransformer,
)
from artisan.orchestration import (
    PipelineManager,
    StepStatus,
    abandon_unfinished_step,
)
from artisan.orchestration._unit_step import UnitStep
from artisan.orchestration.engine.retained_step_results import RetainedStepResults
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.orchestration.runners.assignment import (
    AssignmentHandle,
    AssignmentSoftware,
)
from artisan.schemas.enums import CachePolicy, FailurePolicy, TablePath
from artisan.schemas.execution.assignment import (
    AssignmentAttempt,
    DeliveryIdentity,
    StagedDelivery,
)
from artisan.schemas.execution.batch_strategy import BatchStrategy
from artisan.schemas.execution.worker_ownership import OwnershipState
from artisan.schemas.orchestration.step_lifecycle import (
    CancellationAcknowledgement,
    CancellationStatus,
    StepDisposition,
)
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.storage.core.execution_source import (
    UnitExecutionSource,
    read_execution_source,
)
from artisan.storage.io.repair import repair_store
from artisan.storage.io.retained_commit import FailedUnitCommit, RetainedCommitter
from artisan.storage.io.retained_seal import DONE_FILENAME, unit_staging_directory
from artisan.storage.io.retained_store import open_configured_store
from artisan.visualization import (
    inspect_failures,
    read_history,
)

from .conftest import create_native_pipeline

pytestmark = pytest.mark.integration


def _resume(
    root: Path,
    run_id: str | None = None,
    *,
    default_step_runner: Any = None,
    recover_staging: bool = True,
    preserve_staging: bool = False,
) -> PipelineManager:
    return PipelineManager.resume(
        str(root / "delta"),
        str(root / "staging"),
        pipeline_run_id=run_id,
        working_root=str(root / "working"),
        default_step_runner=default_step_runner,
        recover_staging=recover_staging,
        preserve_staging=preserve_staging,
        display=False,
    )


def _repair_clean(root: Path) -> None:
    report = repair_store(
        delta_root=str(root / "delta"),
        staging_root=str(root / "staging"),
        fs=LocalFileSystem(),
        apply=False,
    )
    assert not report.blocking, report.blocking_items
    assert not report.items, report.items


def _abandon(
    root: Path,
    step_run_id: str,
    *,
    reason: str = "confirmed worker termination",
    take_over: bool = False,
):
    return abandon_unfinished_step(
        str(root / "delta"),
        step_run_id=step_run_id,
        staging_root=str(root / "staging"),
        confirmed_terminated=True,
        reason=reason,
        verify_remote=False,
        take_over=take_over,
    )


class _ScriptedHandle(AssignmentHandle):
    """Test handle that completes a real worker or injects controlled unit outcomes."""

    def __init__(
        self,
        attempt: AssignmentAttempt,
        future: Future[StagedDelivery],
        *,
        closed: bool = True,
    ) -> None:
        self._attempt = attempt
        self._future = future
        self._closed = closed

    @property
    def attempt(self) -> AssignmentAttempt:
        return self._attempt

    def done(self) -> bool:
        return self._future.done()

    def result(self, timeout: float | None = None) -> StagedDelivery:
        return self._future.result(timeout=timeout)

    def cancel(self) -> CancellationAcknowledgement:
        self._closed = True
        return CancellationAcknowledgement(CancellationStatus.CONFIRMED)

    def ownership_state(self) -> OwnershipState:
        return OwnershipState.CLOSED if self._closed else OwnershipState.PENDING


class _SimulatedCrashError(BaseException):
    """Simulated sudden controller crash inside a test process."""


class _ScriptedUnitRunner(NativePipelineRunner):
    """Run real workers for selected units and inject failures/crashes for others."""

    def __init__(
        self,
        *,
        outcomes: dict[int, str],
        on_before_accept: Any = None,
    ) -> None:
        super().__init__()
        self.outcomes = outcomes
        self.on_before_accept = on_before_accept
        self.sealed: dict[int, StagedDelivery] = {}
        self.failed_deliveries: dict[int, DeliveryIdentity] = {}

    def launch(
        self,
        assignments: Sequence[AdmittedAssignment],
        *,
        software: AssignmentSoftware,
        dispatch: AssignmentDispatch,
    ) -> tuple[AssignmentHandle, ...]:
        handles: list[AssignmentHandle] = []
        for assignment in assignments:
            idx = assignment.attempt.assignment.unit_index
            mode = self.outcomes.get(idx, "succeed")
            if mode in {"succeed", "seal_only"}:
                (real_handle,) = super().launch(
                    (assignment,), software=software, dispatch=dispatch
                )
                receipt = real_handle.result(timeout=30)
                self.sealed[idx] = receipt
                handles.append(real_handle)
            elif mode == "raise":
                delivery = DeliveryIdentity.new(assignment.attempt)
                self.failed_deliveries[idx] = delivery
                fut: Future[StagedDelivery] = Future()
                fut.set_exception(
                    AssignmentExecutionError(
                        f"unit {idx} authored failure",
                        phase="execute",
                        delivery=delivery,
                    )
                )
                handles.append(_ScriptedHandle(assignment.attempt, fut))
            elif mode == "infra":
                fut = Future()
                fut.set_exception(
                    AssignmentInfrastructureError(f"unit {idx} transport lost")
                )
                handles.append(_ScriptedHandle(assignment.attempt, fut))
            elif mode == "worker_crash":
                fut = Future()
                fut.set_exception(
                    WorkerExitError("worker killed by SIGKILL", started=True)
                )
                handles.append(_ScriptedHandle(assignment.attempt, fut))
            elif mode == "unsealed":
                fut = Future()
                handles.append(_ScriptedHandle(assignment.attempt, fut, closed=False))
            else:
                msg = f"Unknown scripted mode: {mode}"
                raise ValueError(msg)
        return tuple(handles)


def _seed_datasets(
    root: Path,
    *,
    count: int,
    failure_policy: FailurePolicy = FailurePolicy.CONTINUE,
) -> tuple[str, Any]:
    pipeline = create_native_pipeline(
        name="adopt_test",
        delta_root=root / "delta",
        staging_root=root / "staging",
        working_root=root / "working",
        failure_policy=failure_policy,
    )
    gen = pipeline.run(DataGenerator, params={"count": count, "seed": 7})
    assert gen.status is StepStatus.SUCCEEDED
    return pipeline.config.pipeline_run_id, pipeline


def _kill_after_step_loop(
    pipeline: PipelineManager,
    runner: _ScriptedUnitRunner,
    *,
    failure_policy: FailurePolicy = FailurePolicy.CONTINUE,
    max_workers: int = 1,
    kill_at: str = "before_publish",
    monkeypatch: pytest.MonkeyPatch,
) -> tuple[str, str]:
    """Run a scripted DataTransformer step and abort controller at the chosen point."""
    gen_out = pipeline.get_step(0).output("datasets")
    run_id = pipeline.config.pipeline_run_id
    seal_only_indices = {
        idx for idx, mode in runner.outcomes.items() if mode == "seal_only"
    }
    has_unsealed = any(mode == "unsealed" for mode in runner.outcomes.values())

    orig_publish = RetainedStepResults.publish_step_result
    orig_commit_staged = UnitStep._commit_staged_batch
    orig_dispatch = UnitStep._dispatch_and_collect
    orig_collect = UnitStep._collect_finished_unit
    orig_sleep = time.sleep
    captured_failures: dict[int, Any] | None = None

    def abort_publish(
        self: RetainedStepResults, step_run_id: str, **kwargs: Any
    ) -> Any:
        if kill_at in {"before_publish", "mid_dispatch"}:
            msg = "controller died before publish"
            raise _SimulatedCrashError(msg)
        return orig_publish(self, step_run_id, **kwargs)

    def skip_seal_only_commits(
        self: UnitStep,
        batch: Sequence[Any],
        failures: dict[int, Any],
        unit_metadata: dict[str, Any],
    ) -> None:
        kept = [
            item for item in batch if item[1].marker.unit_index not in seal_only_indices
        ]
        if kept:
            orig_commit_staged(self, kept, failures, unit_metadata)

    def capture_collect(
        self: UnitStep,
        handle: Any,
        running: Any,
        failures: dict[int, Any],
        **kwargs: Any,
    ) -> Any:
        nonlocal captured_failures
        captured_failures = failures
        return orig_collect(self, handle, running, failures, **kwargs)

    def dispatch_and_flush_failures(
        self: UnitStep, assignments: Any, software: Any
    ) -> Any:
        try:
            return orig_dispatch(self, assignments, software)
        except _SimulatedCrashError:
            if captured_failures:
                self._persist_unsettled_failures(
                    self._terminal_failures(captured_failures), None
                )
            raise

    def crash_on_wait(seconds: float) -> None:
        if (
            kill_at == "mid_dispatch"
            and has_unsealed
            and all(idx in runner.sealed for idx in seal_only_indices)
        ):
            msg = "controller died mid-dispatch"
            raise _SimulatedCrashError(msg)
        orig_sleep(seconds)

    with monkeypatch.context() as patch:
        patch.setattr(RetainedStepResults, "publish_step_result", abort_publish)
        patch.setattr(UnitStep, "_commit_staged_batch", skip_seal_only_commits)
        patch.setattr(UnitStep, "_collect_finished_unit", capture_collect)
        patch.setattr(UnitStep, "_dispatch_and_collect", dispatch_and_flush_failures)
        if kill_at == "mid_dispatch" and has_unsealed:
            patch.setattr(time, "sleep", crash_on_wait)
        future = pipeline.submit(
            DataTransformer,
            inputs={"dataset": gen_out},
            params={"seed": 42},
            step_runner=runner,
            batch_strategy=BatchStrategy(artifacts_per_unit=1, max_workers=max_workers),
            failure_policy=failure_policy,
            name="work",
        )
        with pytest.raises(_SimulatedCrashError):
            future.result()
    step_run_id = future.output("dataset").source.step_run_id
    pipeline._committer.close()
    return run_id, step_run_id


# ---------------------------------------------------------------------------
# 1. Mixed unit states: accepted, raised, sealed, still running (resume & abandon)
# ---------------------------------------------------------------------------


def test_mixed_states_resume_adopts_sealed_and_names_only_unsealed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run_id, pipeline = _seed_datasets(tmp_path, count=4)
    # Unit 0: accepted before crash
    # Unit 1: raised AssignmentExecutionError (with failed_delivery) before crash
    # Unit 2: sealed on disk, uncollected
    # Unit 3: still running (unsealed)
    runner = _ScriptedUnitRunner(
        outcomes={0: "succeed", 1: "raise", 2: "seal_only", 3: "unsealed"},
    )
    run_id, step_run_id = _kill_after_step_loop(
        pipeline, runner, max_workers=4, kill_at="mid_dispatch", monkeypatch=monkeypatch
    )

    # First resume adopts unit 2, keeps unit 0 & unit 1, and names ONLY unit 3!
    with pytest.raises(PersistenceIntegrityError) as exc_info:
        _resume(tmp_path, run_id, default_step_runner=pipeline.runner)
    msg = str(exc_info.value)
    assert step_run_id in msg
    assert "work" in msg
    assert "unsettled units [3]" in msg
    assert "artisan store abandon-step" in msg
    assert "--confirm-terminated" in msg

    # Unit 2's adopted done.json stayed committed in orchestration/units.
    with closing(open_configured_store(str(tmp_path / "delta"))) as check:
        unit_rows = (
            check.scan_table(TablePath.UNITS)
            .filter(pl.col("step_run_id") == step_run_id)
            .collect()
            .to_dicts()
        )
        by_unit = {int(row["unit_index"]): row for row in unit_rows}
        assert by_unit[0]["status"] == "completed"
        assert by_unit[1]["status"] == "failed"
        assert by_unit[1]["unit_id"] == runner.failed_deliveries[1].delivery_id
        assert by_unit[2]["status"] == "completed"
        assert 3 not in by_unit

    # Abandoning fences only unit 3, preserves unit 0 & 2 and unit 1's pre-crash reason!
    abandoned = _abandon(tmp_path, step_run_id)
    assert abandoned.new_status is StepStatus.FAILED
    assert abandoned.preserved_units == 2
    assert abandoned.fenced_units == 1
    assert abandoned.adopted_units == 0
    assert abandoned.refused_seals == ()

    # Unit 1's original authored failure & failed_delivery survived abandonment!
    failures = inspect_failures(str(tmp_path / "delta"), pipeline_run_id=run_id)
    failure_rows = failures.to_dicts()
    exec_rows = [row for row in failure_rows if row["scope"] == "execution"]
    unit_rows = [row for row in failure_rows if row["scope"] == "unit"]
    assert len(exec_rows) == 1
    assert exec_rows[0]["execution_run_id"] == runner.failed_deliveries[1].delivery_id
    assert "unit 1 authored failure" in exec_rows[0]["error"]
    assert len(unit_rows) == 1
    assert unit_rows[0]["units"] == "3"
    assert "abandoned by operator" in unit_rows[0]["error"].lower()
    with closing(open_configured_store(str(tmp_path / "delta"))) as check:
        src = read_execution_source(check, runner.failed_deliveries[1].delivery_id)
        assert isinstance(src, UnitExecutionSource)
        assert src.is_failed

    # Resume now succeeds cleanly!
    with _resume(tmp_path, run_id, default_step_runner=pipeline.runner) as resumed:
        assert resumed[-1].status is StepStatus.FAILED
        assert resumed[-1].metadata.get("abandoned_by_operator") is True
    _repair_clean(tmp_path)


@pytest.mark.parametrize(
    ("policy", "expected_status"),
    [
        (FailurePolicy.CONTINUE, StepStatus.PARTIAL),
        (FailurePolicy.FAIL_FAST, StepStatus.FAILED),
    ],
)
@pytest.mark.parametrize("via_abandon", [False, True])
def test_all_settled_with_sealed_units_matches_uninterrupted_status_and_reasons(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    policy: FailurePolicy,
    expected_status: StepStatus,
    via_abandon: bool,
) -> None:
    run_id, pipeline = _seed_datasets(tmp_path, count=3, failure_policy=policy)
    # Unit 0: accepted before crash; Unit 1: raised before crash; Unit 2: sealed before crash.
    # Under FAIL_FAST, crash right before _cancel_live fences unit 2 so unit 2 stays
    # unsettled and gets adopted by resume/abandon-step (proving FAIL_FAST still publishes FAILED).
    runner = _ScriptedUnitRunner(
        outcomes={0: "succeed", 1: "raise", 2: "seal_only"},
    )
    run_id, step_run_id = _kill_after_step_loop(
        pipeline,
        runner,
        failure_policy=policy,
        max_workers=3,
        kill_at="before_publish",
        monkeypatch=monkeypatch,
    )

    if via_abandon:
        abandoned = _abandon(tmp_path, step_run_id)
        assert abandoned.adopted_units == 1
        assert abandoned.fenced_units == 0
        assert abandoned.preserved_units == 2
        assert abandoned.new_status is expected_status
        assert abandoned.refused_seals == ()
        # Abandonment audit still written to diagnostics even on clean settlement!
        diag = (
            tmp_path
            / "delta"
            / "_artisan"
            / "diagnostics"
            / "abandonment"
            / f"{step_run_id}.json"
        )
        assert diag.is_file()

    with _resume(tmp_path, run_id, default_step_runner=pipeline.runner) as resumed:
        step = resumed[-1]
        assert step.step_run_id == step_run_id
        assert step.status is expected_status
        assert step.succeeded_count == 2
        assert step.failed_count == 1
        assert step.duration_seconds is None
        assert "abandoned_by_operator" not in step.metadata

    failures = inspect_failures(str(tmp_path / "delta"), pipeline_run_id=run_id)
    assert failures.height == 1
    assert "unit 1 authored failure" in failures["error"][0]
    with closing(open_configured_store(str(tmp_path / "delta"))) as check:
        src = read_execution_source(check, runner.failed_deliveries[1].delivery_id)
        assert isinstance(src, UnitExecutionSource)
        assert src.is_failed
    _repair_clean(tmp_path)


# ---------------------------------------------------------------------------
# 2. Infrastructure failures, 3 worker crashes, dropped pending, _fence_unclaimed
# ---------------------------------------------------------------------------


def test_unit_infra_error_and_dropped_pending_under_continue_survive_crash(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run_id, pipeline = _seed_datasets(tmp_path, count=4)
    # max_workers=2: pack 0 has unit 0 (infra error) and pack 1 has unit 1 (seal_only);
    # units 2 and 3 stay in `pending` and are dropped durably when unit 0 fails!
    runner = _ScriptedUnitRunner(
        outcomes={0: "infra", 1: "seal_only", 2: "succeed", 3: "succeed"},
    )
    run_id, step_run_id = _kill_after_step_loop(
        pipeline, runner, max_workers=2, kill_at="mid_dispatch", monkeypatch=monkeypatch
    )

    with _resume(tmp_path, run_id, default_step_runner=pipeline.runner) as resumed:
        step = resumed[-1]
        assert step.step_run_id == step_run_id
        assert step.status is StepStatus.FAILED
        assert step.succeeded_count == 1
        assert step.failed_count == 3
        assert "unit 0 transport lost" in (step.error or "")

    failures = inspect_failures(
        str(tmp_path / "delta"), pipeline_run_id=run_id
    ).to_dicts()
    assert any(
        row["units"] == "0" and "unit 0 transport lost" in row["error"]
        for row in failures
    )
    assert any(
        row["units"] == "2-3"
        and row["error"]
        == "not started: a unit infrastructure failure stopped dispatch"
        for row in failures
    )
    _repair_clean(tmp_path)


def test_three_consecutive_worker_crashes_under_continue_with_settled_sibling_fails_step(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Even with NO pending units left, 3 crashes under CONTINUE must publish FAILED."""
    run_id, pipeline = _seed_datasets(tmp_path, count=4)
    # All 4 units launch at once (no pending units left!):
    # units 0, 1, 2 crash; unit 3 seals cleanly on disk!
    runner = _ScriptedUnitRunner(
        outcomes={
            0: "worker_crash",
            1: "worker_crash",
            2: "worker_crash",
            3: "seal_only",
        },
    )
    run_id, step_run_id = _kill_after_step_loop(
        pipeline, runner, max_workers=4, kill_at="mid_dispatch", monkeypatch=monkeypatch
    )

    with _resume(tmp_path, run_id, default_step_runner=pipeline.runner) as resumed:
        step = resumed[-1]
        assert step.step_run_id == step_run_id
        assert step.status is StepStatus.FAILED
        assert step.succeeded_count == 1
        assert step.failed_count == 3
        assert (step.error or "").startswith(
            "3 worker crashes in a row stopped dispatch. Last: worker killed by SIGKILL"
        )
    _repair_clean(tmp_path)


def test_one_or_two_worker_crashes_under_continue_with_settled_sibling_publishes_partial(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Fewer than 3 consecutive worker crashes under CONTINUE publish PARTIAL."""
    run_id, pipeline = _seed_datasets(tmp_path, count=3)
    runner = _ScriptedUnitRunner(
        outcomes={0: "worker_crash", 1: "worker_crash", 2: "seal_only"},
    )
    run_id, step_run_id = _kill_after_step_loop(
        pipeline, runner, max_workers=3, kill_at="mid_dispatch", monkeypatch=monkeypatch
    )

    with _resume(tmp_path, run_id, default_step_runner=pipeline.runner) as resumed:
        step = resumed[-1]
        assert step.step_run_id == step_run_id
        assert step.status is StepStatus.PARTIAL
        assert step.succeeded_count == 1
        assert step.failed_count == 2
    _repair_clean(tmp_path)


def test_crash_after_cancellation_requested_does_not_adopt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run_id, pipeline = _seed_datasets(tmp_path, count=2)
    runner = _ScriptedUnitRunner(outcomes={0: "seal_only", 1: "seal_only"})

    def record_cancel_and_crash(
        self: RetainedStepResults, step_run_id: str, **kwargs: Any
    ) -> Any:
        del kwargs
        self.record_cancellation(
            step_run_id, CancellationAcknowledgement(CancellationStatus.REQUESTED)
        )
        msg = "controller died after cancellation_status=REQUESTED"
        raise _SimulatedCrashError(msg)

    orig_commit_staged = UnitStep._commit_staged_batch

    def skip_commits(
        self: UnitStep,
        batch: Sequence[Any],
        failures: dict[int, Any],
        unit_metadata: dict[str, Any],
    ) -> None:
        del self, batch, failures, unit_metadata

    del orig_commit_staged
    with monkeypatch.context() as patch:
        patch.setattr(UnitStep, "_commit_staged_batch", skip_commits)
        patch.setattr(
            RetainedStepResults, "publish_step_result", record_cancel_and_crash
        )
        future = pipeline.submit(
            DataTransformer,
            inputs={"dataset": pipeline.get_step(0).output("datasets")},
            params={"seed": 1},
            step_runner=runner,
            batch_strategy=BatchStrategy(artifacts_per_unit=1, max_workers=2),
            name="work",
        )
        with pytest.raises(_SimulatedCrashError):
            future.result()
    step_run_id = future.output("dataset").source.step_run_id
    pipeline._committer.close()

    # Step has cancellation_status=REQUESTED in orchestration/steps; adoption is skipped.
    with pytest.raises(PersistenceIntegrityError, match="unresolved cancellation"):
        _resume(tmp_path, run_id, default_step_runner=pipeline.runner)

    # abandon-step must skip adoption and close the step as CANCELLED.
    abandoned = _abandon(tmp_path, step_run_id)
    assert abandoned.adopted_units == 0
    assert abandoned.fenced_units == 2
    assert abandoned.new_status is StepStatus.CANCELLED
    assert (
        _resume(tmp_path, run_id, default_step_runner=pipeline.runner).finalize()[
            "overall_success"
        ]
        is False
    )
    _repair_clean(tmp_path)


# ---------------------------------------------------------------------------
# 3. Queued PENDING steps, standalone/hidden PENDING, missing admission, reuse_fenced
# ---------------------------------------------------------------------------


def test_queued_pending_steps_close_as_skipped_and_resubmission_succeeds(
    tmp_path: Path,
) -> None:
    run_id, step_run_id = interrupt_pipeline(
        tmp_path, "group", None, "before_accept", queued_after=2
    )

    with _resume(tmp_path, run_id) as resumed:
        steps = list(resumed)
        # Step 0: source (succeeded), Step 1: group (adopted -> succeeded),
        # Step 2 & 3: queued_0, queued_1 (closed PENDING -> SKIPPED).
        assert [s.status for s in steps] == [
            StepStatus.SUCCEEDED,
            StepStatus.SUCCEEDED,
            StepStatus.SKIPPED,
            StepStatus.SKIPPED,
        ]
        assert steps[1].step_run_id == step_run_id
        assert steps[2].metadata.get("skip_reason") == "controller_interrupted"
        assert steps[3].metadata.get("skip_reason") == "controller_interrupted"

        # Resubmit the two skipped steps: they get step numbers 4 and 5.
        q0 = resumed.run(
            DataTransformer,
            inputs={"dataset": resumed.output("group", "dataset")},
            params={"seed": 100},
            name="queued_0",
        )
        q1 = resumed.run(
            DataTransformer,
            inputs={"dataset": resumed.output("queued_0", "dataset")},
            params={"seed": 101},
            name="queued_1",
        )
        assert (q0.step_number, q1.step_number) == (4, 5)
        assert (
            resumed.output("queued_1", "dataset").source.step_run_id == q1.step_run_id
        )
        summary = resumed.finalize()

    assert summary["overall_success"] is True
    assert inspect_failures(str(tmp_path / "delta"), pipeline_run_id=run_id).is_empty()
    _repair_clean(tmp_path)


def test_standalone_pending_and_hidden_pending_and_missing_admission_still_raise(
    tmp_path: Path,
) -> None:
    # A. Standalone PENDING step (no finished RUNNING step ahead of it) must raise.
    standalone_root = tmp_path / "standalone"
    with open_pipeline(standalone_root, "p1") as p1:
        s0 = submit_source(p1, "generate", standalone_root).result()
        run_a = p1.config.pipeline_run_id
    with closing(
        open_configured_store(str(standalone_root / "delta"), writer="seed")
    ) as comm:
        tracker = RetainedStepTracker(comm, run_a)
        opts = tracker.current_state(s0.step_run_id).compute_options_json
        pending_id = uuid4().hex
        tracker.create_attempt(
            StepStartRecord(
                step_run_id=pending_id,
                step_number=1,
                step_name="dangling_pending",
                operation_class="artisan.operations.examples.data_generator.DataGenerator",
                params_json="{}",
                input_refs_json="{}",
                compute_backend="local",
                compute_options_json=opts,
                output_roles_json='["datasets"]',
                output_types_json='{"datasets":"csv"}',
            )
        )
    with pytest.raises(PersistenceIntegrityError) as exc_a:
        _resume(standalone_root, run_a)
    assert pending_id in str(exc_a.value)
    assert "artisan store abandon-step" in str(exc_a.value)

    # B. Hidden PENDING attempt at the same step_number must NOT auto-close!
    hidden_root = tmp_path / "hidden"
    run_b, _ = interrupt_pipeline(
        hidden_root, "group", None, "before_accept", queued_after=1
    )
    with closing(
        open_configured_store(str(hidden_root / "delta"), writer="seed")
    ) as comm:
        tracker = RetainedStepTracker(comm, run_b)
        step0 = next(
            s for s in tracker.load_current_states(run_b) if s.step_number == 0
        )
        hidden_id = uuid4().hex
        tracker.create_attempt(
            StepStartRecord(
                step_run_id=hidden_id,
                step_number=2,
                step_name="hidden_pending",
                operation_class=step0.operation_class,
                params_json=step0.params_json,
                input_refs_json="{}",
                compute_backend="local",
                compute_options_json=step0.compute_options_json,
                output_roles_json='["datasets"]',
                output_types_json='{"datasets":"csv"}',
            )
        )
    with pytest.raises(PersistenceIntegrityError) as exc_b:
        _resume(hidden_root, run_b)
    assert hidden_id in str(exc_b.value)

    # C. RUNNING step without admission must raise and name the step + abandon-step.
    noadm_root = tmp_path / "no_admission"
    with open_pipeline(noadm_root, "p3") as p3:
        s0 = submit_source(p3, "generate", noadm_root).result()
        run_c = p3.config.pipeline_run_id
    with closing(
        open_configured_store(str(noadm_root / "delta"), writer="seed")
    ) as comm:
        tracker = RetainedStepTracker(comm, run_c)
        opts = tracker.current_state(s0.step_run_id).compute_options_json
        running_id = uuid4().hex
        tracker.create_attempt(
            StepStartRecord(
                step_run_id=running_id,
                step_number=1,
                step_name="running_no_admission",
                operation_class="artisan.operations.examples.data_generator.DataGenerator",
                params_json="{}",
                input_refs_json="{}",
                compute_backend="local",
                compute_options_json=opts,
                output_roles_json='["datasets"]',
                output_types_json='{"datasets":"csv"}',
            )
        )
        tracker.transition(running_id, StepStatus.PENDING, StepStatus.RUNNING)
    with pytest.raises(PersistenceIntegrityError) as exc_c:
        _resume(noadm_root, run_c)
    assert running_id in str(exc_c.value)
    assert "without recorded units" in str(exc_c.value)
    assert "artisan store abandon-step" in str(exc_c.value)


def test_crash_during_whole_step_reuse_requires_abandon_and_rerun_reuses_original(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Run 1 succeeds with a cacheable native runner so Run 2 hits whole-step reuse.
    with create_native_pipeline(
        name="original",
        delta_root=tmp_path / "delta",
        staging_root=tmp_path / "staging",
        working_root=tmp_path / "working",
    ) as first:
        first_runner = first.runner
        res1 = first.run(DataGenerator, params={"count": 2, "seed": 19}, name="gen")
        assert res1.status is StepStatus.SUCCEEDED

    # Run 2 hits whole-step reuse and crashes before Phase 4 writes orchestration/units.
    def crash_before_units(stage: str, _table_path: str | None) -> None:
        if stage == "phase3_provenance":
            msg = "died during whole-step reuse before phase4_units"
            raise _SimulatedCrashError(msg)

    second = PipelineManager.create(
        name="reuser",
        delta_root=str(tmp_path / "delta"),
        staging_root=str(tmp_path / "staging"),
        working_root=str(tmp_path / "working"),
        default_step_runner=first_runner,
        skip_cache=False,
        cache_policy=CachePolicy.ALL_SUCCEEDED,
        display=False,
    )
    run2 = second.config.pipeline_run_id
    with monkeypatch.context() as patch:
        patch.setattr(
            RetainedCommitter, "_checkpoint", staticmethod(crash_before_units)
        )
        future = second.submit(
            DataGenerator, params={"count": 2, "seed": 19}, name="gen"
        )
        with pytest.raises(_SimulatedCrashError):
            future.result()
    step_run_id = future.output("datasets").source.step_run_id
    second._committer.close()

    # resume must raise PersistenceIntegrityError naming the step and abandon-step.
    with pytest.raises(PersistenceIntegrityError) as exc_info:
        _resume(tmp_path, run2, default_step_runner=first_runner)
    assert step_run_id in str(exc_info.value)
    assert "unsettled units [0]" in str(exc_info.value)
    assert "artisan store abandon-step" in str(exc_info.value)

    # abandon-step fences the unsettled unit and publishes FAILED.
    abandoned = _abandon(tmp_path, step_run_id)
    assert abandoned.new_status is StepStatus.FAILED
    assert abandoned.adopted_units == 0
    assert abandoned.fenced_units == 1

    # A rerun reuses the original step cleanly without recomputing!
    with PipelineManager.create(
        name="after_abandon",
        delta_root=str(tmp_path / "delta"),
        staging_root=str(tmp_path / "staging"),
        working_root=str(tmp_path / "working"),
        default_step_runner=first_runner,
        skip_cache=False,
        display=False,
    ) as third:
        reused = third.run(DataGenerator, params={"count": 2, "seed": 19}, name="gen")
        assert reused.status is StepStatus.SUCCEEDED
        assert reused.disposition is StepDisposition.CACHE_HIT
    _repair_clean(tmp_path)


# ---------------------------------------------------------------------------
# 4. Every built-in curator after a later commit to the store
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "operation",
    [
        "merge",
        "filter",
        "consolidate",
        "declare_lineage",
        "ingest",
        "ingest_pipeline_step",
    ],
)
def test_every_builtin_curator_adopts_after_later_commit_and_matches_fresh_run(
    tmp_path: Path, operation: str
) -> None:
    ext_source: tuple[str, str] | None = None
    if operation == "ingest_pipeline_step":
        ext_root = tmp_path / "external"
        with open_pipeline(ext_root, "ext") as ext_pipe:
            submit_source(ext_pipe, "generate", ext_root).result()
            ext_source = (str(ext_root / "delta"), ext_pipe.config.pipeline_run_id)

    killed_root = tmp_path / "killed"
    run_id, step_run_id = interrupt_pipeline(
        killed_root,
        operation,
        None,
        "before_accept",
        external_source=ext_source,
    )

    # Commit another unrelated run to the SAME store before resuming the crashed one!
    with open_pipeline(killed_root, "later_commit") as other:
        later = other.run(DataGenerator, params={"count": 1, "seed": 999}, name="later")
        assert later.status is StepStatus.SUCCEEDED

    # Resume adopts the curator seal cleanly!
    with _resume(killed_root, run_id) as resumed:
        adopted = next(s for s in resumed if s.step_run_id == step_run_id)
        assert adopted.status is StepStatus.SUCCEEDED
        assert adopted.duration_seconds is None
    _repair_clean(killed_root)

    # Compare outputs against an uninterrupted fresh run.
    fresh_root = tmp_path / "fresh"
    fresh_root.mkdir()
    shutil.copy(killed_root / "source.csv", fresh_root / "source.csv")
    with open_pipeline(fresh_root, "fresh") as fresh:
        if operation in {"ingest", "ingest_pipeline_step"}:
            if operation == "ingest":
                fresh_step = submit_source(fresh, "ingest", fresh_root).result()
            else:
                assert ext_source is not None
                fresh_step = submit_ingest_pipeline_step(
                    fresh, ext_source[0], ext_source[1]
                ).result()
        else:
            src = submit_source(fresh, operation, fresh_root)
            src.result()
            if operation == "merge":
                fresh_step = submit_merge(fresh, src, "datasets").result()
            elif operation == "filter":
                fresh_step = submit_filter(fresh, src).result()
            elif operation == "consolidate":
                fresh_step = submit_consolidation(fresh, src).result()
            else:
                fresh_step = submit_declare_lineage(fresh, src).result()
        assert fresh_step.status is StepStatus.SUCCEEDED

    step_name = "source" if operation == "ingest" else "selected"
    adopted_ids = sorted(
        read_history(
            str(killed_root / "delta"), pipeline_run_id=run_id, step_name=step_name
        )
        .select("role", "artifact_id")
        .rows()
    )
    fresh_ids = sorted(
        read_history(str(fresh_root / "delta"), step_name=step_name)
        .select("role", "artifact_id")
        .rows()
    )
    assert adopted_ids == fresh_ids
    assert adopted_ids


# ---------------------------------------------------------------------------
# 5. Cancelled after seal, late seal after abandon-step, recover_staging=False
# ---------------------------------------------------------------------------


def test_cancel_after_seal_and_late_seal_after_abandon_never_appear(
    tmp_path: Path,
) -> None:
    # A. Cancel unit 1 after it stages done.json, then resume -> unit 1 must NOT appear.
    root_a = tmp_path / "cancel_after_seal"
    run_id, step_run_id = interrupt_pipeline(root_a, "group", None, "before_accept")
    with closing(open_configured_store(str(root_a / "delta"), writer="cancel")) as comm:
        comm.commit_failed_or_cancelled_units(
            [
                FailedUnitCommit(
                    unit_id=uuid4().hex,
                    pipeline_run_id=run_id,
                    step_run_id=step_run_id,
                    step_number=1,
                    unit_index=1,
                    status="cancelled",
                    match_key=None,
                    recipe_digest="0" * 64,
                    software_digest="0" * 64,
                    software_cacheable=False,
                    read_beyond_inputs=False,
                    input_roles=(),
                    output_roles=(),
                    error="Unit cancelled before controller acceptance",
                )
            ]
        )

    # recover_staging=False adopts nothing!
    with pytest.raises(PersistenceIntegrityError):
        _resume(root_a, run_id, recover_staging=False)

    # resume adopts ONLY unit 0; unit 1 stays cancelled & failed (PARTIAL).
    with _resume(root_a, run_id) as resumed:
        step = resumed[-1]
        assert step.status is StepStatus.PARTIAL
        assert step.succeeded_count == 1
        assert step.failed_count == 1
    assert (
        read_history(
            str(root_a / "delta"), pipeline_run_id=run_id, step_name="group"
        ).height
        == 1
    )

    # B. Write a late seal after abandon-step -> late seal must NOT appear!
    root_b = tmp_path / "late_after_abandon"
    run_b, step_b = interrupt_pipeline(root_b, "group", None, "before_accept")
    # Temporarily move seals aside so abandon-step fences both units.
    saved = tmp_path / "saved_seals"
    shutil.move(str(root_b / "staging"), str(saved))
    (root_b / "staging").mkdir()
    abandoned = _abandon(root_b, step_b)
    assert abandoned.fenced_units == 2
    assert abandoned.new_status is StepStatus.FAILED

    # Now restore seals into staging as if workers finished late after abandon-step.
    shutil.rmtree(root_b / "staging")
    shutil.move(str(saved), str(root_b / "staging"))
    with _resume(root_b, run_b) as resumed_b:
        assert resumed_b[-1].status is StepStatus.FAILED
        assert resumed_b[-1].succeeded_count == 0
    assert (
        read_history(
            str(root_b / "delta"), pipeline_run_id=run_b, step_name="group"
        ).height
        == 0
    )


# ---------------------------------------------------------------------------
# 6. Damaged staged file, mismatched unit directory, malformed & unrelated markers
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("corruption", ["damaged_staged_file", "mismatched_unit_dir"])
def test_damaged_or_mismatched_staged_result_rejected_by_resume_and_reported_by_abandon(
    tmp_path: Path, corruption: str
) -> None:
    run_id, step_run_id = interrupt_pipeline(tmp_path, "group", None, "before_accept")
    step_dir = tmp_path / "staging" / run_id / step_run_id
    markers = sorted(step_dir.glob(f"unit_*/{DONE_FILENAME}"))
    assert len(markers) == 2
    target_dir = markers[0].parent
    if corruption == "damaged_staged_file":
        parquet = next(target_dir.glob("*.parquet"))
        parquet.write_bytes(b"corrupted-parquet-bytes")
        expected_name = target_dir.name
    else:
        relocated = step_dir / "unit_99"
        shutil.move(str(target_dir), str(relocated))
        expected_name = relocated.name

    # resume raises StoreIntegrityError naming the bad/mismatched directory.
    with pytest.raises(StoreIntegrityError) as exc_info:
        _resume(tmp_path, run_id)
    assert expected_name in str(exc_info.value)

    # abandon-step refuses the bad marker, reports refused_seals,
    # fences that unit, and preserves the healthy sibling!
    abandoned = _abandon(tmp_path, step_run_id)
    assert abandoned.new_status is StepStatus.FAILED
    assert abandoned.fenced_units == 1
    assert abandoned.preserved_units == 1
    assert abandoned.refused_seals
    assert expected_name in " ".join(abandoned.refused_seals)


@pytest.mark.parametrize("corruption", ["damaged_staged_file", "mismatched_unit_dir"])
def test_direct_abandon_adopts_healthy_sibling_and_refuses_bad_seal_in_one_call(
    tmp_path: Path, corruption: str
) -> None:
    """Calling abandon-step directly (without prior resume) adopts healthy markers."""
    run_id, step_run_id = interrupt_pipeline(tmp_path, "group", None, "before_accept")
    step_dir = tmp_path / "staging" / run_id / step_run_id
    markers = sorted(step_dir.glob(f"unit_*/{DONE_FILENAME}"))
    assert len(markers) == 2
    target_dir = markers[0].parent
    if corruption == "damaged_staged_file":
        parquet = next(target_dir.glob("*.parquet"))
        parquet.write_bytes(b"corrupted-parquet-bytes")
        expected_name = target_dir.name
    else:
        relocated = step_dir / "unit_99"
        shutil.move(str(target_dir), str(relocated))
        expected_name = relocated.name

    abandoned = _abandon(tmp_path, step_run_id)
    assert abandoned.new_status is StepStatus.FAILED
    assert abandoned.adopted_units == 1
    assert abandoned.preserved_units == 1
    assert abandoned.fenced_units == 1
    assert abandoned.refused_seals
    assert expected_name in " ".join(abandoned.refused_seals)

    with _resume(tmp_path, run_id) as resumed:
        assert resumed[-1].status is StepStatus.FAILED
        assert resumed[-1].succeeded_count == 1
        assert resumed[-1].metadata.get("abandoned_by_operator") is True


def test_malformed_step_done_marker_and_unrelated_unreadable_marker(
    tmp_path: Path,
) -> None:
    # A. Malformed done.json markers inside this step's staging directory block
    # adoption across repeated resume calls and fence all unsettled units in abandon-step.
    bad_root = tmp_path / "malformed"
    run_a, step_a = interrupt_pipeline(bad_root, "group", None, "before_accept")
    for idx in (0, 1):
        unit_dir = unit_staging_directory(bad_root / "staging", run_a, step_a, idx)
        (unit_dir / DONE_FILENAME).write_text(f'{{"step_run_id":"{step_a}"}}')
    for _ in range(2):
        with pytest.raises(StoreIntegrityError, match="unit_0"):
            _resume(bad_root, run_a)
    with closing(open_configured_store(str(bad_root / "delta"))) as check:
        rows = (
            check.scan_table(TablePath.UNITS)
            .filter(pl.col("step_run_id") == step_a)
            .collect()
        )
        assert rows.is_empty()

    abandoned = _abandon(bad_root, step_a)
    assert abandoned.new_status is StepStatus.FAILED
    assert abandoned.adopted_units == 0
    assert abandoned.fenced_units == 2
    assert any("unit_0" in item for item in abandoned.refused_seals)
    with _resume(bad_root, run_a) as resumed_a:
        assert resumed_a[-1].metadata.get("abandoned_by_operator") is True

    # B. An unrelated unreadable done.json in another pipeline's staging directory
    # does NOT block a step whose unsettled units all have valid done.json markers.
    clean_root = tmp_path / "unrelated_unreadable"
    run_b, step_b = interrupt_pipeline(clean_root, "group", None, "before_accept")
    garbage_dir = (
        clean_root / "staging" / "unrelated-pipeline" / "unrelated-step" / "unit_0"
    )
    garbage_dir.mkdir(parents=True)
    (garbage_dir / DONE_FILENAME).write_bytes(b"corrupt-json-garbage")

    with _resume(clean_root, run_b) as resumed_b:
        step = next(s for s in resumed_b if s.step_run_id == step_b)
        assert step.status is StepStatus.SUCCEEDED
        assert step.succeeded_count == 2
    _repair_clean(clean_root)


# ---------------------------------------------------------------------------
# 7. Held lock from another process & simulated filesystem without flock
# ---------------------------------------------------------------------------


def test_held_lock_and_unsupported_flock_refuse_adoption(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A. Another process holding the lock blocks resume with StoreInUseError.
    held_root = tmp_path / "held"
    with competing_writer(held_root, "before group claim") as (process, held):
        with pytest.raises(StoreInUseError):
            _resume(held_root, held["run_id"])
        process.kill()
        process.wait()

    # B. Simulated filesystem without flock skips adoption AND pending auto-close.
    nolock_root = tmp_path / "no_flock"
    run_id, step_run_id = interrupt_pipeline(
        nolock_root, "group", None, "before_accept", queued_after=1
    )

    def reject_flock(*_args: object) -> None:
        raise OSError(errno.ENOLCK, os.strerror(errno.ENOLCK))

    with monkeypatch.context() as patch:
        patch.setattr(fcntl, "flock", reject_flock)
        with pytest.raises(PersistenceIntegrityError) as exc_info:
            _resume(nolock_root, run_id)
        msg = str(exc_info.value)
        assert step_run_id in msg
        assert "does not support file locks" in msg

        # Verify nothing was adopted and the queued PENDING step was NOT closed.
        with closing(open_configured_store(str(nolock_root / "delta"))) as check:
            rows = (
                check.scan_table(TablePath.UNITS)
                .filter(pl.col("step_run_id") == step_run_id)
                .collect()
            )
            assert rows.is_empty()
        steps_df = pl.read_delta(str(nolock_root / "delta/orchestration/steps"))
        queued = steps_df.filter(pl.col("step_name") == "queued_0")
        assert queued["status"].to_list() == ["pending"]

        # abandon-step also skips adoption when flock is unsupported!
        abandoned = _abandon(nolock_root, step_run_id)
        assert abandoned.adopted_units == 0
        assert abandoned.fenced_units == 2
        assert abandoned.new_status is StepStatus.FAILED
