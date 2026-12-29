"""Integration tests for adopting verified sealed results after a controller crash."""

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
from artisan.schemas.enums import CachePolicy, FailurePolicy
from artisan.schemas.execution.assignment import (
    AssignmentAttempt,
    DeliveryIdentity,
    SealedDelivery,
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
    FailedScientificExecutionSource,
    read_execution_source,
)
from artisan.storage.io.repair import repair_store
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_seal import RETAINED_SEAL_FILENAME
from artisan.storage.io.retained_store import open_configured_store
from artisan.visualization import (
    inspect_failures,
    read_history,
)
from artisan.visualization.inspect import diagnose_run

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


def _repair_clean(root: Path, *, allow_unplanned: bool = False) -> None:
    report = repair_store(
        delta_root=str(root / "delta"),
        staging_root=str(root / "staging"),
        fs=LocalFileSystem(),
        apply=False,
    )
    assert not report.blocking, report.blocking_items
    unexpected = [
        (item.evidence_id, item.classification, item.detail)
        for item in report.items
        if item.classification not in {"complete", "abandoned"}
        and not (allow_unplanned and item.classification == "unplanned")
    ]
    assert not unexpected, unexpected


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
        future: Future[SealedDelivery],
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

    def result(self, timeout: float | None = None) -> SealedDelivery:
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
        committer: RetainedCommitter,
        *,
        outcomes: dict[int, str],
        on_before_accept: Any = None,
    ) -> None:
        super().__init__(committer)
        self.outcomes = outcomes
        self.on_before_accept = on_before_accept
        self.sealed: dict[int, SealedDelivery] = {}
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
                if mode == "seal_only":
                    fut: Future[SealedDelivery] = Future()
                    handles.append(
                        _ScriptedHandle(assignment.attempt, fut, closed=False)
                    )
                else:
                    handles.append(real_handle)
            elif mode == "raise":
                delivery = DeliveryIdentity.new(assignment.attempt)
                self.failed_deliveries[idx] = delivery
                fut = Future()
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
    step_run_id_box: list[str] = []

    orig_publish = RetainedStepResults.publish_step_result
    orig_accept_group = RetainedCommitter.accept_group
    accept_calls = 0

    def abort_publish(
        self: RetainedStepResults, step_run_id: str, **kwargs: Any
    ) -> Any:
        step_run_id_box.append(step_run_id)
        if kill_at == "before_publish":
            msg = "controller died before publish"
            raise _SimulatedCrashError(msg)
        return orig_publish(self, step_run_id, **kwargs)

    def abort_accept(self: RetainedCommitter, receipts: Any, **kwargs: Any) -> Any:
        nonlocal accept_calls
        accept_calls += 1
        if kill_at == "before_second_accept" and accept_calls == 2:
            msg = "controller died before second accept"
            raise _SimulatedCrashError(msg)
        if kill_at == "before_first_accept":
            msg = "controller died before first accept"
            raise _SimulatedCrashError(msg)
        return orig_accept_group(self, receipts, **kwargs)

    # Also stop dispatch loop once all non-running units are observed when some are seal_only/unsealed.
    orig_sleep = time.sleep
    unsealed_or_sealed = {
        idx
        for idx, mode in runner.outcomes.items()
        if mode in {"seal_only", "unsealed"}
    }

    def crash_on_wait(seconds: float) -> None:
        if (
            kill_at == "mid_dispatch"
            and unsealed_or_sealed
            and all(
                idx in runner.sealed
                for idx, mode in runner.outcomes.items()
                if mode == "seal_only"
            )
        ):
            msg = "controller died mid-dispatch"
            raise _SimulatedCrashError(msg)
        orig_sleep(seconds)

    with monkeypatch.context() as patch:
        patch.setattr(RetainedStepResults, "publish_step_result", abort_publish)
        patch.setattr(RetainedCommitter, "accept_group", abort_accept)
        if kill_at == "mid_dispatch":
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
    committer = pipeline._committer
    # Unit 0: accepted before crash
    # Unit 1: raised AssignmentExecutionError (with failed_delivery) before crash
    # Unit 2: sealed on disk, uncollected
    # Unit 3: still running (unsealed)
    runner = _ScriptedUnitRunner(
        committer,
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

    # Unit 2's adopted seal stayed accepted in the journal!
    with closing(open_configured_store(str(tmp_path / "delta"))) as check:
        journal_states = check.journal.all_states()
        by_unit = {
            s.attempt.assignment.unit_index: s
            for s in journal_states
            if s.attempt.assignment.step_run_id == step_run_id
        }
        assert by_unit[0].winner is not None
        assert by_unit[1].cancelled
        assert by_unit[1].failed_delivery == runner.failed_deliveries[1]
        assert by_unit[2].winner is not None
        assert by_unit[3].winner is None
        assert not by_unit[3].cancelled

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
    assert "Abandoned by operator" in unit_rows[0]["error"]
    with closing(open_configured_store(str(tmp_path / "delta"))) as check:
        src = read_execution_source(check, runner.failed_deliveries[1].delivery_id)
        assert isinstance(src, FailedScientificExecutionSource)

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
    committer = pipeline._committer
    # Unit 0: accepted before crash; Unit 1: raised before crash; Unit 2: sealed before crash.
    # Under FAIL_FAST, crash right before _cancel_live fences unit 2 so unit 2 stays
    # unsettled and gets adopted by resume/abandon-step (proving FAIL_FAST still publishes FAILED).
    runner = _ScriptedUnitRunner(
        committer,
        outcomes={0: "succeed", 1: "raise", 2: "seal_only"},
    )
    if policy is FailurePolicy.FAIL_FAST:

        def crash_before_cancel_live(self: UnitStep, **_kwargs: Any) -> Any:
            msg = "died before fail_fast _cancel_live"
            raise _SimulatedCrashError(msg)

        monkeypatch.setattr(UnitStep, "_cancel_live", crash_before_cancel_live)
    run_id, step_run_id = _kill_after_step_loop(
        pipeline,
        runner,
        failure_policy=policy,
        max_workers=3,
        kill_at="mid_dispatch",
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
    diag_report = diagnose_run(str(tmp_path / "delta"), run_id)
    assert len(diag_report.failed_steps) == 1
    assert "unit 1 authored failure" in diag_report.failed_steps[0]["error"]
    with closing(open_configured_store(str(tmp_path / "delta"))) as check:
        src = read_execution_source(check, runner.failed_deliveries[1].delivery_id)
        assert isinstance(src, FailedScientificExecutionSource)
    _repair_clean(tmp_path)


# ---------------------------------------------------------------------------
# 2. Infrastructure failures, 3 worker crashes, dropped pending, _fence_unclaimed
# ---------------------------------------------------------------------------


def test_unit_infra_error_and_dropped_pending_under_continue_survive_crash(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run_id, pipeline = _seed_datasets(tmp_path, count=4)
    committer = pipeline._committer
    # max_workers=2: pack 0 has unit 0 (infra error) and pack 1 has unit 1 (seal_only);
    # units 2 and 3 stay in `pending` and are dropped durably when unit 0 fails!
    runner = _ScriptedUnitRunner(
        committer,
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
    committer = pipeline._committer
    # All 4 units launch at once (no pending units left!):
    # units 0, 1, 2 crash; unit 3 seals cleanly on disk!
    runner = _ScriptedUnitRunner(
        committer,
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
    committer = pipeline._committer
    runner = _ScriptedUnitRunner(
        committer,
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


def test_crash_between_fence_unclaimed_and_cancellation_requested_does_not_adopt(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    run_id, pipeline = _seed_datasets(tmp_path, count=2)
    committer = pipeline._committer
    runner = _ScriptedUnitRunner(committer, outcomes={0: "succeed", 1: "succeed"})

    orig_fence = UnitStep._fence_unclaimed

    def crash_after_fence(self: UnitStep, receipts: Any, failures: Any) -> Any:
        orig_fence(self, receipts, failures)
        msg = "died between _fence_unclaimed and REQUESTED"
        raise _SimulatedCrashError(msg)

    def trigger_user_cancel_before_accept(
        self: RetainedCommitter, receipts: Any, **kwargs: Any
    ) -> Any:
        check = kwargs.get("check_cancelled")
        # Simulate user cancellation flag set before REQUESTED was persisted.
        if check is not None:
            step_obj = getattr(check, "__self__", None)
            if step_obj is not None:
                step_obj._user_cancelled = True
            check()
        return ()

    with monkeypatch.context() as patch:
        patch.setattr(UnitStep, "_fence_unclaimed", crash_after_fence)
        patch.setattr(
            RetainedCommitter, "accept_group", trigger_user_cancel_before_accept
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

    # Step has cancellation_status=None in STEPS, but cancel_kind="step_cancel" in journal.
    with pytest.raises(PersistenceIntegrityError, match="unresolved cancellation"):
        _resume(tmp_path, run_id, default_step_runner=pipeline.runner)

    # abandon-step must skip adoption and publish FAILED with abandon_error.
    abandoned = _abandon(tmp_path, step_run_id)
    assert abandoned.adopted_units == 0
    assert abandoned.new_status is StepStatus.FAILED
    assert (
        _resume(tmp_path, run_id, default_step_runner=pipeline.runner).finalize()[
            "overall_success"
        ]
        is False
    )
    _repair_clean(tmp_path, allow_unplanned=True)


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
    assert "without step admission" in str(exc_c.value)
    assert "artisan store abandon-step" in str(exc_c.value)


def test_crash_at_reuse_fenced_requires_abandon_and_rerun_reuses_original(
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

    # Run 2 hits whole-step reuse and crashes right at `reuse_fenced`.
    def crash_at_reuse_fenced(_self: RetainedStepResults, reached: str) -> None:
        if reached == "reuse_fenced":
            msg = "died at reuse_fenced"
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
        patch.setattr(RetainedStepResults, "_checkpoint", crash_at_reuse_fenced)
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
    assert "whole-step reuse" in str(exc_info.value)
    assert "artisan store abandon-step" in str(exc_info.value)

    # abandon-step always publishes FAILED with abandon_error for whole_step_reuse.
    abandoned = _abandon(tmp_path, step_run_id)
    assert abandoned.new_status is StepStatus.FAILED
    assert abandoned.adopted_units == 0
    assert abandoned.fenced_units == 0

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
    # A. Cancel unit 1 after it seals, then resume -> unit 1's result must NOT appear.
    root_a = tmp_path / "cancel_after_seal"
    run_id, step_run_id = interrupt_pipeline(root_a, "group", None, "before_accept")
    with closing(open_configured_store(str(root_a / "delta"), writer="cancel")) as comm:
        states = [
            s
            for s in comm.journal.all_states()
            if s.attempt.assignment.step_run_id == step_run_id
        ]
        unit1 = next(s for s in states if s.attempt.assignment.unit_index == 1)
        comm.journal.cancel(
            unit1.attempt,
            reason="Unit cancelled before controller acceptance",
            kind="failure",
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
# 6. Damaged sealed file, damaged referenced stored input, copied seal
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("corruption", ["damaged_seal_file", "copied_seal"])
def test_damaged_or_copied_seal_rejected_by_resume_and_reported_by_abandon(
    tmp_path: Path, corruption: str
) -> None:
    run_id, step_run_id = interrupt_pipeline(tmp_path, "group", None, "before_accept")
    seals = sorted((tmp_path / "staging").glob(f"*/{RETAINED_SEAL_FILENAME}"))
    assert len(seals) == 2
    target_dir = seals[0].parent
    if corruption == "damaged_seal_file":
        parquet = next(target_dir.glob("*.parquet"))
        parquet.write_bytes(b"corrupted-parquet-bytes")
        expected_names = [target_dir.name]
    else:
        copy_dir = tmp_path / "staging" / "copied-second-folder"
        shutil.copytree(target_dir, copy_dir)
        expected_names = [target_dir.name, "copied-second-folder"]

    # resume raises StoreIntegrityError naming the bad/duplicate seal(s).
    with pytest.raises(StoreIntegrityError) as exc_info:
        _resume(tmp_path, run_id)
    for name in expected_names:
        assert name in str(exc_info.value)

    # abandon-step refuses the damaged/duplicate seal(s), reports refused_seals,
    # cancels that unit, and preserves the healthy sibling!
    abandoned = _abandon(tmp_path, step_run_id)
    assert abandoned.new_status is StepStatus.FAILED
    assert abandoned.fenced_units == 1
    assert abandoned.preserved_units == 1
    assert abandoned.refused_seals
    joined = " ".join(abandoned.refused_seals)
    for name in expected_names:
        assert name in joined


def test_damaged_referenced_stored_input_refused_on_adoption(tmp_path: Path) -> None:
    """Any path accepting a result must verify referenced stored inputs."""
    run_id, step_run_id = interrupt_pipeline(
        tmp_path, "consolidate", None, "before_accept"
    )
    # Damage one of the referenced stored appendable files under files/!
    managed_files = sorted(
        path for path in (tmp_path / "files").rglob("*") if path.is_file()
    )
    assert managed_files
    managed_files[0].write_bytes(b"corrupted-stored-input")

    # resume MUST refuse the seal with StoreIntegrityError!
    with pytest.raises(StoreIntegrityError) as exc_info:
        _resume(tmp_path, run_id)
    assert str(exc_info.value)
    # And the unit must NOT have been claimed in the journal!
    with closing(open_configured_store(str(tmp_path / "delta"))) as check:
        states = [
            s
            for s in check.journal.all_states()
            if s.attempt.assignment.step_run_id == step_run_id
        ]
        assert len(states) == 1
        assert states[0].winner is None

    # abandon-step must also refuse because the store itself has a damaged carrier.
    with pytest.raises(StoreIntegrityError, match="Managed retained carrier changed"):
        _abandon(tmp_path, step_run_id)


def test_damaged_referenced_stored_input_refused_after_unit_commit_before_step_plan(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Finishing already-committed units before StepResultPlan must verify stored inputs."""
    from artisan.operations.curator import Merge
    from artisan.operations.examples import AppendableGenerator
    from artisan.storage.io.step_result_plan import read_step_result_plan

    # Run 1 produces managed AppendableArtifact carriers under files/.
    with open_pipeline(tmp_path, "producer") as producer:
        gen = producer.run(
            AppendableGenerator,
            params={"count": 4, "num_files": 2, "seed": 7},
            name="gen",
        )
        assert gen.status is StepStatus.SUCCEEDED
        producer_run_id = producer.config.pipeline_run_id
    run1_files = sorted(
        path for path in (tmp_path / "files").rglob("*") if path.is_file()
    )
    assert run1_files

    # Run 2 runs Merge referencing Run 1's outputs and crashes after unit commit
    # completes in LOGICAL_COMMITS, right before StepResultPlan is written.
    consumer = open_pipeline(tmp_path, "consumer")
    consumer_run_id = consumer.config.pipeline_run_id
    source_out = consumer.get_step(0, pipeline_run_id=producer_run_id).output("records")

    def crash_before_step_plan(
        _self: RetainedStepResults, _step_run_id: str, **_kwargs: Any
    ) -> Any:
        msg = "controller died after unit commit before StepResultPlan"
        raise _SimulatedCrashError(msg)

    with monkeypatch.context() as patch:
        patch.setattr(
            RetainedStepResults, "publish_step_result", crash_before_step_plan
        )
        future = consumer.submit(
            Merge,
            inputs={"left": source_out, "right": source_out},
            name="merged",
        )
        with pytest.raises(_SimulatedCrashError):
            future.result()
    step_run_id = future.output("merged").source.step_run_id
    consumer._committer.close()

    with closing(open_configured_store(str(tmp_path / "delta"))) as check:
        assert read_step_result_plan(check.delta_root, step_run_id, check.fs) is None
        states = [
            s
            for s in check.journal.all_states()
            if s.attempt.assignment.step_run_id == step_run_id
        ]
        assert len(states) == 1
        assert states[0].winner is not None
        owner = f"retained_result:{states[0].attempt.assignment.assignment_id}"
        controls = check._controls().filter(pl.col("logical_commit_id") == owner)
        assert controls["state"].to_list() == ["complete"]

    # Corrupt ONLY Run 1's stored input carrier (Run 2 wrote no carriers of its own).
    run1_files[0].write_bytes(b"corrupted-stored-input")

    with pytest.raises(StoreIntegrityError, match="Selected full carrier changed"):
        _resume(tmp_path, consumer_run_id)

    with closing(open_configured_store(str(tmp_path / "delta"))) as check:
        assert read_step_result_plan(check.delta_root, step_run_id, check.fs) is None
    steps_df = pl.read_delta(str(tmp_path / "delta/orchestration/steps")).filter(
        pl.col("step_run_id") == step_run_id
    )
    assert "succeeded" not in steps_df["status"].to_list()


@pytest.mark.parametrize("corruption", ["damaged_seal_file", "copied_seal"])
def test_direct_abandon_adopts_healthy_sibling_and_refuses_bad_seal_in_one_call(
    tmp_path: Path, corruption: str
) -> None:
    """Calling abandon-step directly (without prior resume) adopts healthy seals."""
    run_id, step_run_id = interrupt_pipeline(tmp_path, "group", None, "before_accept")
    seals = sorted((tmp_path / "staging").glob(f"*/{RETAINED_SEAL_FILENAME}"))
    assert len(seals) == 2
    target_dir = seals[0].parent
    if corruption == "damaged_seal_file":
        parquet = next(target_dir.glob("*.parquet"))
        parquet.write_bytes(b"corrupted-parquet-bytes")
        expected_names = [target_dir.name]
    else:
        copy_dir = tmp_path / "staging" / "copied-second-folder"
        shutil.copytree(target_dir, copy_dir)
        expected_names = [target_dir.name, "copied-second-folder"]

    abandoned = _abandon(tmp_path, step_run_id)
    assert abandoned.new_status is StepStatus.FAILED
    assert abandoned.adopted_units == 1
    assert abandoned.preserved_units == 1
    assert abandoned.fenced_units == 1
    assert abandoned.refused_seals
    joined = " ".join(abandoned.refused_seals)
    for name in expected_names:
        assert name in joined

    with _resume(tmp_path, run_id) as resumed:
        assert resumed[-1].status is StepStatus.FAILED
        assert resumed[-1].succeeded_count == 1
        assert resumed[-1].metadata.get("abandoned_by_operator") is True


def test_malformed_step_seal_without_unit_index_and_unrelated_unreadable_seal(
    tmp_path: Path,
) -> None:
    # A. Malformed seal naming this step_run_id without unit_index blocks adoption
    # across repeated resume calls and fences all unsettled units in abandon-step.
    bad_root = tmp_path / "malformed"
    run_a, step_a = interrupt_pipeline(bad_root, "group", None, "before_accept")
    malformed_dir = bad_root / "staging" / "ambiguous-step-seal"
    malformed_dir.mkdir(parents=True)
    (malformed_dir / RETAINED_SEAL_FILENAME).write_text(
        f'{{"completion":{{"delivery":{{"attempt":{{"assignment":{{"step_run_id":"{step_a}"}}}}}}}}}}'
    )
    for _ in range(2):
        with pytest.raises(StoreIntegrityError, match="ambiguous-step-seal"):
            _resume(bad_root, run_a)
    with closing(open_configured_store(str(bad_root / "delta"))) as check:
        states = [
            s
            for s in check.journal.all_states()
            if s.attempt.assignment.step_run_id == step_a
        ]
        assert all(s.winner is None for s in states)

    abandoned = _abandon(bad_root, step_a)
    assert abandoned.new_status is StepStatus.FAILED
    assert abandoned.adopted_units == 0
    assert abandoned.fenced_units == 2
    assert any("ambiguous-step-seal" in item for item in abandoned.refused_seals)
    with _resume(bad_root, run_a) as resumed_a:
        assert resumed_a[-1].metadata.get("abandoned_by_operator") is True

    # B. An unrelated unreadable seal in shared staging_root does NOT block a step
    # whose unsettled units all have valid seals.
    clean_root = tmp_path / "unrelated_unreadable"
    run_b, step_b = interrupt_pipeline(clean_root, "group", None, "before_accept")
    garbage_dir = clean_root / "staging" / "unrelated-corrupt-seal"
    garbage_dir.mkdir(parents=True)
    (garbage_dir / RETAINED_SEAL_FILENAME).write_bytes(b"corrupt-json-garbage")

    with _resume(clean_root, run_b) as resumed_b:
        step = next(s for s in resumed_b if s.step_run_id == step_b)
        assert step.status is StepStatus.SUCCEEDED
        assert step.succeeded_count == 2
    _repair_clean(clean_root, allow_unplanned=True)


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
            states = [
                s
                for s in check.journal.all_states()
                if s.attempt.assignment.step_run_id == step_run_id
            ]
            assert all(s.winner is None for s in states)
        steps_df = pl.read_delta(str(nolock_root / "delta/orchestration/steps"))
        queued = steps_df.filter(pl.col("step_name") == "queued_0")
        assert queued["status"].to_list() == ["pending"]

        # abandon-step also skips adoption when flock is unsupported!
        abandoned = _abandon(nolock_root, step_run_id)
        assert abandoned.adopted_units == 0
        assert abandoned.fenced_units == 2
        assert abandoned.new_status is StepStatus.FAILED
