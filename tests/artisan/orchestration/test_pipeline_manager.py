"""Public manager behavior over real admissions and current controller ownership."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest
from fixtures.composition_operations import PredictMeasure, Transform, structure
from fixtures.pipeline_store import pipeline_store, pipeline_tracker
from fixtures.retained_pipeline import NativePipelineRunner

from artisan.operations.curator.ingest_csv import IngestCSV
from artisan.orchestration import PipelineManager, list_runs
from artisan.orchestration.engine.current_outputs import read_current_step_outputs
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.worker_ownership import OwnershipState
from artisan.schemas.orchestration.step_lifecycle import StepDisposition, StepStatus
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.schemas.specs.input_models import PreprocessInput


class _FailingTransform(Transform):
    name = "public_failing_transform"

    def preprocess(self, inputs: PreprocessInput) -> dict[str, object]:
        message = "authored preprocessing failure"
        raise ValueError(message)


def _pipeline(tmp_path: Path) -> tuple[PipelineManager, NativePipelineRunner]:
    pipeline = PipelineManager.create(
        "public-manager",
        str(tmp_path / "manager-store"),
        str(tmp_path / "staging"),
        working_root=str(tmp_path / "work"),
    )
    runner = NativePipelineRunner()
    pipeline.runner = runner
    return pipeline, runner


def test_list_runs_reuses_manager_binding_with_fresh_history(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from artisan.storage.io import retained_store

    pipeline, _ = _pipeline(tmp_path)
    tracker = pipeline_tracker(pipeline)
    record = StepStartRecord(
        step_run_id="a" * 32,
        step_number=1,
        step_name="synthetic-step",
        operation_class="synthetic.Operation",
        params_json="{}",
        input_refs_json="{}",
        compute_backend="local",
        compute_options_json="{}",
        output_roles_json="[]",
        output_types_json="{}",
    )
    with pipeline, monkeypatch.context() as scoped:
        scoped.setattr(
            retained_store,
            "_bind_retained_store",
            lambda *args, **kwargs: pytest.fail("Another store was opened"),
        )
        assert pipeline.list_runs().is_empty()
        tracker.create_attempt(record)
        assert pipeline.list_runs()["last_status"].to_list() == ["pending"]
        tracker.skip_pending(record.step_run_id)
        history = pipeline.list_runs()
        assert history["last_status"].to_list() == ["skipped"]
    assert history.equals(list_runs(pipeline.config.delta_root))


def test_explicit_default_instance_and_composite_share_public_submission(
    tmp_path: Path,
) -> None:
    pipeline, runner = _pipeline(tmp_path)
    with pipeline:
        first = pipeline.run(
            definition=PredictMeasure, inputs={"structure": [structure(0)]}
        )
        second = pipeline.submit(
            definition=Transform, inputs={"structure": first.output("structure")}
        ).result()
        assert first.status == second.status == StepStatus.SUCCEEDED
        assert pipeline.runner is runner
        assert runner.resolutions == 2
        assert pipeline.current_step == 2
        assert [item.step_run_id for item in pipeline] == [
            first.step_run_id,
            second.step_run_id,
        ]
        assert len(pipeline) == 2
    assert pipeline.ownership_state() == OwnershipState.CLOSED


def test_failed_science_is_recorded_and_independent_work_continues(
    tmp_path: Path,
) -> None:
    pipeline, _ = _pipeline(tmp_path)
    with pipeline:
        failed = pipeline.run(_FailingTransform, inputs={"structure": [structure(0)]})
        independent = pipeline.run(Transform, inputs={"structure": [structure(1)]})
        assert failed.status == StepStatus.FAILED
        assert failed.failed_count == failed.total_count == 1
        assert "authored preprocessing failure" in failed.error
        assert (
            read_current_step_outputs(pipeline_store(pipeline), failed.step_run_id)
            == ()
        )
        assert independent.status == StepStatus.SUCCEEDED
        state = pipeline_tracker(pipeline).current_state(failed.step_run_id)
        assert state.status == StepStatus.FAILED
        assert state.step_name == _FailingTransform.name
        assert pipeline[0] == failed
        assert pipeline[1] == independent
        assert not pipeline
    summary = pipeline.finalize()
    assert summary is pipeline.finalize()
    assert summary["total_steps"] == 2
    assert not summary["overall_success"]


def test_failed_predecessor_resolves_without_reusing_earlier_outputs(
    tmp_path: Path,
) -> None:
    pipeline, runner = _pipeline(tmp_path)
    with pipeline:
        failed = pipeline.submit(
            _FailingTransform, inputs={"structure": [structure(0)]}
        )
        dependent = pipeline.submit(
            Transform, inputs={"structure": failed.output("structure")}
        )
        assert failed.result().status == StepStatus.FAILED
        skipped = dependent.result()
        assert skipped.status == StepStatus.SKIPPED
        assert runner.resolutions == 1
        assert (
            pipeline_tracker(pipeline).current_state(skipped.step_run_id).status
            == StepStatus.SKIPPED
        )
        assert (
            read_current_step_outputs(pipeline_store(pipeline), skipped.step_run_id)
            == ()
        )


@pytest.mark.parametrize("bad_input", ["missing", "directory", "mixed"])
def test_invalid_raw_input_set_publishes_no_partial_registration(
    tmp_path: Path, bad_input: str
) -> None:
    valid = tmp_path / "valid.csv"
    valid.write_text("value\n1\n")
    directory = tmp_path / "directory"
    directory.mkdir()
    missing = tmp_path / "missing.csv"
    paths = {
        "missing": [str(missing)],
        "directory": [str(directory)],
        "mixed": [str(valid), str(missing)],
    }[bad_input]
    pipeline, runner = _pipeline(tmp_path)
    with pipeline:
        failed = pipeline.run(IngestCSV, inputs=paths)
        assert failed.status == StepStatus.FAILED
        assert runner.resolutions == 0
        assert (
            pipeline_store(pipeline)
            .scan_table(TablePath.ARTIFACT_INDEX)
            .collect()
            .is_empty()
        )
        assert (
            read_current_step_outputs(pipeline_store(pipeline), failed.step_run_id)
            == ()
        )


def test_valid_raw_inputs_are_registered_and_curator_cache_keeps_source(
    tmp_path: Path,
) -> None:
    source = tmp_path / "source.csv"
    source.write_text("value\n7\n")
    pipeline, _ = _pipeline(tmp_path)
    with pipeline:
        first = pipeline.run(IngestCSV, inputs=[str(source)])
        cached = pipeline.run(IngestCSV, inputs=[str(source)])
        assert first.status == cached.status == StepStatus.SUCCEEDED
        assert cached.disposition == StepDisposition.CACHE_HIT
        assert first.disposition == StepDisposition.EXECUTED
        first_items = [
            item
            for role in read_current_step_outputs(
                pipeline_store(pipeline), first.step_run_id
            )
            for item in role.occurrences
        ]
        cached_items = [
            item
            for role in read_current_step_outputs(
                pipeline_store(pipeline), cached.step_run_id
            )
            for item in role.occurrences
        ]
        assert len(first_items) == len(cached_items) == 1
        assert first_items[0].artifact == cached_items[0].artifact
        units = (
            pipeline_store(pipeline)
            .scan_table(TablePath.UNITS)
            .filter(pl.col("step_run_id") == cached.step_run_id)
            .collect()
        )
        assert units["reused_from_unit_id"].to_list() == [
            first_items[0].reference.unit_id
        ]


def test_invalid_creator_role_rejects_before_raw_input_registration(
    tmp_path: Path,
) -> None:
    source = tmp_path / "source.csv"
    source.write_text("value\n7\n")
    pipeline, runner = _pipeline(tmp_path)
    with pipeline:
        with pytest.raises(ValueError, match="missing required or undeclared roles"):
            pipeline.run(Transform, inputs=[str(source)])
        assert pipeline.current_step == 0
        assert not pipeline_tracker(pipeline).load_current_states(
            pipeline.config.pipeline_run_id
        )
        assert runner.resolutions == 0
        assert (
            pipeline_store(pipeline)
            .scan_table(TablePath.ARTIFACT_INDEX)
            .collect()
            .is_empty()
        )


@pytest.mark.parametrize("finalize", [False, True])
def test_closed_manager_rejects_new_work_without_new_pending_attempt(
    tmp_path: Path, finalize: bool
) -> None:
    pipeline, runner = _pipeline(tmp_path)
    if finalize:
        summary = pipeline.finalize()
        assert not summary["overall_success"]
        assert summary["total_steps"] == 0
    else:
        pipeline.close()
    with pytest.raises(RuntimeError, match="closed"):
        pipeline.submit(Transform, inputs={"structure": [structure(0)]})
    assert pipeline.current_step == 0
    assert not pipeline_tracker(pipeline).load_current_states(
        pipeline.config.pipeline_run_id
    )
    assert runner.resolutions == 0


def test_pipeline_run_accepts_string_failure_policy(
    tmp_path: Path,
) -> None:
    pipeline, _ = _pipeline(tmp_path)
    with pipeline:
        result = pipeline.run(
            Transform,
            inputs={"structure": [structure(0)]},
            failure_policy="continue",
        )
        assert result.status == StepStatus.SUCCEEDED


def test_pipeline_run_id_property_and_finalize_summary(tmp_path: Path) -> None:
    pipeline, _ = _pipeline(tmp_path)
    assert pipeline.pipeline_run_id == pipeline.config.pipeline_run_id
    with pipeline:
        pipeline.run(Transform, inputs={"structure": [structure(0)]})
    summary = pipeline.finalize()
    assert summary["pipeline_run_id"] == pipeline.pipeline_run_id


def test_exit_after_finalize_with_exception_does_not_cancel_or_warn(
    tmp_path: Path, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    import logging

    monkeypatch.setattr(logging.getLogger("artisan"), "propagate", True)
    pipeline, _ = _pipeline(tmp_path)
    cancelled = False

    def fail_if_called() -> tuple[object, ...]:
        nonlocal cancelled
        cancelled = True
        msg = "cancel() must not be called after finalize()"
        raise AssertionError(msg)

    monkeypatch.setattr(pipeline, "cancel", fail_if_called)
    with (
        caplog.at_level(logging.WARNING),
        pytest.raises(RuntimeError, match="post-finalize boom"),
        pipeline,
    ):
        pipeline.run(Transform, inputs={"structure": [structure(0)]})
        summary = pipeline.finalize()
        assert summary["pipeline_run_id"] == pipeline.pipeline_run_id
        msg = "post-finalize boom"
        raise RuntimeError(msg)
    assert not cancelled
    assert "cancellation requested" not in caplog.text


def test_pipeline_manager_runner_session_lifecycle_and_keyboard_interrupt_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import gc

    from artisan.orchestration.runners.assignment import (
        ManagedWorkerRunner,
        RunnerSession,
        active_runner_session,
    )

    events: list[str] = []

    class _FakeSession:
        def __init__(self) -> None:
            self.closed = False
            self.idle_closed = 0
            self.close_calls = 0

        def ownership_state(self) -> OwnershipState:
            return OwnershipState.CLOSED if self.closed else OwnershipState.PENDING

        def close_idle(self) -> OwnershipState:
            self.idle_closed += 1
            events.append("close_idle")
            return self.ownership_state()

        def close(self) -> OwnershipState:
            self.close_calls += 1
            self.closed = True
            events.append("close")
            return OwnershipState.CLOSED

    class _PooledNativeRunner(NativePipelineRunner):
        def __init__(self) -> None:
            super().__init__()
            self.sessions: list[_FakeSession] = []
            self.seen_sessions: list[RunnerSession | None] = []

        def create_pipeline_session(self) -> RunnerSession:
            session = _FakeSession()
            self.sessions.append(session)
            return session

        def launch(self, assignments, *, software, dispatch):
            self.seen_sessions.append(active_runner_session())
            return super().launch(assignments, software=software, dispatch=dispatch)

    assert isinstance(_PooledNativeRunner(), ManagedWorkerRunner)

    # 1. Normal lifecycle + close_idle_workers() + KeyboardInterrupt during drain_request().
    runner = _PooledNativeRunner()
    pipeline = PipelineManager.create(
        "session-lifecycle",
        str(tmp_path / "store1"),
        str(tmp_path / "staging1"),
        working_root=str(tmp_path / "work1"),
        default_step_runner=runner,
    )
    assert pipeline.runner is runner
    pipeline.run(Transform, inputs={"structure": [structure(0)]})
    assert len(runner.sessions) == 1
    session = runner.sessions[0]
    assert runner.seen_sessions == [session]
    assert pipeline.ownership_state() == OwnershipState.PENDING
    pipeline.close_idle_workers()
    assert session.idle_closed == 1

    # Simulate drain_request() raising KeyboardInterrupt during _close_workers().
    class _InterruptSignals:
        unknown = False

        def check_pending(self, *, waiting: bool = False) -> None:
            return None

        def drain_request(self) -> None:
            raise KeyboardInterrupt

        def release(self) -> None:
            return None

    pipeline._signals = _InterruptSignals()  # type: ignore[assignment]
    with pytest.raises(KeyboardInterrupt):
        pipeline.close()
    assert session.closed is True
    assert session.close_calls == 1
    assert pipeline.ownership_state() == OwnershipState.CLOSED
    # Second close (with signals cleared) is idempotent and releases store cleanly.
    pipeline._signals = None
    pipeline.close()
    assert session.close_calls == 2

    # 2. weakref.finalize closes session if caller omits close()/finalize().
    runner_gc = _PooledNativeRunner()
    pm_gc = PipelineManager.create(
        "session-gc",
        str(tmp_path / "store2"),
        str(tmp_path / "staging2"),
        working_root=str(tmp_path / "work2"),
        default_step_runner=runner_gc,
    )
    pm_gc.run(Transform, inputs={"structure": [structure(0)]})
    gc_session = runner_gc.sessions[0]
    assert not gc_session.closed
    del pm_gc
    gc.collect()
    assert gc_session.closed is True

    # 3. Non-ManagedWorkerRunner stays untouched (no sessions created).
    plain_pipeline, plain_runner = _pipeline(tmp_path / "plain")
    assert not isinstance(plain_runner, ManagedWorkerRunner)
    with plain_pipeline:
        plain_pipeline.run(Transform, inputs={"structure": [structure(0)]})
        assert plain_pipeline._runner_sessions == {}
    assert plain_pipeline.ownership_state() == OwnershipState.CLOSED
