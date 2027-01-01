"""Public asynchronous submission preserves pending work, outputs and failures."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from fixtures.composition_operations import Transform, coordinate, structure
from fixtures.pipeline_store import pipeline_store
from fixtures.retained_pipeline import NativePipelineRunner

from artisan.composites.base.compiled import CompiledPlan
from artisan.orchestration import PipelineManager, StepFuture
from artisan.orchestration.engine.current_outputs import read_current_step_outputs
from artisan.orchestration.engine.pipeline_submission import CapturedStepRequest
from artisan.schemas.enums import TablePath
from artisan.schemas.orchestration.step_lifecycle import StepDisposition, StepStatus
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.specs.input_models import PreprocessInput
from artisan.storage.core.step_history import read_step_attempt, read_step_history


@pytest.fixture
def pipeline(
    tmp_path: Path,
) -> Iterator[tuple[PipelineManager, NativePipelineRunner]]:
    with PipelineManager.create(
        "async-submission",
        delta_root=str(tmp_path / "delta"),
        staging_root=str(tmp_path / "staging"),
        working_root=str(tmp_path / "work"),
    ) as manager:
        runner = NativePipelineRunner()
        try:
            yield manager, runner
        finally:
            runner.release.set()


def test_pending_future_exposes_output_and_timeout_before_completion(
    pipeline: tuple[PipelineManager, NativePipelineRunner],
) -> None:
    manager, runner = pipeline
    runner.release.clear()
    future = manager.submit(
        Transform, inputs={"structure": [structure(0)]}, step_runner=runner
    )
    assert isinstance(future, StepFuture)
    assert runner.entered.wait(5)
    assert not future.done()
    assert future.status == StepStatus.PENDING
    reference = future.output("structure")
    assert reference == manager.output(Transform.name, "structure")
    assert future.dispatched_attempts() == ()
    assert reference.source.store == pipeline_store(manager).store_identity
    assert reference.role == "structure"
    with pytest.raises(TimeoutError):
        future.result(timeout=0.01)
    assert not future.done()
    runner.release.set()
    result = future.result()
    assert future.done()
    assert future.status == result.status == StepStatus.SUCCEEDED
    assert future.result() == result
    assert reference.source.step_run_id == result.step_run_id
    (attempt,) = future.dispatched_attempts()
    assert attempt.assignment.step_run_id == result.step_run_id


def test_downstream_submit_waits_without_blocking_the_caller(
    pipeline: tuple[PipelineManager, NativePipelineRunner],
) -> None:
    manager, runner = pipeline
    runner.release.clear()
    first = manager.submit(
        Transform, inputs={"structure": [structure(0)]}, step_runner=runner
    )
    assert runner.entered.wait(5)
    second = manager.submit(
        Transform, inputs={"structure": first.output("structure")}, step_runner=runner
    )
    assert not first.done()
    assert not second.done()
    assert manager.current_step == 2
    runner.release.set()
    result = second.result()
    assert first.status == result.status == StepStatus.SUCCEEDED, result.error
    outputs = read_current_step_outputs(pipeline_store(manager), result.step_run_id)
    assert coordinate(outputs[0].occurrences[0].artifact) == 2


@pytest.mark.parametrize("asynchronous", [False, True])
def test_run_and_submit_return_terminal_results_and_chain_outputs(
    pipeline: tuple[PipelineManager, NativePipelineRunner], asynchronous: bool
) -> None:
    manager, runner = pipeline
    inputs = {"structure": [structure(0)]}
    first = (
        manager.submit(Transform, inputs=inputs, step_runner=runner).result()
        if asynchronous
        else manager.run(Transform, inputs=inputs, step_runner=runner)
    )
    assert isinstance(first, StepResult)
    assert first.status == StepStatus.SUCCEEDED, first.error
    result = manager.run(
        Transform, inputs={"structure": first.output("structure")}, step_runner=runner
    )
    assert result.status == StepStatus.SUCCEEDED
    assert [item.step_number for item in manager] == [0, 1]


class _FailingTransform(Transform):
    name = "submission_failure"

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        msg = "synthetic submission failure"
        raise RuntimeError(msg)


def test_submit_scientific_failure_returns_failed_result(
    pipeline: tuple[PipelineManager, NativePipelineRunner],
) -> None:
    manager, runner = pipeline
    result = manager.submit(
        _FailingTransform, inputs={"structure": [structure(0)]}, step_runner=runner
    ).result()
    assert result.status == StepStatus.FAILED
    assert result.error is not None
    assert "synthetic submission failure" in result.error
    assert not read_current_step_outputs(pipeline_store(manager), result.step_run_id)


def test_submitted_cache_hit_preserves_original_outputs_without_launch(
    pipeline: tuple[PipelineManager, NativePipelineRunner],
) -> None:
    manager, runner = pipeline
    inputs = {"structure": [structure(0)]}
    original = manager.run(Transform, inputs=inputs, step_runner=runner)
    launches = len(runner.packs)
    future = manager.submit(Transform, inputs=inputs, step_runner=runner)
    reused = future.result()
    assert future.dispatched_attempts() == ()
    assert reused.status == StepStatus.SUCCEEDED
    assert reused.disposition == StepDisposition.CACHE_HIT
    assert reused.step_run_id != original.step_run_id
    assert future.done()
    assert len(runner.packs) == launches
    store = pipeline_store(manager)
    original_outputs = read_current_step_outputs(store, original.step_run_id)
    reused_outputs = read_current_step_outputs(store, reused.step_run_id)
    assert [g.role for g in reused_outputs] == [g.role for g in original_outputs]
    assert [item.artifact for g in reused_outputs for item in g.occurrences] == [
        item.artifact for g in original_outputs for item in g.occurrences
    ]
    assert all(
        item.reference.accepted_by.step_run_id == reused.step_run_id
        for g in reused_outputs
        for item in g.occurrences
    )
    units = (
        store.scan_table(TablePath.UNITS)
        .filter(pl.col("step_run_id") == reused.step_run_id)
        .collect()
    )
    assert units["reused_from_unit_id"].to_list() == [
        original_outputs[0].occurrences[0].reference.unit_id
    ]


@pytest.mark.parametrize("empty", [False, True])
def test_submit_compilation_follows_pending_write_and_skips_empty_raw_paths(
    pipeline: tuple[PipelineManager, NativePipelineRunner],
    monkeypatch: pytest.MonkeyPatch,
    empty: bool,
) -> None:
    manager, runner = pipeline
    store = pipeline_store(manager)
    compiled = []

    def fail_compile(request: CapturedStepRequest) -> CompiledPlan:
        _, attempts = read_step_history(store)
        (pending,) = attempts
        assert pending.status == StepStatus.PENDING
        assert pending.step_name == Transform.name
        compiled.append(pending.step_run_id)
        msg = "synthetic compilation failure"
        raise RuntimeError(msg)

    monkeypatch.setattr(CapturedStepRequest, "compile", fail_compile)
    future = manager.submit(
        Transform,
        inputs=[] if empty else {"structure": [structure(0)]},
        step_runner=runner,
    )
    result = future.result()
    assert future.dispatched_attempts() == ()
    assert not runner.entered.is_set()
    history = read_step_attempt(store, result.step_run_id)
    statuses = history.rows.sort("state_sequence")["status"].to_list()
    if empty:
        assert compiled == []
        assert statuses == ["pending", "skipped"]
        assert result.metadata["skip_reason"] == "empty_inputs"
    else:
        assert compiled == [result.step_run_id]
        assert statuses == ["pending", "running", "failed"]
        assert result.error is not None
        assert "synthetic compilation failure" in result.error
    assert future.status == result.status == history.state.status
    assert history.state.recipe_json is None
