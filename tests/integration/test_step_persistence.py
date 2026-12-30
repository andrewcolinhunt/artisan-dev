"""Integration tests for step persistence, caching, and async submit.

Uses actual admission, worker execution and publication with explicitly synthetic
cache-eligible software; installed qualification has its own public driver.

Tests the full steps Delta Lake table lifecycle with real operations:
1. Cache hit: second run with same params skips execution
2. Cache miss: different params causes re-execution
3. Upstream invalidation: changed upstream causes downstream re-execution
4. Resume: reconstruct pipeline state from delta
5. Async submit: non-blocking step execution with StepFuture
"""

from __future__ import annotations

import polars as pl
import pytest
from fixtures.composition_operations import PredictMeasure, coordinate, structure
from fixtures.pipeline_store import pipeline_store

from artisan.schemas.execution.assignment import AssignmentIdentity
from artisan.schemas.provenance.projection import AcceptedOccurrence

pytestmark = pytest.mark.integration

from artisan.operations.examples import DataGenerator, DataTransformer
from artisan.orchestration import PipelineManager, list_runs
from artisan.orchestration.engine.current_outputs import read_current_step_outputs
from artisan.orchestration.engine.retained_execution_query import (
    read_retained_execution_membership,
)
from artisan.schemas.orchestration.step_lifecycle import StepDisposition, StepStatus
from artisan.storage.core.execution_source import (
    UnitExecutionSource,
    reconstruct_unit_input_boundary,
)

from .conftest import create_native_pipeline, read_table


def test_cache_hit(pipeline_env: dict[str, str]) -> None:
    """Second identical run skips execution via cache."""
    delta = pipeline_env["delta_root"]
    staging = pipeline_env["staging_root"]
    working = pipeline_env["working_root"]

    p1 = create_native_pipeline(
        name="test_cache",
        delta_root=delta,
        staging_root=staging,
        working_root=working,
    )
    result1 = p1.run(
        DataGenerator,
        params={"count": 2, "seed": 42},
    )
    p1.finalize()

    steps_df1 = read_table(delta, "orchestration/steps")
    first_run_rows = len(steps_df1)
    assert first_run_rows >= 3

    p2 = create_native_pipeline(
        name="test_cache",
        delta_root=delta,
        staging_root=staging,
        working_root=working,
    )
    cached = p2.submit(
        DataGenerator,
        params={"count": 2, "seed": 42},
    )
    result2 = cached.result()
    p2.finalize()

    assert result2.step_name == result1.step_name
    assert result2.status is StepStatus.SUCCEEDED
    assert result2.disposition is StepDisposition.CACHE_HIT

    steps_df2 = read_table(delta, "orchestration/steps")
    assert len(steps_df2) == first_run_rows + 3
    cached_rows = steps_df2.filter(
        pl.col("pipeline_run_id") == p2.config.pipeline_run_id
    )
    assert cached_rows.height == 3
    assert set(cached_rows["step_run_id"].to_list()) == {result2.step_run_id}
    terminal = cached_rows.filter(pl.col("status") == "succeeded")
    assert terminal.height == 1
    assert result2.step_run_id != result1.step_run_id
    assert terminal.item(0, "step_run_id") == result2.step_run_id

    members = read_retained_execution_membership(
        pipeline_store(p1), pipeline_run_id=p1.config.pipeline_run_id
    )
    assert len(members) == 1
    assert isinstance(members[0].source, UnitExecutionSource)
    source_execution_ids = {members[0].source.unit_id}
    reused = read_retained_execution_membership(
        pipeline_store(p2), pipeline_run_id=p2.config.pipeline_run_id
    )
    assert len(reused) == 1
    assert reused[0].cache_hit
    assert reused[0].source == members[0].source
    assert reused[0].state.step_run_id == result2.step_run_id
    assert cached.dispatched_attempts() == ()
    assert len(source_execution_ids) == 1


def test_cached_step_output_preserves_downstream_producer(
    pipeline_env: dict[str, str],
) -> None:
    with create_native_pipeline(name="cache_attribution", **pipeline_env) as pipeline:
        inputs = {"structure": [structure(0)]}
        first = pipeline.run(PredictMeasure, inputs=inputs, name="first")
        cached = pipeline.run(PredictMeasure, inputs=inputs, name="cached")
        assert cached.disposition is StepDisposition.CACHE_HIT
        downstream = pipeline.run(
            PredictMeasure,
            inputs={"structure": cached.output("structure")},
            name="downstream",
        )
        assert downstream.status is StepStatus.SUCCEEDED, downstream.error

    assert first.step_run_id is not None
    assert downstream.step_run_id is not None
    original, reused, consumed = read_retained_execution_membership(
        pipeline_store(pipeline), pipeline_run_id=pipeline.config.pipeline_run_id
    )
    assert reused.cache_hit
    assert reused.source == original.source
    assert consumed.state.step_run_id == downstream.step_run_id

    store = pipeline_store(pipeline)
    source = next(
        group.occurrences[0]
        for group in read_current_step_outputs(store, first.step_run_id)
        if group.role == "structure"
    )
    cached_output = next(
        group.occurrences[0]
        for group in read_current_step_outputs(store, cached.step_run_id)
        if group.role == "structure"
    )
    assert isinstance(source.reference, AcceptedOccurrence)
    assert isinstance(cached_output.reference, AcceptedOccurrence)
    assert cached_output.artifact.artifact_id == source.artifact.artifact_id
    assert reused.state.step_run_id is not None
    received = AssignmentIdentity(step_run_id=reused.state.step_run_id, unit_index=0)
    assert cached_output.reference.accepted_by == received
    output = next(
        group.occurrences[0]
        for group in read_current_step_outputs(store, downstream.step_run_id)
        if group.role == "structure"
    )
    assert coordinate(output.artifact) == 2

    assert isinstance(consumed.source, UnitExecutionSource)
    boundary = reconstruct_unit_input_boundary(store, consumed.source)
    producer = boundary.input_attribution[0].producer
    assert producer == cached_output.reference


def test_cache_only_run_can_resume_and_extend(
    pipeline_env: dict[str, str],
) -> None:
    """A cached topology resumes and scopes downstream reads to source outputs."""
    delta = pipeline_env["delta_root"]
    staging = pipeline_env["staging_root"]
    working = pipeline_env["working_root"]

    source = create_native_pipeline(
        name="test_cache_resume",
        delta_root=delta,
        staging_root=staging,
        working_root=working,
    )
    source_result = source.run(
        DataGenerator,
        params={"count": 2, "seed": 42},
    )
    source.finalize()

    cached = create_native_pipeline(
        name="test_cache_resume",
        delta_root=delta,
        staging_root=staging,
        working_root=working,
    )
    cached_result = cached.run(
        DataGenerator,
        params={"count": 2, "seed": 42},
        name="cached_generator",
    )
    cached_run_id = cached.config.pipeline_run_id
    cached.finalize()

    assert cached_result.step_run_id != source_result.step_run_id
    resumed = PipelineManager.resume(
        delta_root=delta,
        staging_root=staging,
        working_root=working,
        pipeline_run_id=cached_run_id,
        default_step_runner=cached.runner,
    )
    assert resumed.current_step == 1
    assert len(resumed) == 1
    assert resumed[0].step_name == "cached_generator"
    assert resumed[0].output_roles == source_result.output_roles
    assert resumed[0].total_count == source_result.total_count
    assert resumed._step_run_ids[0] == cached_result.step_run_id
    assert resumed.runner is cached.runner

    downstream = resumed.run(
        DataTransformer,
        inputs={"dataset": resumed.output("cached_generator", "datasets")},
        params={
            "scale_factor": 1.5,
            "noise_amplitude": 0.0,
            "variants": 1,
            "seed": 100,
        },
    )
    resumed.finalize()
    assert downstream.status is StepStatus.SUCCEEDED
    assert downstream.succeeded_count == 2

    mixed = PipelineManager.resume(
        delta_root=delta,
        staging_root=staging,
        working_root=working,
        pipeline_run_id=cached_run_id,
        default_step_runner=cached.runner,
    )
    assert mixed.current_step == 2
    assert [step.step_name for step in mixed] == [
        "cached_generator",
        "data_transformer",
    ]
    assert mixed._step_run_ids[0] == cached_result.step_run_id

    rows = read_table(delta, "orchestration/steps").filter(
        pl.col("pipeline_run_id") == cached_run_id
    )
    cached_step_rows = rows.filter(pl.col("step_number") == 0)
    assert cached_step_rows.height == 3
    assert set(cached_step_rows["step_run_id"].to_list()) == {cached_result.step_run_id}
    assert sorted(
        rows.filter(pl.col("status") == "succeeded")["step_number"].to_list()
    ) == [0, 1]
    mixed.close()


def test_cache_miss_different_params(pipeline_env: dict[str, str]) -> None:
    """Different params cause re-execution."""
    delta = pipeline_env["delta_root"]
    staging = pipeline_env["staging_root"]
    working = pipeline_env["working_root"]

    p1 = create_native_pipeline(
        name="test_miss",
        delta_root=delta,
        staging_root=staging,
        working_root=working,
    )
    p1.run(
        DataGenerator,
        params={"count": 2, "seed": 42},
    )
    p1.finalize()

    p2 = create_native_pipeline(
        name="test_miss",
        delta_root=delta,
        staging_root=staging,
        working_root=working,
    )
    result = p2.run(
        DataGenerator,
        params={"count": 3, "seed": 99},
    )
    p2.finalize()

    assert result.status is StepStatus.SUCCEEDED
    assert result.total_count >= 1


def test_upstream_invalidation(pipeline_env: dict[str, str]) -> None:
    """Changed upstream params invalidate downstream cache."""
    delta = pipeline_env["delta_root"]
    staging = pipeline_env["staging_root"]
    working = pipeline_env["working_root"]

    p1 = create_native_pipeline(
        name="test_invalidate",
        delta_root=delta,
        staging_root=staging,
        working_root=working,
    )
    step0 = p1.run(
        DataGenerator,
        params={"count": 2, "seed": 42},
    )
    p1.run(
        DataTransformer,
        inputs={"dataset": step0.output("datasets")},
        params={
            "scale_factor": 1.5,
            "noise_amplitude": 0.1,
            "variants": 1,
            "seed": 100,
        },
    )
    p1.finalize()

    steps_df1 = read_table(delta, "orchestration/steps")
    terminal_1 = steps_df1.filter(pl.col("status") == "succeeded")
    count_1 = len(terminal_1)

    p2 = create_native_pipeline(
        name="test_invalidate",
        delta_root=delta,
        staging_root=staging,
        working_root=working,
    )
    step0b = p2.run(
        DataGenerator,
        params={"count": 2, "seed": 99},
    )
    result = p2.run(
        DataTransformer,
        inputs={"dataset": step0b.output("datasets")},
        params={
            "scale_factor": 1.5,
            "noise_amplitude": 0.1,
            "variants": 1,
            "seed": 100,
        },
    )
    p2.finalize()

    steps_df2 = read_table(delta, "orchestration/steps")
    terminal_2 = steps_df2.filter(pl.col("status") == "succeeded")
    assert len(terminal_2) > count_1
    assert result.status is StepStatus.SUCCEEDED


def test_resume(pipeline_env: dict[str, str]) -> None:
    """Resume reconstructs pipeline state from delta."""
    delta = pipeline_env["delta_root"]
    staging = pipeline_env["staging_root"]
    working = pipeline_env["working_root"]

    p1 = create_native_pipeline(
        name="test_resume",
        delta_root=delta,
        staging_root=staging,
        working_root=working,
    )
    run_id = p1.config.pipeline_run_id
    step0 = p1.run(
        DataGenerator,
        params={"count": 2, "seed": 42},
    )
    p1.run(
        DataTransformer,
        inputs={"dataset": step0.output("datasets")},
        params={
            "scale_factor": 1.5,
            "noise_amplitude": 0.1,
            "variants": 1,
            "seed": 100,
        },
    )
    p1.finalize()

    p2 = PipelineManager.resume(
        delta_root=delta,
        staging_root=staging,
        pipeline_run_id=run_id,
        default_step_runner=p1.runner,
    )
    assert p2.current_step == 2
    assert len(p2) == 2

    ref = p2[1].output("dataset")
    assert ref.source.step_run_id == p2[1].step_run_id
    assert ref.source.store == pipeline_store(p2).store_identity
    assert ref.role == "dataset"
    p2.close()


def test_async_submit(pipeline_env: dict[str, str]) -> None:
    """submit() returns StepFuture that resolves to StepResult."""
    delta = pipeline_env["delta_root"]
    staging = pipeline_env["staging_root"]
    working = pipeline_env["working_root"]

    pipeline = create_native_pipeline(
        name="test_submit",
        delta_root=delta,
        staging_root=staging,
        working_root=working,
    )

    future = pipeline.submit(
        DataGenerator,
        params={"count": 2, "seed": 42},
    )

    ref = future.output("datasets")
    assert ref.source.store == pipeline_store(pipeline).store_identity
    assert ref.role == "datasets"

    result = future.result()
    assert ref.source.step_run_id == result.step_run_id
    assert result.status is StepStatus.SUCCEEDED
    assert result.step_name == "data_generator"

    pipeline.finalize()


def test_list_runs(pipeline_env: dict[str, str]) -> None:
    """list_runs() returns a DataFrame with terminal runs."""
    delta = pipeline_env["delta_root"]
    staging = pipeline_env["staging_root"]
    working = pipeline_env["working_root"]

    p = create_native_pipeline(
        name="test_list",
        delta_root=delta,
        staging_root=staging,
        working_root=working,
    )
    p.run(
        DataGenerator,
        params={"count": 1, "seed": 42},
    )
    p.finalize()

    runs = list_runs(delta)
    assert isinstance(runs, pl.DataFrame)
    assert "pipeline_run_id" in runs.columns
    assert len(runs) >= 1
