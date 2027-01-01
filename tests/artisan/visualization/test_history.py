"""Unit tests for ``read_history`` operation filtering and path handling."""

from __future__ import annotations

from pathlib import Path

from artisan.operations.examples import DataGenerator, DataTransformer
from artisan.orchestration import PipelineManager
from artisan.visualization import read_history


def test_read_history_operation_accepts_class_name_snake_case_and_module_path(
    tmp_path: Path,
) -> None:
    delta_root = tmp_path / "delta"
    with PipelineManager.create(
        "history_ops",
        str(delta_root),
        str(tmp_path / "staging"),
        working_root=str(tmp_path / "work"),
        display=False,
    ) as pipeline:
        gen = pipeline.run(
            DataGenerator, params={"count": 2, "seed": 5}, name="custom_gen"
        )
        pipeline.run(
            DataTransformer,
            inputs={"dataset": gen.output("datasets")},
            name="custom_transform",
        )

    full = read_history(delta_root, files_root=tmp_path / "files")
    assert full.height == 4

    by_class = read_history(delta_root, operation="DataTransformer")
    by_snake = read_history(delta_root, operation="data_transformer")
    by_module = read_history(
        delta_root,
        operation="artisan.operations.examples.data_transformer.DataTransformer",
    )
    assert by_class.height == 2
    assert by_class["step_name"].unique().to_list() == ["custom_transform"]
    assert by_snake.equals(by_class)
    assert by_module.equals(by_class)

    gen_by_snake = read_history(delta_root, operation="data_generator")
    gen_by_class = read_history(delta_root, operation="DataGenerator")
    assert gen_by_snake.height == 2
    assert gen_by_snake.equals(gen_by_class)
    assert read_history(delta_root, operation="nonexistent_op").is_empty()


def test_read_history_repeated_step_name_defaults_to_highest_per_run_and_all_steps(
    tmp_path: Path,
) -> None:
    from fixtures.failure_ops import FailExecute

    delta_root = tmp_path / "delta"
    staging_root = tmp_path / "staging"
    working_root = tmp_path / "work"

    # Run 1: two succeeded steps named "gen"
    with PipelineManager.create(
        "run_one",
        str(delta_root),
        str(staging_root),
        working_root=str(working_root),
        display=False,
    ) as p1:
        run1 = p1.pipeline_run_id
        p1.run(DataGenerator, params={"count": 1, "seed": 1}, name="gen")
        p1.run(DataGenerator, params={"count": 1, "seed": 2}, name="gen")

    # Run 2: step 0 "gen" succeeded, step 1 "gen" failed (no fallback!)
    with PipelineManager.create(
        "run_two",
        str(delta_root),
        str(staging_root),
        working_root=str(working_root),
        display=False,
    ) as p2:
        run2 = p2.pipeline_run_id
        p2.run(DataGenerator, params={"count": 1, "seed": 3}, name="gen")
        p2.run(FailExecute, name="gen")

    default_all_runs = read_history(delta_root, step_name="gen")
    assert default_all_runs["pipeline_run_id"].to_list() == [run1]
    assert default_all_runs["step_number"].to_list() == [1]

    explicit_all_steps = read_history(delta_root, step_name="gen", all_steps=True)
    assert explicit_all_steps.select("pipeline_run_id", "step_number").rows() == sorted(
        [(run1, 0), (run1, 1), (run2, 0)]
    )

    assert read_history(delta_root, pipeline_run_id=run2, step_name="gen").is_empty()


def test_read_history_populates_same_run_cache_reuse_and_step_number(
    tmp_path: Path,
) -> None:
    import polars as pl
    from fixtures.retained_pipeline import NativePipelineRunner

    delta_root = tmp_path / "delta"
    staging_root = tmp_path / "staging"
    working_root = tmp_path / "work"

    with PipelineManager.create(
        "same_run_cache",
        str(delta_root),
        str(staging_root),
        working_root=str(working_root),
        default_step_runner=NativePipelineRunner(),
        display=False,
    ) as pipeline:
        run_id = pipeline.pipeline_run_id
        gen = pipeline.run(DataGenerator, params={"count": 1, "seed": 11}, name="gen")
        # Step 1: executes fresh
        step1_res = pipeline.run(
            DataTransformer,
            inputs={"dataset": gen.output("datasets")},
            params={"scale_factor": 2.0, "seed": 5},
            name="transform",
        )
        # Step 2: same inputs & params in the SAME run -> cache hit from step 1
        step2_res = pipeline.run(
            DataTransformer,
            inputs={"dataset": gen.output("datasets")},
            params={"scale_factor": 2.0, "seed": 5},
            name="transform_again",
        )
        assert step1_res.status.value == "succeeded"
        assert step2_res.status.value == "succeeded"

    history = read_history(delta_root, pipeline_run_id=run_id)
    assert history.schema["reused_from_step_number"] == pl.Int32
    step1 = history.filter(pl.col("step_number") == 1)
    assert step1["reused_from"].to_list() == [None]
    assert step1["reused_from_step_number"].to_list() == [None]

    step2 = history.filter(pl.col("step_number") == 2)
    assert step2["reused_from"].to_list() == [run_id]
    assert step2["reused_from_step_number"].to_list() == [1]


def test_read_history_same_step_coalescing_clears_reuse_deterministically(
    tmp_path: Path,
) -> None:
    import polars as pl
    from fixtures.history_ops import ConstantMetric
    from fixtures.retained_pipeline import NativePipelineRunner

    delta_root = tmp_path / "delta"
    staging_root = tmp_path / "staging"
    working_root = tmp_path / "work"

    with PipelineManager.create(
        "coalesce",
        str(delta_root),
        str(staging_root),
        working_root=str(working_root),
        default_step_runner=NativePipelineRunner(),
        display=False,
    ) as pipeline:
        run_id = pipeline.pipeline_run_id
        s1 = pipeline.run(DataGenerator, params={"count": 1, "seed": 1}, name="s1")
        s2 = pipeline.run(DataGenerator, params={"count": 1, "seed": 2}, name="s2")
        # Step 2 runs ConstantMetric on s1
        first = pipeline.run(
            ConstantMetric, inputs={"dataset": s1.output("datasets")}, name="cm_first"
        )
        # Step 3 runs ConstantMetric on [s1, s2]: unit 0 hits cache from step 2,
        # unit 1 executes fresh and emits the identical ConstantMetric artifact.
        mixed = pipeline.run(
            ConstantMetric,
            inputs={"dataset": [s1.output("datasets"), s2.output("datasets")]},
            name="cm_mixed",
        )
        assert first.status.value == "succeeded"
        assert mixed.status.value == "succeeded"

    rows = read_history(delta_root, pipeline_run_id=run_id, step_name="cm_mixed")
    assert rows.select("produced", "reused_from", "reused_from_step_number").rows() == [
        (True, None, None)
    ]

    # Reverse occurrence row order on disk to confirm unit_index sorting stays deterministic
    occ_path = delta_root / "provenance" / "occurrences"
    pl.read_delta(str(occ_path)).reverse().write_delta(str(occ_path), mode="overwrite")
    rows_reversed = read_history(
        delta_root, pipeline_run_id=run_id, step_name="cm_mixed"
    )
    assert rows_reversed.select(
        "produced", "reused_from", "reused_from_step_number"
    ).rows() == [(True, None, None)]
