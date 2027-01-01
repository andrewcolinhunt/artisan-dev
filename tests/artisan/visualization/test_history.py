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
