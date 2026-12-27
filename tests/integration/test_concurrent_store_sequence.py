"""Runs that commit to one store at the same time share one sequence."""

from __future__ import annotations

from pathlib import Path

import pytest
from fixtures.store_sequence import assert_sequence_extends, read_store_sequence

from artisan.operations.curator import Merge
from artisan.operations.examples import DataGenerator, DataTransformer
from artisan.orchestration import PipelineManager, StepStatus

pytestmark = pytest.mark.integration


def _open(root: Path, name: str) -> PipelineManager:
    return PipelineManager.create(
        name,
        str(root / "delta"),
        str(root / f"staging-{name}"),
        working_root=str(root / f"working-{name}"),
        skip_cache=True,
    )


def test_commits_at_the_same_time_get_different_numbers(tmp_path: Path) -> None:
    with _open(tmp_path, "first") as first, _open(tmp_path, "second") as second:
        submitted = []
        for seed in range(2):
            for pipeline in (first, second):
                made = pipeline.submit(DataGenerator, params={"count": 4, "seed": seed})
                changed = pipeline.submit(
                    DataTransformer,
                    inputs={"dataset": made.output("datasets")},
                    batch_strategy={"artifacts_per_unit": 1},
                )
                merged = pipeline.submit(Merge, inputs=[changed.output("dataset")])
                submitted += [made, changed, merged]
        results = [step.result() for step in submitted]
        errors = [step.error for step in results if step.status != StepStatus.SUCCEEDED]
        assert not errors

        sequence = read_store_sequence(tmp_path / "delta")
        assert sorted(sequence) == list(range(1, len(sequence) + 1))
        units = [item for item in sequence.values() if item.startswith("retained_")]
        assert len(units) == 2 * 2 * (1 + 4 + 1)

        again = first.run(Merge, inputs=[submitted[0].output("datasets")])
        assert again.status == StepStatus.SUCCEEDED
        assert_sequence_extends(sequence, read_store_sequence(tmp_path / "delta"))
