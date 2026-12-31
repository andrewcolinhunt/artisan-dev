"""Typed and mapping scheduling patches preserve one admitted scientific recipe."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from fixtures.pipeline_store import pipeline_tracker
from fixtures.retained_pipeline import NativePipelineRunner

from artisan.operations.examples import DataGenerator
from artisan.orchestration import PipelineManager
from artisan.schemas.composites.plan import ExecutionRecipe
from artisan.schemas.execution.batch_strategy import BatchStrategy
from artisan.schemas.operation_config.runner_resources import RunnerResources
from artisan.schemas.orchestration.step_lifecycle import StepDisposition, StepStatus

pytestmark = pytest.mark.integration


@pytest.mark.parametrize(
    ("keyword", "mapping", "typed"),
    [
        ("runner_resources", {"cpus": 1}, RunnerResources(cpus=1)),
        (
            "batch_strategy",
            {"artifacts_per_unit": 2, "units_per_worker": 2, "max_workers": 1},
            BatchStrategy(artifacts_per_unit=2, units_per_worker=2, max_workers=1),
        ),
    ],
)
def test_mapping_and_typed_patches_match_admission_and_reuse(
    tmp_path: Path,
    keyword: str,
    mapping: dict[str, int],
    typed: RunnerResources | BatchStrategy,
) -> None:
    runner = NativePipelineRunner()
    states = []
    configurations = []
    for index, patch in enumerate((mapping, typed)):
        with PipelineManager.create(
            f"patch-{index}",
            str(tmp_path / "delta"),
            str(tmp_path / "staging"),
            files_root=str(tmp_path / "files"),
            working_root=str(tmp_path / "working"),
            default_step_runner=runner,
        ) as pipeline:
            future = pipeline.submit(
                DataGenerator, params={"count": 1}, **{keyword: patch}
            )
            result = future.result()
            assert result.status == StepStatus.SUCCEEDED, result.error
            state = pipeline_tracker(pipeline).current_state(result.step_run_id)
            states.append(state)
            options = json.loads(state.compute_options_json)
            configurations.append(
                options["resources" if keyword == "runner_resources" else "execution"]
            )
            if index:
                assert result.disposition == StepDisposition.CACHE_HIT
                assert future.dispatched_attempts() == ()
    assert states[0].recipe_json is not None
    assert states[1].recipe_json is not None
    assert ExecutionRecipe.model_validate_json(
        states[0].recipe_json
    ) == ExecutionRecipe.model_validate_json(states[1].recipe_json)
    assert states[0].software_digest == states[1].software_digest
    assert configurations[0] == configurations[1]
    assert all(configurations[0][key] == value for key, value in mapping.items())
