"""Public run and submit share the same managed submission API."""

from __future__ import annotations

from pathlib import Path

import pytest
from fixtures.composition_operations import Transform, structure
from fixtures.pipeline_store import pipeline_store
from fixtures.retained_pipeline import NativePipelineRunner

from artisan.orchestration import PipelineManager
from artisan.orchestration.runner_api import AssignmentDispatch
from artisan.schemas.orchestration.step_lifecycle import StepStatus


def _pipeline(root: Path) -> PipelineManager:
    return PipelineManager.create(
        name="public-submission",
        delta_root=str(root / "submission-delta"),
        staging_root=str(root / "staging"),
        working_root=str(root / "work"),
    )


def test_definition_keyword_and_positional_submit_share_public_submission(
    tmp_path: Path,
) -> None:
    with _pipeline(tmp_path) as pipeline:
        runner = NativePipelineRunner(pipeline_store(pipeline))
        first = pipeline.run(
            definition=Transform,
            inputs={"structure": [structure(0)]},
            step_runner=runner,
            name="first",
        )
        second = pipeline.submit(
            Transform,
            inputs={"structure": first.output("structure")},
            step_runner=runner,
            name="second",
        ).result()
        assert first.status == second.status == StepStatus.SUCCEEDED
        assert len(pipeline) == 2
        assert pipeline.output("second", "structure") == second.output("structure")


def test_manager_keeps_step_and_store_components_private(tmp_path: Path) -> None:
    with _pipeline(tmp_path) as pipeline:
        for name in ("executions", "tracker", "committer", "dispatch"):
            assert not hasattr(pipeline, name)


def test_manager_rejects_direct_construction(tmp_path: Path) -> None:
    with pytest.raises(TypeError, match=r"Use PipelineManager.create"):
        PipelineManager()
    with _pipeline(tmp_path) as pipeline:
        config = pipeline.config
        assert config.files_root is not None
        dispatch = AssignmentDispatch(
            config.delta_root,
            config.files_root,
            config.staging_root,
            config.storage,
            Path(config.working_root),
        )
        with pytest.raises(TypeError):
            PipelineManager(
                pipeline_store(pipeline),
                dispatch,
                pipeline_run_id=config.pipeline_run_id,
            )
