"""Public pipelines persist exact lifecycle history and content-based reuse."""

from __future__ import annotations

import json
from enum import StrEnum, auto
from pathlib import Path
from typing import ClassVar

import polars as pl
from fixtures.pipeline_store import pipeline_store, pipeline_tracker
from fixtures.retained_pipeline import NativePipelineRunner
from pydantic import BaseModel, Field

from artisan.operations.base.operation_definition import OperationDefinition
from artisan.operations.curator import Merge
from artisan.orchestration.engine.current_outputs import read_current_step_outputs
from artisan.orchestration.pipeline_manager import PipelineManager
from artisan.schemas.artifact.csv import CSVArtifact
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.artifact_result import ArtifactResult
from artisan.schemas.execution.worker_ownership import OwnershipState
from artisan.schemas.orchestration.step_lifecycle import StepDisposition, StepStatus
from artisan.schemas.specs.output_spec import OutputSpec
from artisan.storage.core.artifact_store import ArtifactStore


class RepeatableSource(OperationDefinition):
    """A changed parameter deliberately produces the same scientific content."""

    name: ClassVar[str] = "repeatable_source"

    class OutputRole(StrEnum):
        data = auto()

    outputs: ClassVar[dict[str, OutputSpec]] = {
        "data": OutputSpec(artifact_type="csv", derives_from={"inputs": []})
    }

    class Params(BaseModel):
        seed: int = Field(
            default=42, description="Parameter deliberately ignored by this fixture."
        )

    params: Params = Params()

    def execute_curator(
        self,
        inputs: dict[str, pl.DataFrame],
        step_number: int,
        artifact_store: ArtifactStore,
    ) -> ArtifactResult:
        return ArtifactResult(
            artifacts={
                "data": [
                    CSVArtifact.draft(
                        b"value\n1\n", "source.csv", step_number=step_number
                    )
                ]
            },
            lineage={"data": []},
        )


def _create(root: Path) -> PipelineManager:
    return PipelineManager.create(
        name="persistent-pipeline",
        delta_root=str(root / "delta"),
        staging_root=str(root / "staging"),
        working_root=str(root / "working"),
    )


def test_run_writes_exact_pending_running_terminal_history(tmp_path: Path) -> None:
    with _create(tmp_path) as pipeline:
        result = pipeline.run(RepeatableSource, step_runner=NativePipelineRunner())
        assert result.status == StepStatus.SUCCEEDED, result.error
        persisted = (
            pipeline_tracker(pipeline)
            .current_state(result.step_run_id)
            .to_step_result()
        )
        assert persisted.model_dump() == result.model_dump()
        reference = result.output("data")
        assert reference.source.store == pipeline_store(pipeline).store_identity
        assert reference.source.step_run_id == result.step_run_id
        assert (
            len(
                read_current_step_outputs(pipeline_store(pipeline), result.step_run_id)[
                    0
                ].occurrences
            )
            == 1
        )
    rows = pl.read_delta(tmp_path / "delta/orchestration/steps").sort("state_sequence")
    assert rows["status"].to_list() == ["pending", "running", "succeeded"]
    assert rows["state_sequence"].to_list() == [0, 1, 2]


def test_run_cache_hit_has_new_identity_and_original_accepted_outputs(
    tmp_path: Path,
) -> None:
    with _create(tmp_path) as original:
        source = original.run(RepeatableSource, step_runner=NativePipelineRunner())
        accepted = read_current_step_outputs(
            pipeline_store(original), source.step_run_id
        )
    with _create(tmp_path) as current:
        runner = NativePipelineRunner()
        result = current.run(RepeatableSource, step_runner=runner)
        assert result.status == StepStatus.SUCCEEDED, result.error
        assert result.disposition == StepDisposition.CACHE_HIT
        assert not runner.packs
        assert result.step_run_id != source.step_run_id
        reused_outputs = read_current_step_outputs(
            pipeline_store(current), result.step_run_id
        )
        assert [g.role for g in reused_outputs] == [g.role for g in accepted]
        assert [item.artifact for g in reused_outputs for item in g.occurrences] == [
            item.artifact for g in accepted for item in g.occurrences
        ]
        assert all(
            item.reference.accepted_by.step_run_id == result.step_run_id
            for g in reused_outputs
            for item in g.occurrences
        )
        units = (
            pipeline_store(current)
            .scan_table(TablePath.UNITS)
            .filter(pl.col("step_run_id") == result.step_run_id)
            .collect()
        )
        assert units["reused_from_unit_id"].to_list() == [
            accepted[0].occurrences[0].reference.unit_id
        ]
        state = pipeline_tracker(current).current_state(result.step_run_id)
        assert state.to_step_result().model_dump() == result.model_dump()
        assert result.output("data").source.step_run_id == result.step_run_id
        options = json.loads(state.compute_options_json)
        assert options["pipeline_default_step_runner"] == "local"
        assert state.compute_backend == runner.name


def test_merge_of_equal_content_from_a_changed_producer_is_reused(
    tmp_path: Path,
) -> None:
    with _create(tmp_path) as first:
        runner = NativePipelineRunner()
        source = first.run(RepeatableSource, step_runner=runner)
        first.run(Merge, inputs=[source.output("data")], step_runner=runner)
    with _create(tmp_path) as second:
        runner = NativePipelineRunner()
        changed = second.run(RepeatableSource, params={"seed": 99}, step_runner=runner)
        assert changed.disposition == StepDisposition.EXECUTED
        merged = second.run(Merge, inputs=[changed.output("data")], step_runner=runner)
        assert merged.disposition == StepDisposition.CACHE_HIT, merged.error


def test_pipeline_run_ids_are_generated_and_distinct(tmp_path: Path) -> None:
    with _create(tmp_path) as first, _create(tmp_path) as second:
        assert first.config.pipeline_run_id.startswith("persistent-pipeline_")
        assert second.config.pipeline_run_id != first.config.pipeline_run_id


def test_finalize_collects_pending_future_and_closes_ownership(tmp_path: Path) -> None:
    with _create(tmp_path) as pipeline:
        future = pipeline.submit(RepeatableSource, step_runner=NativePipelineRunner())
        summary = pipeline.finalize()
        assert future.result().status == StepStatus.SUCCEEDED
        assert summary["total_steps"] == 1
        assert summary["overall_success"] is True
        assert pipeline.ownership_state() == OwnershipState.CLOSED
        assert pipeline.finalize() == summary
