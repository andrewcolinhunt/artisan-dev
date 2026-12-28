"""Run a curator as a real pipeline step on a store that a test holds open."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import ClassVar

import polars as pl
from pydantic import BaseModel, ConfigDict

from artisan.execution.assignment_transport import PipelineDispatch
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.orchestration.engine.current_outputs import read_current_step_outputs
from artisan.orchestration.engine.pipeline_inputs import PipelineInputs
from artisan.orchestration.engine.retained_execution_query import (
    read_retained_execution_membership,
)
from artisan.orchestration.pipeline_manager import PipelineManager
from artisan.schemas import (
    ArtifactResult,
    CSVArtifact,
    InputSpec,
    MetricArtifact,
    OutputSpec,
)
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.orchestration.pipeline_config import PipelineConfig
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.specs.input_models import (
    ExecuteInput,
    PostprocessInput,
    PreprocessInput,
)
from artisan.storage.core.artifact_store import ArtifactStore
from artisan.storage.core.execution_source import ScientificExecutionSource
from artisan.storage.core.retained_reader import AcceptedArtifact
from artisan.storage.io.retained_commit import RetainedCommitter
from fixtures.retained_pipeline import NativePipelineRunner


class DynamicCurator(OperationDefinition):
    """An ordinary query-free curator with dynamic populated or empty outputs."""

    name: ClassVar[str] = "observed_dynamic"

    class Params(BaseModel):
        """Fixture output controls.

        Attributes:
            empty: Emit no populated output role.
            fail: Return a scientific failure.
        """

        model_config = ConfigDict(strict=True)
        empty: bool = False
        fail: bool = False

    params: Params = Params()

    def execute_curator(
        self,
        inputs: Mapping[str, pl.DataFrame],
        step_number: int,
        artifact_store: ArtifactStore,
    ) -> ArtifactResult:
        if self.params.fail:
            return ArtifactResult(success=False, error="synthetic science failure")
        return ArtifactResult(
            artifacts={
                "found": []
                if self.params.empty
                else [CSVArtifact.draft(b"value\n1\n", "result.csv", step_number)],
                "empty": [],
            },
            lineage={"found": [], "empty": []},
            metadata={"authored": {"selected": "original-source"}},
        )


class MeasureCSV(OperationDefinition):
    """Native metric whose exact parent is the selected curator CSV occurrence."""

    name = "curator_cache_measure_csv"

    class InputRole(StrEnum):
        source = "source"

    class OutputRole(StrEnum):
        metrics = "metrics"

    inputs: ClassVar = {"source": InputSpec(artifact_type="csv", materialize=False)}
    outputs: ClassVar = {
        "metrics": OutputSpec(
            artifact_type="metric", derives_from={"inputs": ["source"]}
        )
    }

    def preprocess(self, inputs: PreprocessInput) -> dict[str, object]:
        return {}

    def execute_function(self, inputs: ExecuteInput) -> dict[str, object]:
        return {}

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        result = ArtifactResult()
        result.add_artifact(
            "metrics",
            MetricArtifact.draft({"score": 1}, "score.json"),
            sources={"source": [inputs.ref("source", index=0)]},
        )
        return result


@dataclass(frozen=True)
class CuratorStep:
    """A finished step, and the execution that it selected if it has one."""

    result: StepResult
    execution_run_id: str | None
    outputs: Mapping[str, tuple[AcceptedArtifact, ...]]

    @property
    def step_run_id(self) -> str:
        assert self.result.step_run_id is not None
        return self.result.step_run_id


def run_curator(
    committer: RetainedCommitter,
    operation: type[OperationDefinition],
    inputs: PipelineInputs = None,
    *,
    params: Mapping[str, object] | None = None,
    pipeline_run_id: str = "synthetic-pipeline",
    step_number: int = 8,
    skip_cache: bool = True,
    name: str | None = None,
) -> CuratorStep:
    """Run one curator step at a chosen position of a run."""
    root = Path(committer.delta_root)
    config = PipelineConfig(
        name=pipeline_run_id,
        pipeline_run_id=pipeline_run_id,
        delta_root=committer.delta_root,
        files_root=committer.files_root,
        staging_root=str(root.parent / f"{root.name}-staging"),
        working_root=str(root.parent / f"{root.name}-work"),
        storage=StorageConfig(),
        skip_cache=skip_cache,
        recover_staging=False,
    )
    dispatch = PipelineDispatch(
        config.delta_root,
        config.files_root,
        config.staging_root,
        config.storage,
        Path(config.working_root),
    )
    with PipelineManager._open_run(
        committer, dispatch, config, NativePipelineRunner(committer), display=False
    ) as manager:
        manager._next_step = step_number
        result = manager.run(operation, inputs=inputs, params=params, name=name)
    execution_run_id = None
    for member in read_retained_execution_membership(
        committer, pipeline_run_id=pipeline_run_id
    ):
        if member.state.step_run_id == result.step_run_id:
            source = member.source
            execution_run_id = (
                source.plan.receipt.delivery
                if isinstance(source, ScientificExecutionSource)
                else source.unit.failed_delivery
            ).delivery_id
    outputs = read_current_step_outputs(committer, str(result.step_run_id))
    return CuratorStep(
        result, execution_run_id, {role.role: role.occurrences for role in outputs}
    )
