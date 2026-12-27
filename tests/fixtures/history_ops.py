"""Operations that exercise the run history reader."""

from __future__ import annotations

import time
from collections.abc import Mapping
from enum import StrEnum
from pathlib import Path
from typing import Any, ClassVar

import polars as pl
from pydantic import BaseModel, Field

from artisan.composites import CompositeContext, CompositeDefinition
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.operations.curator.filter import Criterion
from artisan.operations.examples.data_generator import DataGenerator
from artisan.schemas import ArtifactResult, InputSpec, MetricArtifact, OutputSpec
from artisan.schemas.enums import GroupByStrategy
from artisan.schemas.execution.curator_result import PassthroughResult
from artisan.schemas.specs.input_models import (
    ExecuteInput,
    PostprocessInput,
    PreprocessInput,
)
from artisan.storage.core.artifact_store import ArtifactStore


class TaggedPassthrough(OperationDefinition):
    """Pass datasets through under parameters that include a credential."""

    name = "history_tagged_passthrough"
    description = "Pass datasets through"

    class InputRole(StrEnum):
        dataset = "dataset"

    class OutputRole(StrEnum):
        dataset = "dataset"

    inputs: ClassVar[dict[str, InputSpec]] = {
        InputRole.dataset: InputSpec(artifact_type="csv")
    }
    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.dataset: OutputSpec(artifact_type="csv")
    }

    class Params(BaseModel):
        api_token: str = Field(default="", description="Credential to redact")

    params: Params = Params()

    def execute_curator(
        self,
        inputs: Mapping[str, pl.DataFrame],
        step_number: int,
        artifact_store: ArtifactStore,
    ) -> PassthroughResult:
        return PassthroughResult(
            passthrough={"dataset": inputs["dataset"]["artifact_id"].to_list()}
        )


class TypedPassthrough(TaggedPassthrough):
    """Pass datasets through under parameters that JSON records differently."""

    name = "history_typed_passthrough"

    class Params(BaseModel):
        pairing: GroupByStrategy = Field(description="A pairing choice")
        criteria: list[Criterion] = Field(description="Selection criteria")
        source: Path = Field(description="A source location")

    params: Params


class ConstantMetric(OperationDefinition):
    """Score every dataset with the same value."""

    name = "history_constant_metric"
    description = "Score every dataset identically"

    class InputRole(StrEnum):
        dataset = "dataset"

    class OutputRole(StrEnum):
        metrics = "metrics"

    inputs: ClassVar[dict[str, InputSpec]] = {
        InputRole.dataset: InputSpec(artifact_type="csv")
    }
    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.metrics: OutputSpec(
            artifact_type="metric", derives_from={"inputs": []}
        )
    }

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        return {}

    def execute_function(self, inputs: ExecuteInput) -> dict[str, int]:
        return {"value": 1}

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        metric = MetricArtifact.draft({"value": 1}, "constant.json", inputs.step_number)
        return ArtifactResult(artifacts={"metrics": [metric]}, lineage={"metrics": []})


class GenerateBeside(CompositeDefinition):
    """Export the supplied dataset unchanged beside a newly generated one."""

    name = "history_generate_beside"
    description = "Pass one dataset through a composite"

    class InputRole(StrEnum):
        given = "given"

    class OutputRole(StrEnum):
        kept = "kept"
        made = "made"

    inputs: ClassVar[dict[str, InputSpec]] = {
        InputRole.given: InputSpec(artifact_type="csv")
    }
    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.kept: OutputSpec(artifact_type="csv"),
        OutputRole.made: OutputSpec(artifact_type="csv"),
    }

    def compose(self, ctx: CompositeContext) -> None:
        made = ctx.call(DataGenerator, name="generate", params={"seed": 5})
        ctx.output("kept", ctx.input("given"))
        ctx.output("made", made.output("datasets"))


class WaitForFile(DataGenerator):
    """Stay running until a file appears, then generate one dataset."""

    name = "history_wait_for_file"

    class Params(DataGenerator.Params):
        release: str = Field(default="", description="File that ends the wait")

    params: Params = Params()

    def execute_function(self, inputs: ExecuteInput) -> Any:
        deadline = time.monotonic() + 120
        while not Path(self.params.release).exists():
            if time.monotonic() > deadline:
                msg = "Release file never appeared"
                raise TimeoutError(msg)
            time.sleep(0.05)
        return super().execute_function(inputs)
