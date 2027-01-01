"""Ordinary metric inputs exercise optional parents and singleton sharing."""

from __future__ import annotations

from enum import StrEnum
from typing import Any, ClassVar

from pydantic import BaseModel, Field

from artisan.composites import CompositeContext
from artisan.composites.base.composite_definition import CompositeDefinition
from artisan.operations.base import OperationDefinition, PerArtifact
from artisan.schemas import (
    ArtifactResult,
    InputSpec,
    MetricArtifact,
    OutputSpec,
)
from artisan.schemas.enums import GroupByStrategy
from artisan.schemas.execution.batch_strategy import BatchStrategy
from artisan.schemas.specs.input_models import (
    ExecuteInput,
    PostprocessInput,
    PreprocessInput,
)


def metric(value: int) -> MetricArtifact:
    return MetricArtifact.draft({"value": value}, f"value-{value}.json").finalize()


class SharedOffset(OperationDefinition):
    name = "contract_shared_offset"
    shared_input_roles = ("offset",)
    per_artifact_dispatch = False
    batch_strategy: BatchStrategy = BatchStrategy(artifacts_per_unit=2)

    class InputRole(StrEnum):
        source = "source"
        offset = "offset"
        context = "context"

    class OutputRole(StrEnum):
        metrics = "metrics"

    inputs: ClassVar = {
        "source": InputSpec(artifact_type="metric", materialize=False),
        "offset": InputSpec(artifact_type="metric", materialize=False),
        "context": InputSpec(artifact_type="metric", materialize=False, required=False),
    }
    outputs: ClassVar = {
        "metrics": OutputSpec(
            artifact_type="metric",
            derives_from={"inputs": ["source", "offset", "context"]},
            optional_parent_roles=("context",),
        )
    }

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        offset = inputs.input_artifacts["offset"][0].values["value"]
        return {
            "values": PerArtifact(
                [
                    artifact.values["value"] + offset
                    for artifact in inputs.input_artifacts["source"]
                ]
            )
        }

    def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
        return {"values": inputs.inputs["values"]}

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        result = ArtifactResult()
        for index, value in enumerate(inputs.memory_outputs["values"]):
            parents = {
                "source": [inputs.ref("source", index=index)],
                "offset": [inputs.ref("offset", index=0)],
            }
            if "context" in inputs.input_artifacts and index == 0:
                parents["context"] = [inputs.ref("context", index=index)]
            result.add_artifact(
                "metrics",
                MetricArtifact.draft({"value": value}, "result.json"),
                sources=parents,
            )
        return result


class SplitSharedOffset(SharedOffset):
    name = "contract_split_shared_offset"
    per_artifact_dispatch = True


class OffsetGenerator(OperationDefinition):
    name = "contract_offset_generator"

    class OutputRole(StrEnum):
        offset = "offset"

    outputs: ClassVar = {
        "offset": OutputSpec(artifact_type="metric", derives_from={"inputs": []})
    }

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        return {}

    def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
        return {}

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        result = ArtifactResult()
        result.add_artifact(
            "offset", MetricArtifact.draft({"value": 10}, "offset.json"), sources={}
        )
        return result


class NestedSharedOffset(CompositeDefinition):
    name = "contract_nested_shared_offset"
    batch_strategy: BatchStrategy = BatchStrategy(artifacts_per_unit=3)

    class InputRole(StrEnum):
        source = "source"

    class OutputRole(StrEnum):
        metrics = "metrics"

    inputs: ClassVar = {"source": InputSpec(artifact_type="metric", materialize=False)}
    outputs: ClassVar = {"metrics": OutputSpec(artifact_type="metric")}

    def compose(self, ctx: CompositeContext) -> None:
        offset = ctx.call(OffsetGenerator)
        result = ctx.call(
            SharedOffset,
            inputs={"source": ctx.input("source"), "offset": offset.output("offset")},
        )
        ctx.output("metrics", result.output("metrics"))


def named_metric(name: str, value: int) -> MetricArtifact:
    return MetricArtifact.draft({"value": value}, name).finalize()


class InvalidSharedOffset(SharedOffset):
    name = "contract_invalid_shared_offset"

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        result = super().postprocess(inputs)
        result.add_artifact(
            "metrics", MetricArtifact.draft({"value": -1}, "invalid"), sources={}
        )
        return result


class OptionalLineageOffset(OperationDefinition):
    name = "contract_optional_lineage_offset"
    group_by: GroupByStrategy | None = GroupByStrategy.ANCESTOR_DESCENDANT
    shared_input_roles = ("offset",)
    per_artifact_dispatch = False
    batch_strategy: BatchStrategy = BatchStrategy(artifacts_per_unit=2)

    class InputRole(StrEnum):
        source = "source"
        state = "state"
        offset = "offset"

    class OutputRole(StrEnum):
        metrics = "metrics"

    class Params(BaseModel):
        fanout: int = Field(
            default=1,
            description="Number of descendant metrics emitted per paired input.",
        )

    params: Params = Params()

    inputs: ClassVar = {
        "source": InputSpec(artifact_type="metric", materialize=False),
        "state": InputSpec(artifact_type="metric", materialize=False, required=False),
        "offset": InputSpec(artifact_type="metric", materialize=False),
    }
    outputs: ClassVar = {
        "metrics": OutputSpec(
            artifact_type="metric",
            derives_from={"inputs": ["source", "state", "offset"]},
            optional_parent_roles=("state",),
        )
    }

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        offset = inputs.input_artifacts["offset"][0].values["value"]
        sources = inputs.input_artifacts["source"]
        states = inputs.input_artifacts.get("state")
        rows = []
        for index, source in enumerate(sources):
            base = source.values["value"]
            state_val = states[index].values["value"] if states is not None else 0
            rows.append(
                {
                    "source": base,
                    "state": state_val,
                    "value": base + state_val + offset,
                }
            )
        return {"rows": PerArtifact(rows)}

    def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
        return {"rows": inputs.inputs["rows"]}

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        result = ArtifactResult()
        has_state = "state" in inputs.input_artifacts
        for index, row in enumerate(inputs.memory_outputs["rows"]):
            parents = {
                "source": [inputs.ref("source", index=index)],
                "offset": [inputs.ref("offset", index=0)],
            }
            if has_state:
                parents["state"] = [inputs.ref("state", index=index)]
            for branch in range(self.params.fanout):
                payload = {
                    **row,
                    "branch": branch,
                    "value": row["value"] + branch * 100,
                }
                result.add_artifact(
                    "metrics",
                    MetricArtifact.draft(
                        payload,
                        f"lineage-{row['source']}-{row['state']}-{branch}.json",
                    ),
                    sources=parents,
                )
        return result
