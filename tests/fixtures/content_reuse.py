"""Operations whose results show which inputs a step was given."""

from __future__ import annotations

from enum import StrEnum
from typing import Any, ClassVar

import polars as pl
from pydantic import BaseModel

from artisan.composites import CompositeContext, CompositeDefinition
from artisan.operations.base import OperationDefinition
from artisan.orchestration.pipeline_manager import PipelineManager
from artisan.schemas import (
    ArtifactResult,
    CSVArtifact,
    ExecuteInput,
    GroupByStrategy,
    InputSpec,
    MetricArtifact,
    OutputSpec,
    PostprocessInput,
    PreprocessInput,
)
from artisan.schemas.enums import TablePath
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.provenance.projection import (
    AcceptedOccurrence,
)
from artisan.storage.core.fixed_store_view import FixedStoreView
from artisan.storage.core.retained_reader import RetainedReader
from artisan.storage.core.step_history import read_step_attempt
from fixtures.pipeline_store import pipeline_store


class Tables(OperationDefinition):
    """Write one table for each value, in order."""

    name: ClassVar[str] = "content_tables"

    class OutputRole(StrEnum):
        data = "data"

    outputs: ClassVar[dict[str, OutputSpec]] = {
        "data": OutputSpec(artifact_type="csv", derives_from={"inputs": []})
    }

    class Params(BaseModel):
        """What to write.

        Attributes:
            values: The value in each table.
            names: The file name of each table, by default its value.
        """

        values: tuple[int, ...] = (1, 2, 3)
        names: tuple[str, ...] = ()

    params: Params = Params()

    def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
        return {}

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        names = self.params.names or [f"{value}.csv" for value in self.params.values]
        result = ArtifactResult()
        for value, name in zip(self.params.values, names, strict=True):
            draft = CSVArtifact.draft(f"x\n{value}\n".encode(), name)
            result.add_artifact("data", draft, sources={})
        return result


class Measure(OperationDefinition):
    """Derive one metric from the content and name of each table."""

    name: ClassVar[str] = "content_measure"

    class InputRole(StrEnum):
        data = "data"

    class OutputRole(StrEnum):
        metrics = "metrics"

    inputs: ClassVar[dict[str, InputSpec]] = {
        "data": InputSpec(artifact_type="csv", materialize=False)
    }
    outputs: ClassVar[dict[str, OutputSpec]] = {
        "metrics": OutputSpec(artifact_type="metric", derives_from={"inputs": ["data"]})
    }

    class Params(BaseModel):
        """How to measure.

        Attributes:
            power: Exponent for the value.
        """

        power: int = 1

    params: Params = Params()

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        return {}

    def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
        return {}

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        result = ArtifactResult()
        for index, table in enumerate(inputs.input_artifacts["data"]):
            assert isinstance(table, CSVArtifact)
            value = pl.read_csv(table.content)["x"].item()
            content = {"value": value**self.params.power, "of": table.original_name}
            result.add_artifact(
                "metrics",
                MetricArtifact.draft(content, "measure"),
                sources={"data": [inputs.ref("data", index=index)]},
            )
        return result


class MeasureComposite(CompositeDefinition):
    """Run ``Measure`` inside a composite."""

    name = "content_measure_composite"

    class InputRole(StrEnum):
        data = "data"

    class OutputRole(StrEnum):
        metrics = "metrics"

    inputs: ClassVar[dict[str, InputSpec]] = {"data": InputSpec(artifact_type="csv")}
    outputs: ClassVar[dict[str, OutputSpec]] = {
        "metrics": OutputSpec(artifact_type="metric")
    }

    def compose(self, ctx: CompositeContext) -> None:
        inner = ctx.call(Measure, inputs={"data": ctx.input("data")})
        ctx.output("metrics", inner.output("metrics"))


class PairByLineage(OperationDefinition):
    """Pair each table with the metric derived from it."""

    name: ClassVar[str] = "content_pair"

    class InputRole(StrEnum):
        data = "data"
        metrics = "metrics"

    class OutputRole(StrEnum):
        pairs = "pairs"

    inputs: ClassVar[dict[str, InputSpec]] = {
        "data": InputSpec(artifact_type="csv", materialize=False),
        "metrics": InputSpec(artifact_type="metric", materialize=False),
    }
    outputs: ClassVar[dict[str, OutputSpec]] = {
        "pairs": OutputSpec(
            artifact_type="metric", derives_from={"inputs": ["data", "metrics"]}
        )
    }
    group_by: GroupByStrategy | None = GroupByStrategy.ANCESTOR_DESCENDANT

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        return {}

    def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
        return {}

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        result = ArtifactResult()
        for index, (table, metric) in enumerate(
            zip(
                inputs.input_artifacts["data"],
                inputs.input_artifacts["metrics"],
                strict=True,
            )
        ):
            ids = [table.artifact_id, metric.artifact_id]
            result.add_artifact(
                "pairs",
                MetricArtifact.draft({"pair": ids}, "pair"),
                sources={
                    "data": [inputs.ref("data", index=index)],
                    "metrics": [inputs.ref("metrics", index=index)],
                },
            )
        return result


class CollectMeasures(OperationDefinition):
    """List the metrics that were derived from each table."""

    name: ClassVar[str] = "content_collect"

    class InputRole(StrEnum):
        data = "data"

    class OutputRole(StrEnum):
        found = "found"

    inputs: ClassVar[dict[str, InputSpec]] = {
        "data": InputSpec(
            artifact_type="csv", materialize=False, with_associated=("metric",)
        )
    }
    outputs: ClassVar[dict[str, OutputSpec]] = {
        "found": OutputSpec(artifact_type="metric", derives_from={"inputs": ["data"]})
    }

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        return {}

    def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
        return {}

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        result = ArtifactResult()
        for index in range(len(inputs.input_artifacts["data"])):
            ref = inputs.ref("data", index=index)
            found = inputs.associated_artifacts(ref, "metric")
            ids = [item.artifact_id for item in found]
            result.add_artifact(
                "found",
                MetricArtifact.draft({"found": ids}, "found"),
                sources={"data": [ref]},
            )
        return result


def suppliers(
    run: PipelineManager,
    result: StepResult,
    *,
    view: FixedStoreView | None = None,
) -> list[dict[str, list[object]]]:
    """Say for each unit where in the run each input and association was made.

    The answers of two runs of one script are equal if the runs relate the same
    outputs, whichever of them were reused.
    """
    committer = pipeline_store(run)
    if view is None:
        view = FixedStoreView(committer, committer.capture_snapshot())
    unit_ids = (
        view.scan_raw(TablePath.UNITS)
        .filter(
            (pl.col("step_run_id") == result.step_run_id)
            & pl.col("status").is_in(["completed", "reused"])
        )
        .sort("unit_index")
        .select("unit_id")
        .collect()["unit_id"]
        .to_list()
    )
    reader = RetainedReader(committer)
    units: list[dict[str, list[object]]] = []
    for accepted in reader.read_units(unit_ids, view=view, recorded=True):
        proj = accepted.projection
        producers = {item.boundary: item.producer for item in proj.input_attribution}
        inputs: list[object] = [
            (address.role, address.index, _place(run, producer, view))
            for address, producer in producers.items()
        ]
        associations: list[object] = [
            (
                assoc.primary.role,
                assoc.primary.index,
                assoc.artifact_type,
                tuple(_place(run, producers[member], view) for member in assoc.members),
            )
            for assoc in proj.frozen_context.associations
        ]
        units.append({"inputs": inputs, "associations": associations})
    return units


def _place(
    run: PipelineManager,
    producer: AcceptedOccurrence | None,
    view: FixedStoreView,
) -> object:
    if producer is None:
        return None
    step_run_id = producer.accepted_by.step_run_id
    unit = producer.accepted_by.unit_index
    state = read_step_attempt(view, step_run_id).state
    assert state.pipeline_run_id == run.config.pipeline_run_id
    return state.step_number, unit, producer.address.role, producer.address.index
