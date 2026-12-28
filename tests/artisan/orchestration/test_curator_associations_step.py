"""A curator's unit is given what the store associates with its inputs."""

from __future__ import annotations

import json
from collections.abc import Iterator, Mapping
from enum import StrEnum
from pathlib import Path
from typing import Any, ClassVar

import polars as pl
import pytest
from fixtures.pipeline_store import pipeline_store
from fixtures.reference_ops import AssociationConsumer
from fixtures.retained_pipeline import NativePipelineRunner

from artisan.operations.base.operation_definition import OperationDefinition
from artisan.operations.curator import DeclareLineage
from artisan.operations.examples import DataGenerator, MetricCalculator
from artisan.orchestration.engine.current_outputs import read_current_step_outputs
from artisan.orchestration.pipeline_manager import PipelineManager
from artisan.schemas import InputSpec, MetricArtifact, OutputSpec
from artisan.schemas.artifact.csv import CSVArtifact
from artisan.schemas.enums import GroupByStrategy
from artisan.schemas.execution.artifact_result import ArtifactResult
from artisan.schemas.execution.curator_result import PassthroughResult
from artisan.schemas.orchestration.output_reference import OutputReference
from artisan.schemas.orchestration.step_lifecycle import StepDisposition, StepStatus
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.specs.input_models import CuratorInput
from artisan.storage.core.artifact_store import ArtifactStore


def _rows(inputs: Mapping[str, pl.DataFrame], artifact_id: str) -> list[int]:
    assert isinstance(inputs, CuratorInput)
    rows = []
    for metric in inputs.associated_artifacts(artifact_id, "metric"):
        assert isinstance(metric, MetricArtifact)
        assert metric.content is not None
        assert metric.origin_step_number is None
        rows.append(json.loads(metric.content)["summary"]["row_count"])
    return rows


class _Rank(OperationDefinition):
    """Pass datasets on with the longest first, and drop those without a metric."""

    name = "rank_datasets"

    class InputRole(StrEnum):
        data = "data"

    class OutputRole(StrEnum):
        data = "data"

    inputs: ClassVar = {
        "data": InputSpec(artifact_type="csv", with_associated=("metric",))
    }
    outputs: ClassVar = {"data": OutputSpec(artifact_type="csv", required=False)}
    hydrate_inputs: ClassVar[bool] = False

    def execute_curator(
        self,
        inputs: Mapping[str, pl.DataFrame],
        step_number: int,
        artifact_store: ArtifactStore,
    ) -> PassthroughResult:
        ids = inputs["data"]["artifact_id"].to_list()
        found = {item: _rows(inputs, item) for item in ids}
        ranked = sorted(filter(found.get, ids), key=lambda item: -max(found[item]))
        return PassthroughResult(
            passthrough={"data": ranked},
            metadata={"counts": [len(found[item]) for item in ids]},
        )


class _RankInOneStep(_Rank):
    """Also ask which step made each metric, as a selector does."""

    name = "rank_datasets_in_one_step"

    def execute_curator(
        self,
        inputs: Mapping[str, pl.DataFrame],
        step_number: int,
        artifact_store: ArtifactStore,
    ) -> PassthroughResult:
        """Use only the metrics of the step with the highest number."""
        assert isinstance(inputs, CuratorInput)
        names = artifact_store.provenance.load_step_name_map()
        accepted = artifact_store.provenance.load_accepted_artifact_ids_by_step(
            "metric"
        )
        last = max(accepted)
        ids = inputs["data"]["artifact_id"].to_list()
        chosen = [
            item
            for item in reversed(ids)
            if any(
                metric.artifact_id in accepted[last]
                for metric in inputs.associated_artifacts(item, "metric")
            )
        ]
        return PassthroughResult(
            passthrough={"data": chosen}, metadata={"step": names[last]}
        )


class _Summarize(OperationDefinition):
    """Make one artifact from each dataset and its metrics."""

    name = "summarize_datasets"

    class InputRole(StrEnum):
        data = "data"

    class OutputRole(StrEnum):
        summary = "summary"

    inputs: ClassVar = {
        "data": InputSpec(artifact_type="csv", with_associated=("metric",))
    }
    outputs: ClassVar = {
        "summary": OutputSpec(artifact_type="csv", derives_from={"inputs": ["data"]})
    }

    def execute_curator(
        self,
        inputs: Mapping[str, pl.DataFrame],
        step_number: int,
        artifact_store: ArtifactStore,
    ) -> ArtifactResult:
        result = ArtifactResult()
        for index, item in enumerate(inputs["data"]["artifact_id"].to_list()):
            content = "\n".join(["rows", *map(str, _rows(inputs, item))]).encode()
            draft = CSVArtifact.draft(content, f"{index}.csv", step_number)
            result.add_artifact("summary", draft, sources={"data": [item]})
        return result


@pytest.fixture
def pipeline(tmp_path: Path) -> Iterator[PipelineManager]:
    with _open(tmp_path) as opened:
        yield opened


def _open(root: Path) -> PipelineManager:
    pipeline = PipelineManager.create(
        "associations",
        str(root / "store"),
        str(root / "staging"),
        working_root=str(root / "work"),
    )
    pipeline.runner = NativePipelineRunner(pipeline_store(pipeline))
    return pipeline


def _data(pipeline: PipelineManager, rows: int, **options: Any) -> OutputReference:
    return pipeline.run(
        DataGenerator,
        params={"count": 1, "rows_per_file": rows, "seed": rows},
        **options,
    ).output("datasets")


def _measure(pipeline: PipelineManager, data: object) -> StepResult:
    return pipeline.run(MetricCalculator, inputs={"dataset": data})


def _ids(pipeline: PipelineManager, step: StepResult) -> list[str]:
    assert step.status is StepStatus.SUCCEEDED, step.error
    (role,) = read_current_step_outputs(pipeline_store(pipeline), step.step_run_id)
    return [str(item.artifact.artifact_id) for item in role.occurrences]


def test_a_curator_chooses_by_the_metrics_of_its_inputs(
    pipeline: PipelineManager,
) -> None:
    short, unmeasured, long = (_data(pipeline, rows) for rows in (2, 3, 4))
    for data in (short, long):
        assert _measure(pipeline, data).status is StepStatus.SUCCEEDED
    sources = [short, unmeasured, long]
    ranked = pipeline.run(_Rank, inputs={"data": sources})
    supplied = [
        str(item.artifact.artifact_id)
        for source in sources
        for role in read_current_step_outputs(
            pipeline_store(pipeline), source.source.step_run_id
        )
        for item in role.occurrences
    ]
    assert _ids(pipeline, ranked) == [supplied[2], supplied[0]]
    assert ranked.metadata["counts"] == [1, 0, 1]
    assert _measure(pipeline, ranked.output("data")).status is StepStatus.SUCCEEDED

    chosen = pipeline.run(_RankInOneStep, inputs={"data": sources})
    assert _ids(pipeline, chosen) == [supplied[2], supplied[0]]
    assert chosen.metadata["step"] == MetricCalculator.name


@pytest.mark.parametrize("operation", [_Rank, _Summarize])
def test_a_new_metric_runs_the_step_again(
    tmp_path: Path, operation: type[OperationDefinition]
) -> None:
    def run(*, measure: bool) -> StepResult:
        with _open(tmp_path) as pipeline:
            data = _data(pipeline, 2)
            if measure:
                _measure(pipeline, data)
            step = pipeline.run(operation, inputs={"data": data})
            assert step.status is StepStatus.SUCCEEDED, step.error
            return step

    measured = (False, False, True, True, False)
    assert [run(measure=value).disposition for value in measured] == [
        StepDisposition.EXECUTED,
        StepDisposition.CACHE_HIT,
        StepDisposition.EXECUTED,
        StepDisposition.CACHE_HIT,
        StepDisposition.CACHE_HIT,
    ]


def test_a_curator_is_given_children_that_a_step_declared(
    pipeline: PipelineManager,
) -> None:
    measured, other = _data(pipeline, 2), _data(pipeline, 3)
    metrics = _measure(pipeline, measured).output("metrics")
    declared = pipeline.run(
        DeclareLineage,
        inputs={"parents": other, "children": metrics},
        params={"pairing": GroupByStrategy.ZIP},
    )
    assert declared.status is StepStatus.SUCCEEDED, declared.error
    ranked = pipeline.run(_Rank, inputs={"data": other})
    assert ranked.metadata["counts"] == [1]


def test_repeated_inputs_share_their_associations(pipeline: PipelineManager) -> None:
    data = _data(pipeline, 2)
    _measure(pipeline, data)
    ranked = pipeline.run(_Rank, inputs={"data": [data, data]})
    first, second = _ids(pipeline, ranked)
    assert first == second
    assert ranked.metadata["counts"] == [1, 1]


def _found(pipeline: PipelineManager, data: object) -> list[int]:
    """Count the metrics that a curator and a creator are given with one dataset."""
    ranked = pipeline.run(_Rank, inputs={"data": data})
    assert ranked.status is StepStatus.SUCCEEDED, ranked.error
    step = pipeline.run(AssociationConsumer, inputs={"dataset": data}, skip_cache=True)
    assert step.status is StepStatus.SUCCEEDED, step.error
    (role,) = read_current_step_outputs(pipeline_store(pipeline), step.step_run_id)
    (found,) = role.occurrences
    assert isinstance(found.artifact, MetricArtifact)
    return [*ranked.metadata["counts"], len(found.artifact.values["ids"])]


def test_metrics_that_only_an_earlier_run_made_are_not_found(tmp_path: Path) -> None:
    found = []
    for measure in (True, False):
        with _open(tmp_path) as pipeline:
            data = _data(pipeline, 2)
            if measure:
                _measure(pipeline, data)
            found.append(_found(pipeline, data))
    assert found == [[1, 1], [0, 0]]


def test_metrics_of_equal_data_from_another_step_are_not_found(
    pipeline: PipelineManager,
) -> None:
    measured, other = (_data(pipeline, 2, skip_cache=True) for _ in range(2))
    _measure(pipeline, measured)
    assert _found(pipeline, other) == [0, 0]
    assert _found(pipeline, measured) == [1, 1]


def test_an_id_has_the_metrics_of_every_input_that_it_names(
    pipeline: PipelineManager,
) -> None:
    measured, other = (_data(pipeline, 2, skip_cache=True) for _ in range(2))
    _measure(pipeline, measured)
    ranked = pipeline.run(_Rank, inputs={"data": [measured, other]})
    assert ranked.metadata["counts"] == [1, 1]


def test_an_input_without_a_known_producer_has_every_metric_of_its_content(
    pipeline: PipelineManager,
) -> None:
    measured, other = (_data(pipeline, 2, skip_cache=True) for _ in range(2))
    metrics = _measure(pipeline, _data(pipeline, 3)).output("metrics")
    _measure(pipeline, measured)
    pipeline.run(
        DeclareLineage,
        inputs={"parents": other, "children": metrics},
        params={"pairing": GroupByStrategy.ZIP},
    )
    (role,) = read_current_step_outputs(
        pipeline_store(pipeline), measured.source.step_run_id
    )
    artifact_id = role.occurrences[0].artifact.artifact_id
    ranked = pipeline.run(_Rank, inputs={"data": [artifact_id]})
    assert ranked.metadata["counts"] == [2]
    assert _found(pipeline, ranked.output("data")) == [2, 2]
