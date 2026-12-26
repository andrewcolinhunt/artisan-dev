"""Check that Filter selects with the scores of its own run or the ones given."""

from __future__ import annotations

import hashlib
from collections.abc import Callable, Sequence
from enum import StrEnum
from typing import Any, ClassVar

import pytest
from pydantic import BaseModel, Field

from artisan.operations.base.operation_definition import OperationDefinition
from artisan.operations.base.per_artifact import PerArtifact
from artisan.operations.curator import ConsolidateAppendables, Filter, Merge
from artisan.operations.examples import (
    AppendableGenerator,
    DataGenerator,
    DataTransformer,
)
from artisan.orchestration import PipelineManager, StepStatus
from artisan.schemas import ArtifactResult, InputSpec, MetricArtifact, OutputSpec
from artisan.schemas.execution.batch_strategy import BatchStrategy
from artisan.schemas.orchestration.output_reference import OutputReference
from artisan.schemas.orchestration.step_lifecycle import StepDisposition
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.specs.input_models import (
    ExecuteInput,
    PostprocessInput,
    PreprocessInput,
)
from artisan.storage import ArtifactStore

from .conftest import create_native_pipeline

pytestmark = pytest.mark.integration

DESIGN_COUNT = 40
PASSING_COUNT = 18
PASS_ABOVE = 0.5
FIRST_MODEL, SECOND_MODEL = "v1", "v15"


def _score(artifact_id: str, model: str, decimals: int = 4) -> float:
    digest = hashlib.sha256((model + artifact_id).encode()).digest()
    return round(int.from_bytes(digest[:4]) / 2**32, decimals)


class ScoreDesigns(OperationDefinition):
    """Score every design with a deterministic stand-in for a scoring model."""

    name = "score_designs"

    class InputRole(StrEnum):
        design = "design"

    inputs: ClassVar[dict[str, InputSpec]] = {
        InputRole.design: InputSpec(materialize=False, hydrate=False)
    }

    class OutputRole(StrEnum):
        metrics = "metrics"

    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.metrics: OutputSpec(
            artifact_type="metric", derives_from={"inputs": ["design"]}
        )
    }

    class Params(BaseModel):
        model: str = Field(description="Scoring model that decides the values")
        decimals: int = Field(4, description="Precision; low values repeat often")

    params: Params
    batch_strategy: BatchStrategy = BatchStrategy(artifacts_per_unit=1000)

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        return {
            "designs": PerArtifact(
                [item.artifact_id for item in inputs.input_artifacts["design"]]
            )
        }

    def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
        return {
            "scores": [
                _score(design, self.params.model, self.params.decimals)
                for design in inputs.inputs["designs"]
            ]
        }

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        result = ArtifactResult()
        for index, score in enumerate(inputs.memory_outputs["scores"]):
            result.add_artifact(
                "metrics",
                MetricArtifact.draft({"score": score}, "score.json"),
                sources={"design": [inputs.ref("design", index=index)]},
            )
        return result


def _designs(pipeline: PipelineManager) -> StepResult:
    return pipeline.run(
        DataGenerator, name="designs", params={"count": DESIGN_COUNT, "seed": 1}
    )


def _scores(
    pipeline: PipelineManager,
    designs: OutputReference | Sequence[str],
    model: str,
    **params: Any,
) -> StepResult:
    scores = pipeline.run(
        ScoreDesigns,
        name="score",
        inputs={"design": designs},
        params={"model": model, **params},
    )
    assert scores.error is None, scores.error
    return scores


def _select(
    pipeline: PipelineManager,
    items: OutputReference,
    selector: dict[str, Any] | None = None,
    **inputs: Any,
) -> StepResult:
    criterion = {"metric": "score", "operator": "gt", "value": PASS_ABOVE}
    return pipeline.run(
        Filter,
        name="select",
        inputs={"passthrough": items, **inputs},
        params={"criteria": [criterion | (selector or {})]},
    )


@pytest.fixture
def accepted(pipeline_env: dict[str, str]) -> Callable[..., set[str]]:
    """Read the artifacts that one step of a run accepted."""

    def read(pipeline: PipelineManager, step: StepResult) -> set[str]:
        assert step.error is None, step.error
        provenance = ArtifactStore(pipeline_env["delta_root"]).provenance
        membership = provenance.load_accepted_membership_df(
            pipeline_run_id=pipeline.config.pipeline_run_id,
            step_numbers=[step.step_number],
        )
        return set(membership["artifact_id"])

    return read


def _passing(designs: set[str], model: str, decimals: int = 4) -> set[str]:
    return {item for item in designs if _score(item, model, decimals) > PASS_ABOVE}


@pytest.mark.parametrize("resume", [False, True])
@pytest.mark.parametrize("extra_first_step", [False, True])
def test_rerun_with_changed_scorer_selects_on_its_own_scores(
    pipeline_env: dict[str, str],
    accepted: Callable[..., set[str]],
    extra_first_step: bool,
    resume: bool,
) -> None:
    with create_native_pipeline(name="first", **pipeline_env) as first:
        designs = _designs(first)
        _scores(first, designs.output("datasets"), FIRST_MODEL)
        step = _select(first, designs.output("datasets"))
        assert accepted(first, step) == _passing(accepted(first, designs), FIRST_MODEL)

    second = create_native_pipeline(name="second", **pipeline_env)
    if extra_first_step:
        second.run(DataGenerator, name="extra", params={"count": 1, "seed": 9})
    designs = _designs(second)
    scores = _scores(second, designs.output("datasets"), SECOND_MODEL)
    if resume:
        second.finalize()
        second = PipelineManager.resume(
            **pipeline_env,
            pipeline_run_id=second.config.pipeline_run_id,
            default_step_runner=second.runner,
        )
    with second:
        available = accepted(second, designs)
        expected = _passing(available, SECOND_MODEL)
        assert len(expected) == PASSING_COUNT
        assert expected != _passing(available, FIRST_MODEL)
        for selector in (
            {"step_number": scores.step_number},
            {"step": scores.step_name},
            {},
        ):
            for _ in range(2):
                step = _select(second, designs.output("datasets"), selector)
                assert accepted(second, step) == expected


@pytest.mark.parametrize("selector", [{"step_number": 2}, {"step": "score"}, {}])
def test_cached_scores_are_found_at_their_step_in_this_run(
    pipeline_env: dict[str, str],
    accepted: Callable[..., set[str]],
    selector: dict[str, Any],
) -> None:
    """The scores were first written at another position by the first run."""
    with create_native_pipeline(name="first", **pipeline_env) as first:
        _scores(first, _designs(first).output("datasets"), FIRST_MODEL)

    with create_native_pipeline(name="second", **pipeline_env) as second:
        second.run(DataGenerator, name="extra", params={"count": 1, "seed": 9})
        designs = _designs(second)
        scores = _scores(second, designs.output("datasets"), FIRST_MODEL)
        assert scores.disposition is StepDisposition.CACHE_HIT
        step = _select(second, designs.output("datasets"), selector)
        assert accepted(second, step) == _passing(
            accepted(second, designs), FIRST_MODEL
        )


@pytest.mark.parametrize("passed_along", [False, True])
def test_equal_scores_from_two_runs_stay_with_their_own_designs(
    pipeline_env: dict[str, str],
    accepted: Callable[..., set[str]],
    passed_along: bool,
) -> None:
    """Coarse scores give both runs the same metric artifacts for other designs.

    The second run scores only half of the designs, so a link that only the
    first run recorded would otherwise supply the missing scores.
    """
    with create_native_pipeline(name="first", **pipeline_env) as first:
        designs = _designs(first)
        available = accepted(first, designs)
        scores = _scores(first, designs.output("datasets"), FIRST_MODEL, decimals=1)
        first_scores = scores.output("metrics")
        if passed_along:
            merged = first.run(Merge, inputs={"scores": first_scores})
            first_scores = merged.output("merged")

    with create_native_pipeline(name="second", **pipeline_env) as second:
        designs = _designs(second)
        half = sorted(available)[: DESIGN_COUNT // 2]
        scores = _scores(second, half, SECOND_MODEL, decimals=1)
        assert accepted(first, _step(first, "score")) & accepted(second, scores)

        for selector in ({}, {"step": "score"}):
            step = _select(second, designs.output("datasets"), selector)
            assert accepted(second, step) == _passing(set(half), SECOND_MODEL, 1)
        step = _select(second, designs.output("datasets"), metrics=first_scores)
        assert accepted(second, step) == _passing(available, FIRST_MODEL, 1)
        bare_ids = sorted(accepted(first, _step(first, "score")))
        step = _select(second, designs.output("datasets"), metrics=bare_ids)
        assert step.status is StepStatus.FAILED
        assert "from different artifacts" in step.error


def _step(pipeline: PipelineManager, name: str) -> StepResult:
    return next(step for step in pipeline if step.step_name == name)


def test_metrics_input_without_metrics_fails_instead_of_using_the_run(
    pipeline_env: dict[str, str],
) -> None:
    with create_native_pipeline(name="run", **pipeline_env) as pipeline:
        designs = _designs(pipeline).output("datasets")
        scores = _scores(pipeline, designs, FIRST_MODEL).output("metrics")
        none = pipeline.run(
            Filter,
            name="no_scores",
            inputs={"passthrough": scores},
            params={"criteria": [{"metric": "score", "operator": "gt", "value": 2}]},
        )
        step = _select(pipeline, designs, metrics=none.output("passthrough"))
        assert step.status is StepStatus.FAILED
        assert "no metrics in the 'metrics' input" in step.error


def test_descendants_are_selected_by_the_score_of_their_design(
    pipeline_env: dict[str, str], accepted: Callable[..., set[str]]
) -> None:
    with create_native_pipeline(name="run", **pipeline_env) as pipeline:
        designs = _designs(pipeline)
        scores = _scores(pipeline, designs.output("datasets"), SECOND_MODEL)
        variants = pipeline.run(
            DataTransformer,
            name="variants",
            inputs={"dataset": designs.output("datasets")},
            params={"variants": 2, "seed": 3},
            batch_strategy={"artifacts_per_unit": 1000},
        )
        expected = _passing(accepted(pipeline, designs), SECOND_MODEL)
        provenance = ArtifactStore(pipeline_env["delta_root"]).provenance
        for step in (
            _select(pipeline, variants.output("dataset"), {"step": "score"}),
            _select(
                pipeline, variants.output("dataset"), metrics=scores.output("metrics")
            ),
        ):
            selected = accepted(pipeline, step)
            assert len(selected) == 2 * PASSING_COUNT
            parents = provenance.load_direct_edges_df(selected)["source_artifact_id"]
            assert set(parents) == expected


def test_consolidated_records_keep_the_scores_of_the_originals(
    pipeline_env: dict[str, str], accepted: Callable[..., set[str]]
) -> None:
    with create_native_pipeline(name="run", **pipeline_env) as pipeline:
        records = pipeline.run(
            AppendableGenerator,
            name="records",
            params={"count": 12, "num_files": 3, "seed": 1},
        )
        _scores(pipeline, records.output("records"), FIRST_MODEL)
        merged = pipeline.run(
            ConsolidateAppendables, inputs={"records": records.output("records")}
        )
        available = accepted(pipeline, merged)
        expected = _passing(available, FIRST_MODEL)
        assert 0 < len(expected) < len(available)
        for selector in ({}, {"step": "score"}):
            step = _select(pipeline, merged.output("records"), selector)
            assert accepted(pipeline, step) == expected
