"""Every step says how many units it reused and why the others ran."""

from __future__ import annotations

from enum import StrEnum
from typing import Any, ClassVar

import pytest
from fixtures.retained_execution import NativeRunner, NativeSoftware

from artisan.inspection import inspect_evidence
from artisan.operations.base import OperationDefinition
from artisan.operations.curator import Merge
from artisan.operations.examples import (
    DataGenerator,
    DataTransformer,
    MetricCalculator,
)
from artisan.orchestration import PipelineManager
from artisan.orchestration._run_display import software_notices
from artisan.schemas.enums import CachePolicy
from artisan.schemas.execution.curator_result import PassthroughResult
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.specs.input_spec import InputSpec
from artisan.schemas.specs.output_spec import OutputSpec
from artisan.storage.io.assignment_journal import AssignmentJournal

from .test_cache_policies import _generate, _pipeline, _PolicyNested, _transform

pytestmark = pytest.mark.integration


class UncachedTransformer(DataTransformer):
    name = "uncached_transformer"
    cacheable: ClassVar[bool] = False


def _counts(result: StepResult) -> dict[str, Any]:
    """Return the nonzero reuse counts of one step."""
    return {
        name: value for name, value in result.metadata["cache_reuse"].items() if value
    }


def _shown(pipeline: PipelineManager, result: StepResult) -> str:
    """Return what the run output says about a step's reuse."""
    progress = pipeline._steps.attempts[result.step_run_id].progress
    assert progress is not None
    return progress.reuse.describe() if progress.reuse else ""


_ONE_WORKER = {"max_workers": 1}


def _explain(roots: dict[str, str], pipeline: PipelineManager, result: StepResult):
    return inspect_evidence(
        "explain_reuse",
        {
            "pipeline_run_id": pipeline.config.pipeline_run_id,
            "step_run_id": result.step_run_id,
        },
        delta_root=roots["delta_root"],
    )


def test_counts_cover_reused_missed_and_whole_step_reuse(pipeline_env):
    with _pipeline(pipeline_env) as (pipeline, _):
        first = _transform(pipeline, _generate(pipeline))
        assert _counts(first) == {"no_match": 3}
    with _pipeline(pipeline_env) as (pipeline, _):
        source = _generate(pipeline)
        mixed = _transform(pipeline, source)
        assert "cache_reuse" not in source.metadata
        assert _counts(mixed) == {"reused": 2, "no_match": 1}
        assert _shown(pipeline, mixed) == "not reused: no matching earlier result"
        status = inspect_evidence(
            "get_run_status",
            {"pipeline_run_id": pipeline.config.pipeline_run_id},
            delta_root=pipeline_env["delta_root"],
        ).model_dump()
        assert status["steps"]["items"][1]["cache_reuse"]["reused"] == 2
    with _pipeline(pipeline_env, policy=CachePolicy.STEP_COMPLETED) as (pipeline, _):
        whole = _transform(pipeline, _generate(pipeline))
        assert whole.status == StepStatus.PARTIAL
        assert "cache_reuse" not in whole.metadata


def test_equal_inputs_from_another_execution_are_reused(pipeline_env):
    with _pipeline(pipeline_env) as (pipeline, _):
        _transform(pipeline, _generate(pipeline))
    with _pipeline(pipeline_env) as (pipeline, _):
        source = pipeline.run(
            DataGenerator, params={"count": 3, "seed": 42}, skip_cache=True
        )
        result = _transform(pipeline, source)
        assert _counts(source) == {"disabled": 1}
        # The unit that failed before has no earlier result at all.
        assert _counts(result) == {"reused": 2, "no_match": 1}


@pytest.mark.parametrize("composite", [False, True])
def test_noncacheable_operation_is_one_reason_per_unit(pipeline_env, composite):
    class Outer(_PolicyNested):
        name = "uncached_outer"

        def compose(self, ctx) -> None:
            result = ctx.call(
                UncachedTransformer, inputs={"dataset": ctx.input("dataset")}
            )
            ctx.output("dataset", result.output("dataset"))

    with _pipeline(pipeline_env) as (pipeline, _):
        source = _generate(pipeline)
        result = pipeline.run(
            Outer if composite else UncachedTransformer,
            inputs={"dataset": source.output("datasets")},
            batch_strategy=_ONE_WORKER,
        )
        assert result.status == StepStatus.SUCCEEDED, result.error
        counts = _counts(result)
        assert counts.keys() == {"operation_not_cacheable"}
        assert counts["operation_not_cacheable"] == result.total_count


def test_unrecorded_software_is_counted_and_reported(pipeline_env):
    with PipelineManager.create("unrecorded", **pipeline_env) as pipeline:
        source = _generate(pipeline)
        result = pipeline.run(
            DataTransformer, inputs={"dataset": source.output("datasets")}
        )
        assert _counts(result) == {"software_not_qualified": result.total_count}
        runners = [
            attempt.progress.unrecorded_runner
            for attempt in pipeline._steps.attempts.values()
        ]
    assert software_notices(runners) == [
        "2 steps cannot be reused later, because `LocalRunner()` does not record "
        "its software. Use `LocalRunner(environment=...)` to enable reuse."
    ]


def test_counts_add_up_when_recording_reuse_fails(pipeline_env, monkeypatch):
    with _pipeline(pipeline_env) as (pipeline, _):
        _transform(pipeline, _generate(pipeline))
    original = AssignmentJournal.reuse
    calls = []

    def fail_second(self, admission, receipt, **kwargs):
        calls.append(admission)
        if len(calls) == 2:
            msg = "injected"
            raise OSError(msg)
        return original(self, admission, receipt, **kwargs)

    monkeypatch.setattr(AssignmentJournal, "reuse", fail_second)
    with _pipeline(pipeline_env) as (pipeline, _):
        source = pipeline.run(
            DataGenerator,
            params={"count": 3, "seed": 42},
            cache_policy=CachePolicy.STEP_COMPLETED,
        )
        result = _transform(pipeline, source, failure_policy="continue")
        counts = _counts(result)
        assert counts == {"reused": 1, "stopped_before_reuse": 1, "no_match": 1}


@pytest.mark.parametrize(
    ("changed", "settings", "inputs"),
    [
        ({"params": {"scale_factor": 2.0}}, ["params.scale_factor"], []),
        ({"seed": 7}, [], ["dataset"]),
    ],
)
def test_explanation_names_what_differs_without_values(
    pipeline_env, changed, settings, inputs
):
    def run(pipeline, seed=42, params=None):
        source = pipeline.run(DataGenerator, params={"count": 2, "seed": seed})
        return pipeline.run(
            DataTransformer,
            inputs={"dataset": source.output("datasets")},
            params=params,
            batch_strategy=_ONE_WORKER,
        )

    with _pipeline(pipeline_env) as (pipeline, _):
        first = run(pipeline)
    with _pipeline(pipeline_env) as (pipeline, _):
        second = run(pipeline, **changed)
        report = _explain(pipeline_env, pipeline, second)
    assert report.compared_step_run_id == first.step_run_id
    assert report.settings_changed == settings
    assert report.inputs_changed == inputs
    assert report.software_changed is False


def test_curator_steps_show_their_reason_in_the_run_output(pipeline_env):
    def merge(pipeline, source, **options):
        return pipeline.run(Merge, inputs=[source.output("datasets")], **options)

    with _pipeline(pipeline_env) as (pipeline, _):
        result = merge(pipeline, _generate(pipeline))
        assert _shown(pipeline, result) == "not reused: no matching earlier result"
        assert _counts(result) == {"no_match": 1}
    with _pipeline(pipeline_env) as (pipeline, _):
        source = _generate(pipeline)
        assert _shown(pipeline, merge(pipeline, source)) == ""
        skipped = merge(pipeline, source, skip_cache=True)
        assert _shown(pipeline, skipped) == "not reused: cache skipped"
    with _pipeline(pipeline_env) as (pipeline, _):
        source = pipeline.run(
            DataGenerator, params={"count": 3, "seed": 42}, skip_cache=True
        )
        assert _shown(pipeline, merge(pipeline, source)) == ""


class _ReadLinks(OperationDefinition):
    """Pass the inputs on after reading every link in the store."""

    name = "test_read_links"

    class InputRole(StrEnum):
        items = "items"

    class OutputRole(StrEnum):
        items = "items"

    inputs: ClassVar = {"items": InputSpec(artifact_type="any")}
    outputs: ClassVar = {"items": OutputSpec(artifact_type="any", required=False)}
    hydrate_inputs: ClassVar[bool] = False
    independent_input_streams: ClassVar[bool] = True

    def execute_curator(
        self, inputs: Any, step_number: int, artifact_store: Any
    ) -> PassthroughResult:
        del step_number
        artifact_store.provenance.load_backward_map()
        items = inputs["items"]["artifact_id"].to_list()
        return PassthroughResult(passthrough={"items": items})


def test_changed_store_reads_are_the_curator_reason(pipeline_env):
    with _pipeline(pipeline_env) as (pipeline, _):
        source = _generate(pipeline)
        for expected in (
            "not reused: no matching earlier result",
            "not reused: store reads changed",
        ):
            result = pipeline.run(
                _ReadLinks, inputs={"items": source.output("datasets")}
            )
            assert result.status == StepStatus.SUCCEEDED, result.error
            assert _shown(pipeline, result) == expected
            pipeline.run(
                MetricCalculator,
                inputs={"dataset": source.output("datasets")},
                batch_strategy=_ONE_WORKER,
            )


def test_explanation_prefers_the_earlier_step_of_the_same_name(pipeline_env):
    def run(pipeline, first_factor, second_factor):
        source = _generate(pipeline)
        return [
            pipeline.run(
                DataTransformer,
                name=name,
                inputs={"dataset": source.output("datasets")},
                params={"scale_factor": factor},
                batch_strategy=_ONE_WORKER,
            )
            for name, factor in (("early", first_factor), ("late", second_factor))
        ]

    with _pipeline(pipeline_env) as (pipeline, _):
        first, second = run(pipeline, 2.0, 3.0)
    with _pipeline(pipeline_env) as (pipeline, _):
        changed_first, changed_second = run(pipeline, 4.0, 5.0)
        for earlier, later in ((first, changed_first), (second, changed_second)):
            report = _explain(pipeline_env, pipeline, later)
            assert report.compared_step_run_id == earlier.step_run_id


def test_explanation_reports_a_software_change_alone(pipeline_env, monkeypatch):
    def run(pipeline):
        return pipeline.run(
            DataTransformer,
            inputs={"dataset": _generate(pipeline).output("datasets")},
            batch_strategy=_ONE_WORKER,
        )

    with _pipeline(pipeline_env) as (pipeline, _):
        first = run(pipeline)
    monkeypatch.setattr(
        NativeRunner,
        "resolve",
        lambda self, plan, *args, **kwargs: NativeSoftware(software_digest="d" * 64),
    )
    with _pipeline(pipeline_env) as (pipeline, _):
        second = run(pipeline)
        report = _explain(pipeline_env, pipeline, second)
    assert report.compared_step_run_id == first.step_run_id
    assert report.software_changed is True
    assert report.settings_changed == report.inputs_changed == []


class ReservedKeyCurator(Merge):
    name = "reserved_key_curator"

    def execute_curator(self, *args: Any, **kwargs: Any) -> Any:
        result = super().execute_curator(*args, **kwargs)
        return result.model_copy(update={"metadata": {"cache_reuse": {"reused": 9}}})


def test_an_operation_cannot_set_the_reuse_counts(pipeline_env):
    with _pipeline(pipeline_env) as (pipeline, _):
        result = pipeline.run(
            ReservedKeyCurator, inputs=[_generate(pipeline).output("datasets")]
        )
    assert result.status == StepStatus.FAILED
    assert "reserved framework keys" in result.error
