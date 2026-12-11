"""Configuration-selected calls preserve parent identity without candidate data."""

from __future__ import annotations

from dataclasses import replace
from enum import StrEnum
from typing import ClassVar

import pytest
from pydantic import BaseModel, Field

from artisan.composites import CompositeContext, CompositeDefinition
from artisan.composites.base.compiler import compile_definition
from artisan.errors import ArtisanError
from artisan.execution import CalledOperation
from artisan.operations.base import OperationDefinition
from artisan.operations.examples import DataGenerator, DataTransformer
from artisan.orchestration.retained_replay import _registered_plan
from artisan.schemas import OutputSpec
from artisan.schemas.specs.input_models import ExecuteInput


class RequiredMetric(OperationDefinition):
    name = "required_metric"
    inputs: ClassVar = {}
    outputs: ClassVar = {}

    class Params(BaseModel):
        candidate: int = Field(description="Candidate value.")
        scale: int = Field(default=2, description="Fixed scale.")

    params: Params

    def execute_function(self, inputs: ExecuteInput) -> int:
        return self.params.candidate * self.params.scale


class NestedCallerOp(OperationDefinition):
    name = "nested_caller_op"
    calls_operations = True
    inputs: ClassVar = {}
    outputs: ClassVar = {}

    def execute_function(self, inputs: ExecuteInput) -> int:
        return 1


class StaticScoreComposite(CompositeDefinition):
    name = "static_score_composite"

    class OutputRole(StrEnum):
        data = "data"

    inputs: ClassVar = {}
    outputs: ClassVar = {"data": OutputSpec(artifact_type="csv")}

    class Params(BaseModel):
        count: int = Field(description="Required dataset count.")
        scale: float = Field(default=2.0, description="Transform scale.")

    params: Params

    def compose(self, ctx: CompositeContext) -> None:
        gen = ctx.call(DataGenerator, name="gen", params={"count": self.params.count})
        tx = ctx.call(
            DataTransformer,
            name="tx",
            inputs={"dataset": gen.output("datasets")},
            params={"scale_factor": self.params.scale},
        )
        ctx.output("data", tx.output("dataset"))


class NestedCallerComposite(CompositeDefinition):
    name = "nested_caller_composite"
    inputs: ClassVar = {}
    outputs: ClassVar = {}

    def compose(self, ctx: CompositeContext) -> None:
        ctx.call(NestedCallerOp, name="nested")


def test_capture_without_required_candidate_and_detach_fixed_settings() -> None:
    settings = {"scale": 3}
    plan = compile_definition(
        DataGenerator,
        called_operations={"metric": CalledOperation(RequiredMetric, settings)},
    )
    settings["scale"] = 9
    assert plan.recipe.schema_version == 4
    assert plan.recipe.called_operations[0].fixed_params_json == '{"scale":3}'
    plan.instantiate()


def test_settings_change_parent_recipe() -> None:
    first = compile_definition(
        DataGenerator,
        called_operations={"metric": CalledOperation(RequiredMetric, {"scale": 3})},
    )
    second = compile_definition(
        DataGenerator,
        called_operations={"metric": CalledOperation(RequiredMetric, {"scale": 4})},
    )
    assert first.recipe.digest != second.recipe.digest


def test_empty_selection_preserves_existing_recipe_bytes() -> None:
    original = compile_definition(DataGenerator).recipe
    empty = compile_definition(DataGenerator, called_operations={}).recipe
    assert original.model_dump_json() == empty.model_dump_json()
    assert "called_operations" not in empty.model_dump()


def test_unknown_fixed_parameter_rejected() -> None:
    with pytest.raises(ValueError, match="unknown parameter"):
        compile_definition(
            DataGenerator,
            called_operations={"metric": CalledOperation(RequiredMetric, {"typo": 3})},
        )


def test_noncacheable_selection_disables_parent_reuse_even_after_stripping() -> None:
    class UncachedMetric(RequiredMetric):
        name = "uncached_configured_metric"
        cacheable = False

    plan = compile_definition(
        DataGenerator, called_operations={"metric": CalledOperation(UncachedMetric)}
    )
    assert not plan.recipe.cacheable
    plan.instantiate()
    # Stripping live foreign callees from CompiledPlan preserves cacheable=False validation.
    stripped = replace(plan, called_operations=())
    stripped.instantiate()


def test_depth_1_rejects_calls_operations_single_and_composite_child() -> None:
    with pytest.raises(ValueError, match="Nested callbacks are forbidden"):
        compile_definition(
            DataGenerator,
            called_operations={"nested": CalledOperation(NestedCallerOp)},
        )
    with pytest.raises(ValueError, match="Nested callbacks are forbidden"):
        compile_definition(
            DataGenerator,
            called_operations={"nested": CalledOperation(NestedCallerComposite)},
        )


def test_static_composite_callback_capture_digest_and_required_params() -> None:
    # Unbound required parameter fails eagerly at capture time.
    with pytest.raises(ValueError):
        compile_definition(
            DataGenerator,
            called_operations={"score": CalledOperation(StaticScoreComposite)},
        )

    first = compile_definition(
        DataGenerator,
        called_operations={
            "score": CalledOperation(StaticScoreComposite, {"count": 2, "scale": 1.5})
        },
    )
    second = compile_definition(
        DataGenerator,
        called_operations={
            "score": CalledOperation(StaticScoreComposite, {"count": 2, "scale": 2.5})
        },
    )
    contract = first.recipe.called_operations[0]
    assert contract.definition.kind == "composite"
    assert contract.execution.mode == "composite"
    assert contract.composite_recipe is not None
    assert len(contract.composite_recipe.calls) == 2
    assert first.called_operations[0].compiled_plan is not None
    assert first.recipe.digest != second.recipe.digest


def test_submission_detaches_selection_before_scheduling() -> None:
    from artisan.orchestration.engine.pipeline_submission import freeze_submission

    settings = {"scale": 3}
    selections = {"metric": CalledOperation(RequiredMetric, settings)}
    submission = freeze_submission(DataGenerator, called_operations=selections)
    settings["scale"] = 9
    selections.clear()
    assert (
        submission.compile().recipe.called_operations[0].fixed_params_json
        == '{"scale":3}'
    )


def test_replay_restores_registered_creator_and_composite_callbacks() -> None:
    plan = compile_definition(
        DataGenerator,
        called_operations={"metric": CalledOperation(RequiredMetric, {"scale": 3})},
    )
    registered: dict[tuple[str, str], type] = {
        (DataGenerator.__module__, DataGenerator.__qualname__): DataGenerator
    }
    with pytest.raises(ArtisanError, match="configured definition is not registered"):
        _registered_plan(plan.recipe, registered)
    registered[(RequiredMetric.__module__, RequiredMetric.__qualname__)] = (
        RequiredMetric
    )
    restored = _registered_plan(plan.recipe, registered)
    assert restored.recipe == plan.recipe
    assert restored.called_operations[0].definition is RequiredMetric

    # Composite callback replay requires both composite and all nested child definitions.
    comp_plan = compile_definition(
        DataGenerator,
        called_operations={
            "score": CalledOperation(StaticScoreComposite, {"count": 1})
        },
    )
    comp_registered: dict[tuple[str, str], type] = {
        (DataGenerator.__module__, DataGenerator.__qualname__): DataGenerator,
        (
            StaticScoreComposite.__module__,
            StaticScoreComposite.__qualname__,
        ): StaticScoreComposite,
    }
    with pytest.raises(ArtisanError, match="nested definition is not registered"):
        _registered_plan(comp_plan.recipe, comp_registered)
    comp_registered[(DataTransformer.__module__, DataTransformer.__qualname__)] = (
        DataTransformer
    )
    restored_comp = _registered_plan(comp_plan.recipe, comp_registered)
    assert restored_comp.recipe == comp_plan.recipe
    assert restored_comp.called_operations[0].definition is StaticScoreComposite
    assert restored_comp.called_operations[0].compiled_plan is not None
