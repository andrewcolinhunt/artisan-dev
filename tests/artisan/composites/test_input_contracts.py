"""Recipes preserve explicit parent and shared input contracts."""

from __future__ import annotations

import json
from typing import ClassVar

import pytest
from fixtures.input_contract_operations import NestedSharedOffset, SharedOffset
from pydantic import ValidationError

from artisan.composites.base.compiler import (
    compile_captured_definition,
    compile_definition,
)
from artisan.composites.base.root_selection import RootSelection
from artisan.execution.recording.replay_snapshot import operation_behavior
from artisan.operations.examples import CsvHead, DataGenerator
from artisan.registry.resolve import operation_identity
from artisan.schemas import InputSpec
from artisan.schemas.composites.plan import ExecutionRecipe, InvocationPolicy
from artisan.schemas.enums import GroupByStrategy
from artisan.schemas.execution.replay import ReplayOperation
from artisan.utils.hashing import canonical_json_bytes, compute_content_digest


def test_recipe_and_behavior_keep_canonical_shape() -> None:
    recipe = compile_definition(DataGenerator).recipe
    payload = recipe.model_dump(mode="json")
    assert set(payload["policy"]) == {
        "group_by",
        "independent_input_streams",
        "per_artifact_dispatch",
        "artifacts_per_unit",
        "max_artifacts_per_unit",
        "shared_input_roles",
    }
    for output in payload["outputs"]:
        assert set(output) == {
            "role",
            "artifact_type",
            "required",
            "parent_kind",
            "parent_roles",
            "optional_parent_roles",
        }
    canonical = canonical_json_bytes(payload)
    assert (
        ExecutionRecipe.model_validate_json(canonical).model_dump(mode="json")
        == payload
    )
    assert recipe.digest == compute_content_digest(
        b"artisan.execution-recipe\0" + canonical
    )
    behavior = operation_behavior(DataGenerator())
    assert behavior["shared_input_roles"] == []
    assert all(
        set(spec)
        == {
            "artifact_type",
            "description",
            "required",
            "derives_from",
            "optional_parent_roles",
        }
        for spec in behavior["outputs"].values()
    )


@pytest.mark.parametrize("definition", [SharedOffset, NestedSharedOffset])
def test_extended_recipe_json_and_registered_code_round_trip(definition: type) -> None:
    plan = compile_definition(definition)
    assert (
        ExecutionRecipe.model_validate_json(plan.recipe.model_dump_json())
        == plan.recipe
    )
    assert compile_captured_definition(definition, plan.recipe).recipe == plan.recipe
    assert plan.instantiate()
    payload = json.loads(plan.recipe.model_dump_json())
    payload["schema_version"] = 1
    with pytest.raises(ValidationError, match="Extra inputs"):
        ExecutionRecipe.model_validate(payload)


def test_root_overrides_preserve_declared_sharing() -> None:
    plan = compile_definition(
        SharedOffset,
        group_by=GroupByStrategy.CROSS_PRODUCT,
        batch_strategy={"artifacts_per_unit": 7},
    )
    assert plan.recipe.policy.shared_input_roles == ("offset",)
    assert plan.recipe.policy.artifacts_per_unit == 7
    with pytest.raises(ValueError, match="declared invocation behavior"):
        RootSelection(InvocationPolicy()).apply_and_snapshot(SharedOffset())
    assert compile_captured_definition(SharedOffset, plan.recipe).recipe == plan.recipe


def test_captured_policy_does_not_override_current_sharing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original = compile_definition(SharedOffset).recipe
    monkeypatch.setattr(SharedOffset, "shared_input_roles", ())
    rebuilt = compile_captured_definition(SharedOffset, original).recipe
    assert rebuilt.policy.shared_input_roles == ()
    assert rebuilt.digest != original.digest


@pytest.mark.parametrize(
    "roles",
    [("offset", "offset"), ("missing",), ("context",), ("source", "offset", "context")],
)
def test_shared_declaration_requires_unique_required_roles(
    roles: tuple[str, ...],
) -> None:
    class InvalidSharing(SharedOffset):
        name = "invalid_sharing_contract"
        shared_input_roles = roles

    with pytest.raises(ValueError, match="Shared"):
        compile_definition(InvalidSharing)


def test_all_shared_roles_are_not_a_generative_operation() -> None:
    class AllShared(SharedOffset):
        name = "all_shared_contract"
        shared_input_roles = ("source", "offset", "context")
        inputs: ClassVar = {
            role: InputSpec(artifact_type="metric", materialize=False)
            for role in SharedOffset.inputs
        }

    with pytest.raises(ValueError, match="nonshared"):
        compile_definition(AllShared)


def test_independent_streams_cannot_hide_shared_cardinality() -> None:
    with pytest.raises(ValueError, match="independent"):
        InvocationPolicy(shared_input_roles=("offset",), independent_input_streams=True)


def test_parent_policy_alone_changes_recipe_identity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original = compile_definition(SharedOffset).recipe
    monkeypatch.setattr(
        SharedOffset,
        "outputs",
        {
            role: spec.model_copy(update={"optional_parent_roles": ()})
            for role, spec in SharedOffset.outputs.items()
        },
    )
    changed = compile_definition(SharedOffset).recipe
    assert changed.digest != original.digest


def test_canonical_generator_recipe_bytes_and_digest() -> None:
    from pathlib import Path

    encoded = (
        Path(__file__).resolve().parents[2] / "fixtures/recipes/generator.json"
    ).read_bytes()
    recipe = ExecutionRecipe.model_validate_json(encoded)
    assert canonical_json_bytes(recipe.model_dump(mode="json")) == encoded
    assert recipe.digest == "8ecfc9ea92cc9336e3147a971ab4bf0b"
    assert compile_captured_definition(DataGenerator, recipe).recipe == recipe


def test_canonical_operation_behavior_keeps_exact_bytes() -> None:
    from pathlib import Path

    encoded = (
        Path(__file__).resolve().parents[2] / "fixtures/recipes/generator-behavior.json"
    ).read_bytes()
    recorded = ReplayOperation(
        identity=operation_identity(DataGenerator),
        configuration={},
        behavior=json.loads(encoded),
        artisan_version="0.0.0",
    )
    assert canonical_json_bytes(recorded.behavior) == encoded
    assert canonical_json_bytes(operation_behavior(DataGenerator())) == encoded


def test_python_command_records_replay_flag() -> None:
    behavior = operation_behavior(CsvHead())
    assert behavior["run_function_as_command"] is True
    assert "execute_as_tool" not in behavior
    shared_behavior = operation_behavior(SharedOffset())
    recorded = ReplayOperation(
        identity=operation_identity(SharedOffset),
        configuration={},
        behavior=shared_behavior,
        artisan_version="0.0.0",
    )
    assert recorded.behavior["shared_input_roles"] == ["offset"]


@pytest.mark.parametrize(
    ("definition", "filename", "digest"),
    [
        (SharedOffset, "shared-offset.json", "b5375f950d8a51f700c18cb946bcf1da"),
        (
            NestedSharedOffset,
            "nested-shared-offset.json",
            "f6abf034bed40914fccee3fab4f58cba",
        ),
    ],
)
def test_shared_optional_recipe_keeps_published_canonical_identity(
    definition: type, filename: str, digest: str
) -> None:
    from pathlib import Path

    encoded = (
        Path(__file__).resolve().parents[2] / "fixtures/recipes" / filename
    ).read_bytes()
    recipe = ExecutionRecipe.model_validate_json(encoded)
    assert canonical_json_bytes(recipe.model_dump(mode="json")) == encoded
    assert recipe.digest == digest
    assert compile_captured_definition(definition, recipe).recipe == recipe


def test_composite_independent_input_streams_and_shared_roles_contracts() -> None:
    from enum import StrEnum

    from artisan.composites import CompositeContext, CompositeDefinition
    from artisan.execution import CalledOperation
    from artisan.operations.base.operation_definition import OperationDefinition
    from artisan.schemas import (
        ArtifactResult,
        ExecuteInput,
        OutputSpec,
        PostprocessInput,
    )
    from artisan.schemas.artifact.metric import MetricArtifact
    from artisan.schemas.specs.input_models import PreprocessInput

    class _MultiStreamReducer(OperationDefinition):
        name = "test_contract_multi_stream_reducer"
        independent_input_streams: ClassVar[bool] = True
        per_artifact_dispatch: ClassVar[bool] = False

        class InputRole(StrEnum):
            candidates = "candidates"
            target = "target"
            off_targets = "off_targets"

        class OutputRole(StrEnum):
            scores = "scores"

        inputs: ClassVar = {
            "candidates": InputSpec(artifact_type="metric", materialize=False),
            "target": InputSpec(artifact_type="metric", materialize=False),
            "off_targets": InputSpec(
                artifact_type="metric", required=False, materialize=False
            ),
        }
        outputs: ClassVar = {
            "scores": OutputSpec(
                artifact_type="metric",
                derives_from={"inputs": ["candidates", "target", "off_targets"]},
                optional_parent_roles=("off_targets",),
            )
        }

        def preprocess(self, inputs: PreprocessInput) -> dict[str, object]:
            return {
                role: [a.values for a in artifacts]
                for role, artifacts in inputs.input_artifacts.items()
            }

        def execute_function(self, inputs: ExecuteInput) -> dict[str, object]:
            return dict(inputs.inputs)

        def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
            return ArtifactResult()

    class _IndependentComposite(CompositeDefinition):
        name = "test_contract_independent_composite"
        independent_input_streams: ClassVar[bool] = True

        class InputRole(StrEnum):
            candidates = "candidates"
            target = "target"
            off_targets = "off_targets"

        class OutputRole(StrEnum):
            scores = "scores"

        inputs: ClassVar = dict(_MultiStreamReducer.inputs)
        outputs: ClassVar = {"scores": OutputSpec(artifact_type="metric")}

        def compose(self, ctx: CompositeContext) -> None:
            scored = ctx.call(
                _MultiStreamReducer,
                inputs={
                    "candidates": ctx.input("candidates"),
                    "target": ctx.input("target"),
                    "off_targets": ctx.input("off_targets"),
                },
            )
            ctx.output("scores", scored.output("scores"))

    class _OuterWrappingIndependent(CompositeDefinition):
        name = "test_contract_outer_wrapping_independent"
        independent_input_streams: ClassVar[bool] = True

        class InputRole(StrEnum):
            candidates = "candidates"
            target = "target"
            off_targets = "off_targets"

        class OutputRole(StrEnum):
            scores = "scores"

        inputs: ClassVar = dict(_MultiStreamReducer.inputs)
        outputs: ClassVar = {"scores": OutputSpec(artifact_type="metric")}

        def compose(self, ctx: CompositeContext) -> None:
            inner = ctx.call(
                _IndependentComposite,
                inputs={
                    "candidates": ctx.input("candidates"),
                    "target": ctx.input("target"),
                    "off_targets": ctx.input("off_targets"),
                },
            )
            ctx.output("scores", inner.output("scores"))

    plan = compile_definition(_IndependentComposite)
    assert plan.recipe.policy.independent_input_streams is True
    assert plan.recipe.policy.shared_input_roles == ()
    assert (
        compile_captured_definition(_IndependentComposite, plan.recipe).recipe
        == plan.recipe
    )

    # Nested compilation preserves independent_input_streams without failing RootSelection.
    nested_plan = compile_definition(_OuterWrappingIndependent)
    assert nested_plan.calls[0].plan.recipe.policy.independent_input_streams is True

    # CalledOperation capture preserves composite independent_input_streams policy.
    parent_plan = compile_definition(
        DataGenerator,
        called_operations={"score": CalledOperation(_IndependentComposite)},
    )
    assert (
        parent_plan.recipe.called_operations[0].policy.independent_input_streams is True
    )

    # Reject explicit pairing or scientific batching on whole-stream composite.
    with pytest.raises(ValueError, match="Whole-stream"):
        compile_definition(_IndependentComposite, group_by=GroupByStrategy.ZIP)
    with pytest.raises(ValueError, match="Whole-stream"):
        compile_definition(
            _IndependentComposite, batch_strategy={"artifacts_per_unit": 2}
        )

    class _IndependentWithGroupBy(_IndependentComposite):
        name = "test_contract_independent_with_group_by"
        group_by: GroupByStrategy | None = GroupByStrategy.ZIP

    with pytest.raises(ValueError, match="Independent streams"):
        compile_definition(_IndependentWithGroupBy)

    class _IndependentWithShared(_IndependentComposite):
        name = "test_contract_independent_with_shared"
        shared_input_roles: ClassVar[tuple[str, ...]] = ("target",)

    with pytest.raises(ValueError, match="independent"):
        compile_definition(_IndependentWithShared)

    class _SharedComposite(CompositeDefinition):
        name = "test_contract_shared_composite"
        shared_input_roles: ClassVar[tuple[str, ...]] = ("offset",)

        class InputRole(StrEnum):
            source = "source"
            offset = "offset"
            context = "context"

        class OutputRole(StrEnum):
            metrics = "metrics"

        inputs: ClassVar = dict(SharedOffset.inputs)
        outputs: ClassVar = {"metrics": OutputSpec(artifact_type="metric")}

        def compose(self, ctx: CompositeContext) -> None:
            step = ctx.call(
                SharedOffset,
                inputs={
                    "source": ctx.input("source"),
                    "offset": ctx.input("offset"),
                    "context": ctx.input("context"),
                },
            )
            ctx.output("metrics", step.output("metrics"))

    shared_plan = compile_definition(_SharedComposite)
    assert shared_plan.recipe.policy.shared_input_roles == ("offset",)
    assert (
        compile_captured_definition(_SharedComposite, shared_plan.recipe).recipe
        == shared_plan.recipe
    )

    class _OuterWrappingShared(_SharedComposite):
        name = "test_contract_outer_wrapping_shared"

        def compose(self, ctx: CompositeContext) -> None:
            inner = ctx.call(
                _SharedComposite,
                inputs={
                    "source": ctx.input("source"),
                    "offset": ctx.input("offset"),
                    "context": ctx.input("context"),
                },
            )
            ctx.output("metrics", inner.output("metrics"))

    outer_shared = compile_definition(_OuterWrappingShared)
    assert outer_shared.calls[0].plan.recipe.policy.shared_input_roles == ("offset",)

    # Invalid shared_input_roles on composites are rejected identically to creators.
    for bad_roles in (("offset", "offset"), ("missing",), ("context",)):
        bad_cls = type(
            "InvalidCompositeSharing",
            (_SharedComposite,),
            {
                "name": f"bad_comp_sharing_{len(bad_roles)}_{bad_roles[0]}",
                "shared_input_roles": bad_roles,
            },
        )
        with pytest.raises(ValueError, match="Shared"):
            compile_definition(bad_cls)

    class _AllSharedComposite(_SharedComposite):
        name = "test_contract_all_shared_composite"
        shared_input_roles: ClassVar[tuple[str, ...]] = ("source", "offset", "context")
        inputs: ClassVar = {
            role: InputSpec(artifact_type="metric", materialize=False)
            for role in SharedOffset.inputs
        }

    with pytest.raises(ValueError, match="nonshared"):
        compile_definition(_AllSharedComposite)
    del MetricArtifact
