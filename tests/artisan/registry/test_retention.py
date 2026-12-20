"""Tests for static, zero-worker ``describe_retention()`` preflight helper."""

from __future__ import annotations

from enum import StrEnum, auto
from pathlib import Path
from typing import Any, ClassVar

import pytest
from pydantic import BaseModel, Field, ValidationError

from artisan.composites import CompositeContext, CompositeDefinition
from artisan.composites.examples import GenerateAndScore, TransformAndScore
from artisan.errors import ArtisanError, ErrorCode
from artisan.execution import CalledOperation
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.operations.curator.declare_lineage import DeclareLineage
from artisan.operations.curator.filter import Filter
from artisan.operations.curator.merge import Merge
from artisan.operations.examples import DataGenerator, DataTransformer, MetricCalculator
from artisan.registry import RetentionSummary, describe_retention
from artisan.schemas import ArtifactResult, InputSpec, OutputSpec
from artisan.schemas.artifact.types import ArtifactTypes
from artisan.schemas.operation_config.tool_spec import ToolSpec
from artisan.schemas.specs.input_models import (
    ExecuteInput,
    PostprocessInput,
    PreprocessInput,
)


class _StrictNoExecCreator(OperationDefinition):
    """Creator fixture that fails if any execution phase runs during preflight."""

    name: ClassVar[str] = "_test_retention_no_exec_creator"
    description: ClassVar[str] = "Creator producing csv and optional metric."
    internal: ClassVar[bool] = True

    class InputRole(StrEnum):
        dataset = auto()

    class OutputRole(StrEnum):
        dataset = auto()
        extra_metric = auto()

    inputs: ClassVar[dict[str, InputSpec]] = {
        InputRole.dataset: InputSpec(artifact_type=ArtifactTypes.CSV, required=True),
    }
    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.dataset: OutputSpec(
            artifact_type=ArtifactTypes.CSV,
            derives_from={"inputs": ["dataset"]},
        ),
        OutputRole.extra_metric: OutputSpec(
            artifact_type=ArtifactTypes.METRIC,
            required=False,
            derives_from={"inputs": ["dataset"]},
            optional_parent_roles=("dataset",),
        ),
    }

    def preprocess(self, _inputs: PreprocessInput) -> dict[str, Any]:
        msg = "describe_retention must never run preprocess"
        raise AssertionError(msg)

    def execute_function(self, _inputs: ExecuteInput) -> Any:
        msg = "describe_retention must never run execute_function"
        raise AssertionError(msg)

    def postprocess(self, _inputs: PostprocessInput) -> ArtifactResult:
        msg = "describe_retention must never run postprocess"
        raise AssertionError(msg)


class _CallbackCommandOp(OperationDefinition):
    """Command op fixture with calls_operations=True."""

    name: ClassVar[str] = "_test_retention_callback_cmd"
    description: ClassVar[str] = "Command op invoking runtime callback operations."
    internal: ClassVar[bool] = True
    calls_operations: ClassVar[bool] = True
    tool: ToolSpec | None = ToolSpec(executable="echo")

    class OutputRole(StrEnum):
        metrics = auto()

    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.metrics: OutputSpec(
            artifact_type=ArtifactTypes.METRIC,
            derives_from={"inputs": []},
        ),
    }

    def execute_command(self, _inputs: dict[str, Any]) -> list[str]:
        return ["echo", "ok"]


class _ConfigEmitter(OperationDefinition):
    """Creator emitting a config artifact (has reference_policy)."""

    name: ClassVar[str] = "_test_retention_config_emitter"
    description: ClassVar[str] = "Emits an ExecutionConfigArtifact."
    internal: ClassVar[bool] = True

    class InputRole(StrEnum):
        dataset = auto()

    class OutputRole(StrEnum):
        config = auto()

    inputs: ClassVar[dict[str, InputSpec]] = {
        InputRole.dataset: InputSpec(artifact_type=ArtifactTypes.CSV, required=True),
    }
    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.config: OutputSpec(
            artifact_type=ArtifactTypes.CONFIG,
            derives_from={"inputs": ["dataset"]},
        ),
    }

    def preprocess(self, _inputs: PreprocessInput) -> dict[str, Any]:
        return {}

    def execute_function(self, _inputs: ExecuteInput) -> Any:
        return None


class _ParamDependentComposite(CompositeDefinition):
    """Composite with an optional output role toggled by Params."""

    name: ClassVar[str] = "_test_retention_param_dependent"
    description: ClassVar[str] = "Composite with parameter-gated optional output."
    internal: ClassVar[bool] = True

    class InputRole(StrEnum):
        dataset = auto()

    class OutputRole(StrEnum):
        metrics = auto()
        optional_config = auto()

    inputs: ClassVar[dict[str, InputSpec]] = {
        InputRole.dataset: InputSpec(artifact_type=ArtifactTypes.CSV, required=True),
    }
    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.metrics: OutputSpec(artifact_type=ArtifactTypes.METRIC),
        OutputRole.optional_config: OutputSpec(
            artifact_type=ArtifactTypes.CONFIG, required=False
        ),
    }

    class Params(BaseModel):
        emit_config: bool = Field(
            default=False, description="Emit the optional config output."
        )

    params: Params = Field(default_factory=Params)

    def compose(self, ctx: CompositeContext) -> None:
        step = ctx.call(
            _StrictNoExecCreator,
            name="transform",
            inputs={"dataset": ctx.input("dataset")},
        )
        scored = ctx.call(
            MetricCalculator,
            name="score",
            inputs={"dataset": step.output("dataset")},
        )
        ctx.output("metrics", scored.output("metrics"))
        if self.params.emit_config:
            cfg = ctx.call(
                _ConfigEmitter,
                name="make_config",
                inputs={"dataset": step.output("dataset")},
            )
            ctx.output("optional_config", cfg.output("config"))
        else:
            ctx.output("optional_config", [])


class _OuterWrappingUnexportedNested(CompositeDefinition):
    """Nested composite that discards one of its inner composite's exports."""

    name: ClassVar[str] = "_test_retention_nested_discard"
    description: ClassVar[str] = "Outer composite keeping only metrics from child."
    internal: ClassVar[bool] = True

    class InputRole(StrEnum):
        dataset = auto()

    class OutputRole(StrEnum):
        metrics = auto()

    inputs: ClassVar[dict[str, InputSpec]] = {
        InputRole.dataset: InputSpec(artifact_type=ArtifactTypes.CSV, required=True),
    }
    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.metrics: OutputSpec(artifact_type=ArtifactTypes.METRIC),
    }

    def compose(self, ctx: CompositeContext) -> None:
        inner = ctx.call(
            TransformAndScore,
            name="inner",
            inputs={"dataset": ctx.input("dataset")},
        )
        ctx.output("metrics", inner.output("metrics"))


class _RequiredParamComposite(CompositeDefinition):
    """Composite with a required Params field and no default."""

    name: ClassVar[str] = "_test_retention_required_params"
    description: ClassVar[str] = "Requires explicit scale_factor."
    internal: ClassVar[bool] = True

    class InputRole(StrEnum):
        dataset = auto()

    class OutputRole(StrEnum):
        metrics = auto()

    inputs: ClassVar[dict[str, InputSpec]] = {
        InputRole.dataset: InputSpec(artifact_type=ArtifactTypes.CSV, required=True),
    }
    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.metrics: OutputSpec(artifact_type=ArtifactTypes.METRIC),
    }

    class Params(BaseModel):
        scale_factor: float = Field(description="Required multiplier.")

    params: Params

    def compose(self, ctx: CompositeContext) -> None:
        transformed = ctx.call(
            DataTransformer,
            name="transform",
            inputs={"dataset": ctx.input("dataset")},
            params={"scale_factor": self.params.scale_factor},
        )
        scored = ctx.call(
            MetricCalculator,
            name="score",
            inputs={"dataset": transformed.output("dataset")},
        )
        ctx.output("metrics", scored.output("metrics"))


class TestDescribeRetentionCreatorsAndCurators:
    def test_creator_without_callbacks(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.chdir(tmp_path)
        summary = describe_retention(_StrictNoExecCreator)
        assert isinstance(summary, RetentionSummary)
        assert summary.name == "_test_retention_no_exec_creator"
        assert summary.kind == "creator"
        assert summary.calls_operations is False
        assert summary.callback_note is None
        assert summary.ephemeral_composite_outputs == []
        assert summary.ephemeral_callback_outputs == []
        assert [
            (o.role, o.support_policy, o.required) for o in summary.persisted_outputs
        ] == [
            ("dataset", "none", True),
            ("extra_metric", "none", False),
        ]
        assert summary.persisted_outputs[1].optional_parent_roles == ["dataset"]
        assert summary.diagnostics_only.location == "_artisan/diagnostics/"
        assert summary.diagnostics_only.excluded_from_publication_export is True
        # Zero files or stores written.
        assert list(tmp_path.iterdir()) == []

    def test_creator_with_reference_policy_output(self) -> None:
        summary = describe_retention(_ConfigEmitter)
        assert len(summary.persisted_outputs) == 1
        assert summary.persisted_outputs[0].support_policy == "reference_policy"

    def test_creator_calls_operations_without_bindings_sets_callback_note(self) -> None:
        summary = describe_retention(_CallbackCommandOp)
        assert summary.calls_operations is True
        assert summary.ephemeral_callback_outputs == []
        assert summary.callback_note is not None
        assert "ephemeral" in summary.callback_note

    def test_creator_with_creator_and_composite_called_operations(self) -> None:
        summary = describe_retention(
            _CallbackCommandOp,
            called_operations={
                "scorer": CalledOperation(MetricCalculator),
                "refold": CalledOperation(GenerateAndScore, params={"count": 1}),
            },
        )
        assert summary.callback_note is not None
        by_key = {cb.key: cb for cb in summary.ephemeral_callback_outputs}
        assert set(by_key) == {"scorer", "refold"}

        assert by_key["scorer"].kind == "creator"
        assert by_key["scorer"].operation == "metric_calculator"
        assert [o.role for o in by_key["scorer"].outputs] == ["metrics"]
        assert by_key["scorer"].ephemeral_composite_outputs == []

        assert by_key["refold"].kind == "composite"
        assert by_key["refold"].operation == "generate_and_score"
        assert [o.role for o in by_key["refold"].outputs] == ["dataset", "metrics"]
        # Inside GenerateAndScore, generate.datasets is ephemeral.
        nested = by_key["refold"].ephemeral_composite_outputs
        assert [
            (e.call_path, e.role, e.eligible_as_referenced_support) for e in nested
        ] == [(["generate"], "datasets", False)]

    def test_curator_any_passthrough_reports_runtime_any(self) -> None:
        summary = describe_retention(Filter)
        assert summary.kind == "curator"
        assert len(summary.persisted_outputs) == 1
        assert summary.persisted_outputs[0].artifact_type == ArtifactTypes.ANY
        assert summary.persisted_outputs[0].support_policy == "runtime_any"

    def test_curator_with_required_params_succeeds_without_params_and_validates_explicit(
        self,
    ) -> None:
        summary = describe_retention(DeclareLineage)
        assert summary.kind == "curator"
        assert [
            (o.role, o.artifact_type, o.support_policy)
            for o in summary.persisted_outputs
        ] == [("children", ArtifactTypes.ANY, "runtime_any")]
        with pytest.raises(ValidationError):
            describe_retention(DeclareLineage, params={})

    def test_curator_rejects_called_operations(self) -> None:
        with pytest.raises(ValueError, match="called_operations"):
            describe_retention(
                Merge,
                called_operations={"cb": CalledOperation(DataGenerator)},
            )


class TestDescribeRetentionComposites:
    def test_flat_composite_and_parameter_gated_optional_output(self) -> None:
        default_summary = describe_retention(_ParamDependentComposite)
        assert default_summary.kind == "composite"
        by_role = {o.role: o for o in default_summary.persisted_outputs}
        assert by_role["metrics"].emitted_under_params is True
        assert by_role["metrics"].bound_sources == ["score.metrics"]
        assert by_role["metrics"].support_policy == "none"
        assert by_role["optional_config"].emitted_under_params is False
        assert by_role["optional_config"].bound_sources == []
        assert by_role["optional_config"].support_policy == "reference_policy"

        # With optional_config disabled, no active persisted output has a reference policy.
        ephemeral = default_summary.ephemeral_composite_outputs
        assert [
            (e.call_path, e.role, e.consumed_by, e.eligible_as_referenced_support)
            for e in ephemeral
        ] == [
            (["transform"], "dataset", ["score"], False),
            (["transform"], "extra_metric", [], False),
        ]

        # Enabling emit_config activates a config output with reference_policy -> eligible support flips True.
        enabled_summary = describe_retention(
            _ParamDependentComposite, params={"emit_config": True}
        )
        enabled_by_role = {o.role: o for o in enabled_summary.persisted_outputs}
        assert enabled_by_role["optional_config"].emitted_under_params is True
        assert enabled_by_role["optional_config"].bound_sources == [
            "make_config.config"
        ]
        assert [
            (e.call_path, e.role, e.consumed_by, e.eligible_as_referenced_support)
            for e in enabled_summary.ephemeral_composite_outputs
        ] == [
            (["transform"], "dataset", ["score", "make_config"], True),
            (["transform"], "extra_metric", [], True),
        ]

    def test_nested_composite_tracks_leaf_exports_and_consumers(self) -> None:
        summary = describe_retention(GenerateAndScore)
        assert [o.role for o in summary.persisted_outputs] == ["dataset", "metrics"]
        # Exported nested leaf outputs (transform.dataset, score.metrics) are NOT ephemeral.
        assert [
            (e.call_path, e.operation, e.role, e.consumed_by)
            for e in summary.ephemeral_composite_outputs
        ] == [
            (
                ["generate"],
                "data_generator",
                "datasets",
                ["transform_and_score.transform"],
            )
        ]

    def test_nested_composite_reports_unexported_inner_export_as_ephemeral(
        self,
    ) -> None:
        summary = describe_retention(_OuterWrappingUnexportedNested)
        assert [o.role for o in summary.persisted_outputs] == ["metrics"]
        assert [
            (e.call_path, e.operation, e.role, e.consumed_by)
            for e in summary.ephemeral_composite_outputs
        ] == [(["inner", "transform"], "data_transformer", "dataset", ["inner.score"])]

    def test_required_param_composite_requires_params_in_describe_retention(
        self,
    ) -> None:
        with pytest.raises(ValidationError):
            describe_retention(_RequiredParamComposite)
        summary = describe_retention(
            "_test_retention_required_params", params={"scale_factor": 3.0}
        )
        assert [o.role for o in summary.persisted_outputs] == ["metrics"]
        assert [e.role for e in summary.ephemeral_composite_outputs] == ["dataset"]


class TestDescribeRetentionLookupAndFormatting:
    def test_lookup_by_name_and_errors(self) -> None:
        summary = describe_retention("generate_and_score")
        assert summary.name == "generate_and_score"
        assert summary.kind == "composite"

        with pytest.raises(ArtisanError) as exc_info:
            describe_retention("no_such_definition_xyz")
        assert exc_info.value.code == ErrorCode.UNKNOWN_OPERATION

        with pytest.raises(TypeError, match="OperationDefinition"):
            describe_retention(object())  # type: ignore[arg-type]

    def test_format_text_contains_all_retention_buckets(self) -> None:
        text = describe_retention(_ParamDependentComposite).format_text()
        assert "Retention: _test_retention_param_dependent (composite)" in text
        assert "Persisted outputs (2):" in text
        assert "not emitted under current params" in text
        assert "Ephemeral composite outputs (2):" in text
        assert "_artisan/diagnostics/" in text
        assert "excluded from PublicationExport" in text

        cb_text = describe_retention(
            _CallbackCommandOp,
            called_operations={"refold": CalledOperation(GenerateAndScore)},
        ).format_text()
        assert "Ephemeral callback outputs (1):" in cb_text
        assert "refold [generate_and_score, composite]" in cb_text
        assert "Callbacks:" in cb_text
