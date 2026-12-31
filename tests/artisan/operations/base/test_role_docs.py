"""Tests for optional InputRole/OutputRole validation and role doc generation."""

from __future__ import annotations

from collections.abc import Mapping
from enum import StrEnum, auto
from pathlib import Path
from typing import Any, ClassVar

import polars as pl
import pytest
from fixtures.retained_pipeline import NativePipelineRunner

from artisan.composites import CompositeContext, CompositeDefinition
from artisan.operations.base import OperationDefinition, PerArtifact
from artisan.orchestration import PipelineManager, StepStatus
from artisan.schemas import (
    ArtifactResult,
    InputSpec,
    MetricArtifact,
    OutputSpec,
    PassthroughResult,
)
from artisan.schemas.artifact.types import ArtifactTypes
from artisan.schemas.specs.input_models import (
    ExecuteInput,
    PostprocessInput,
    PreprocessInput,
)
from artisan.storage import ArtifactStore


class _EnumlessProducer(OperationDefinition):
    """Creator with outputs and no OutputRole enum."""

    name: ClassVar[str] = "_test_enumless_producer"
    outputs: ClassVar[dict[str, OutputSpec]] = {
        "metrics": OutputSpec(
            artifact_type=ArtifactTypes.METRIC,
            derives_from={"inputs": []},
        ),
    }

    def execute_function(self, _inputs: ExecuteInput) -> dict[str, list[int]]:
        return {"values": [7]}

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        result = ArtifactResult()
        for value in inputs.memory_outputs["values"]:
            result.add_artifact(
                "metrics",
                MetricArtifact.draft({"value": value}, "m.json"),
                sources={},
            )
        return result


class _EnumlessTransformer(OperationDefinition):
    """Creator with both inputs and outputs and neither role enum."""

    name: ClassVar[str] = "_test_enumless_transformer"
    inputs: ClassVar[dict[str, InputSpec]] = {
        "source": InputSpec(artifact_type=ArtifactTypes.METRIC, materialize=False),
    }
    outputs: ClassVar[dict[str, OutputSpec]] = {
        "doubled": OutputSpec(
            artifact_type=ArtifactTypes.METRIC,
            derives_from={"inputs": ["source"]},
        ),
    }

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        return {
            "values": PerArtifact(
                [a.values["value"] for a in inputs.input_artifacts["source"]]
            )
        }

    def execute_function(self, inputs: ExecuteInput) -> dict[str, list[int]]:
        return {"values": [value * 2 for value in inputs.inputs["values"]]}

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        result = ArtifactResult()
        for index, value in enumerate(inputs.memory_outputs["values"]):
            result.add_artifact(
                "doubled",
                MetricArtifact.draft({"value": value}, "doubled.json"),
                sources={"source": [inputs.ref("source", index=index)]},
            )
        return result


class _EnumlessCurator(OperationDefinition):
    """Curator with inputs and outputs and neither role enum."""

    name: ClassVar[str] = "_test_enumless_curator"
    inputs: ClassVar[dict[str, InputSpec]] = {
        "items": InputSpec(artifact_type=ArtifactTypes.METRIC),
    }
    outputs: ClassVar[dict[str, OutputSpec]] = {
        "kept": OutputSpec(artifact_type=ArtifactTypes.METRIC),
    }
    hydrate_inputs: ClassVar[bool] = False

    def execute_curator(
        self,
        inputs: Mapping[str, pl.DataFrame],
        step_number: int,
        artifact_store: ArtifactStore,
    ) -> PassthroughResult:
        _ = (step_number, artifact_store)
        return PassthroughResult(
            success=True,
            passthrough={"kept": inputs["items"]["artifact_id"].to_list()},
        )


class _EnumlessComposite(CompositeDefinition):
    """Composite with inputs and outputs and neither role enum."""

    name: ClassVar[str] = "_test_enumless_composite"
    inputs: ClassVar[dict[str, InputSpec]] = {
        "source": InputSpec(artifact_type=ArtifactTypes.METRIC, materialize=False),
    }
    outputs: ClassVar[dict[str, OutputSpec]] = {
        "quadrupled": OutputSpec(artifact_type=ArtifactTypes.METRIC),
    }

    def compose(self, ctx: CompositeContext) -> None:
        first = ctx.call(
            _EnumlessTransformer, inputs={"source": ctx.input("source")}, name="first"
        )
        second = ctx.call(
            _EnumlessTransformer,
            inputs={"source": first.output("doubled")},
            name="second",
        )
        ctx.output("quadrupled", second.output("doubled"))


class TestOptionalRoleEnums:
    """Operations and composites without InputRole/OutputRole define and run cleanly."""

    def test_ops_and_composite_without_role_enums_run_end_to_end(
        self, tmp_path: Path
    ) -> None:
        assert not hasattr(_EnumlessProducer, "OutputRole")
        assert not hasattr(_EnumlessTransformer, "InputRole")
        assert not hasattr(_EnumlessTransformer, "OutputRole")
        assert not hasattr(_EnumlessComposite, "InputRole")
        assert not hasattr(_EnumlessComposite, "OutputRole")
        assert "Input Roles:" in (_EnumlessTransformer.__doc__ or "")
        assert "Output Roles:" in (_EnumlessTransformer.__doc__ or "")

        runner = NativePipelineRunner()
        with PipelineManager.create(
            "optional-roles",
            str(tmp_path / "store"),
            str(tmp_path / "staging"),
            working_root=str(tmp_path / "work"),
        ) as manager:
            produced = manager.run(_EnumlessProducer, step_runner=runner)
            assert produced.status == StepStatus.SUCCEEDED, produced.error

            curated = manager.run(
                _EnumlessCurator,
                inputs={"items": produced.output("metrics")},
                step_runner=runner,
            )
            assert curated.status == StepStatus.SUCCEEDED, curated.error

            composed = manager.run(
                _EnumlessComposite,
                inputs={"source": curated.output("kept")},
                step_runner=runner,
            )
            assert composed.status == StepStatus.SUCCEEDED, composed.error
            assert composed.succeeded_count == 1

    def test_partial_role_enum_declarations_allowed(self) -> None:
        class _OnlyInputRole(OperationDefinition):
            name: ClassVar[str] = "_test_only_input_role"

            class InputRole(StrEnum):
                source = auto()

            inputs: ClassVar[dict[str, InputSpec]] = {
                InputRole.source: InputSpec(artifact_type=ArtifactTypes.CSV),
            }
            outputs: ClassVar[dict[str, OutputSpec]] = {
                "result": OutputSpec(
                    artifact_type=ArtifactTypes.CSV,
                    derives_from={"inputs": ["source"]},
                ),
            }

            def preprocess(self, _inputs: PreprocessInput) -> dict[str, Any]:
                return {}

            def execute_function(self, _inputs: ExecuteInput) -> Any:
                return None

        class _OnlyOutputRole(CompositeDefinition):
            name: ClassVar[str] = "_test_only_output_role_comp"

            class OutputRole(StrEnum):
                result = auto()

            inputs: ClassVar[dict[str, InputSpec]] = {
                "source": InputSpec(artifact_type=ArtifactTypes.CSV),
            }
            outputs: ClassVar[dict[str, OutputSpec]] = {
                OutputRole.result: OutputSpec(artifact_type=ArtifactTypes.CSV),
            }

            def compose(self, ctx: CompositeContext) -> None:
                _ = ctx

        assert OperationDefinition.get("_test_only_input_role") is _OnlyInputRole
        assert CompositeDefinition.get("_test_only_output_role_comp") is _OnlyOutputRole


class TestMismatchedRoleEnumsFailFast:
    """When declared, InputRole and OutputRole must match inputs/outputs keys exactly."""

    def test_extra_input_role_member_raises(self) -> None:
        with pytest.raises(TypeError, match="don't match inputs keys"):

            class _ExtraInput(OperationDefinition):
                name: ClassVar[str] = "_test_extra_input_role"

                class InputRole(StrEnum):
                    data = auto()
                    extra = auto()

                inputs: ClassVar[dict[str, InputSpec]] = {
                    "data": InputSpec(artifact_type=ArtifactTypes.CSV),
                }

                def preprocess(self, _inputs: PreprocessInput) -> dict[str, Any]:
                    return {}

                def execute_function(self, _inputs: ExecuteInput) -> Any:
                    return None

    def test_output_role_declared_with_empty_outputs_raises(self) -> None:
        with pytest.raises(TypeError, match="don't match outputs keys"):

            class _StaleOutput(OperationDefinition):
                name: ClassVar[str] = "_test_stale_output_role"

                class OutputRole(StrEnum):
                    stale = auto()

                outputs: ClassVar[dict[str, OutputSpec]] = {}

                def execute_function(self, _inputs: ExecuteInput) -> Any:
                    return None

    def test_composite_input_role_declared_with_empty_inputs_raises(self) -> None:
        with pytest.raises(TypeError, match="don't match inputs keys"):

            class _StaleCompInput(CompositeDefinition):
                name: ClassVar[str] = "_test_stale_comp_input_role"

                class InputRole(StrEnum):
                    stale = auto()

                inputs: ClassVar[dict[str, InputSpec]] = {}

                def compose(self, ctx: CompositeContext) -> None:
                    _ = ctx
