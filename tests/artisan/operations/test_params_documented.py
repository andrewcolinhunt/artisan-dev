"""Regression tests for ``Params`` documentation handling at class definition."""

from __future__ import annotations

from enum import StrEnum, auto
from typing import Any, ClassVar

from pydantic import BaseModel, Field

from artisan.operations.base.operation_definition import OperationDefinition
from artisan.registry.schemas import params_schema_for
from artisan.schemas import ArtifactResult
from artisan.schemas.artifact.types import ArtifactTypes
from artisan.schemas.specs.input_models import (
    ExecuteInput,
    PostprocessInput,
    PreprocessInput,
)
from artisan.schemas.specs.input_spec import InputSpec
from artisan.schemas.specs.output_spec import OutputSpec


class TestImportsCleanly:
    """Ops with documentation should import without raising."""

    def test_field_described_params_imports_cleanly(self) -> None:
        class _Op(OperationDefinition):
            name: ClassVar[str] = "_test_documented_via_field"
            description: ClassVar[str] = "ok"

            class InputRole(StrEnum):
                data = auto()

            class OutputRole(StrEnum):
                data = auto()

            inputs: ClassVar[dict[str, InputSpec]] = {
                InputRole.data: InputSpec(
                    artifact_type=ArtifactTypes.CSV,
                    required=True,
                ),
            }
            outputs: ClassVar[dict[str, OutputSpec]] = {
                OutputRole.data: OutputSpec(
                    artifact_type=ArtifactTypes.CSV,
                    derives_from={"inputs": ["data"]},
                ),
            }

            class Params(BaseModel):
                """Header (no Attributes section)."""

                alpha: int = Field(default=0, description="From Field")

            params: Params = Params()

            def preprocess(self, _inputs: PreprocessInput) -> dict[str, Any]:
                return {}

            def execute_function(self, _inputs: ExecuteInput) -> Any:
                return {}

            def postprocess(self, _inputs: PostprocessInput) -> ArtifactResult:
                return ArtifactResult(success=True)

        assert OperationDefinition._registry[_Op.name] is _Op

    def test_docstring_described_params_imports_cleanly(self) -> None:
        class _Op(OperationDefinition):
            name: ClassVar[str] = "_test_documented_via_docstring"
            description: ClassVar[str] = "ok"

            class InputRole(StrEnum):
                data = auto()

            class OutputRole(StrEnum):
                data = auto()

            inputs: ClassVar[dict[str, InputSpec]] = {
                InputRole.data: InputSpec(
                    artifact_type=ArtifactTypes.CSV,
                    required=True,
                ),
            }
            outputs: ClassVar[dict[str, OutputSpec]] = {
                OutputRole.data: OutputSpec(
                    artifact_type=ArtifactTypes.CSV,
                    derives_from={"inputs": ["data"]},
                ),
            }

            class Params(BaseModel):
                """Header.

                Attributes:
                    alpha: From docstring.
                """

                alpha: int = 0

            params: Params = Params()

            def preprocess(self, _inputs: PreprocessInput) -> dict[str, Any]:
                return {}

            def execute_function(self, _inputs: ExecuteInput) -> Any:
                return {}

            def postprocess(self, _inputs: PostprocessInput) -> ArtifactResult:
                return ArtifactResult(success=True)

        assert OperationDefinition._registry[_Op.name] is _Op

    def test_parameter_less_op_imports_cleanly(self) -> None:
        class _Op(OperationDefinition):
            name: ClassVar[str] = "_test_parameter_less"
            description: ClassVar[str] = "ok"

            class InputRole(StrEnum):
                data = auto()

            class OutputRole(StrEnum):
                data = auto()

            inputs: ClassVar[dict[str, InputSpec]] = {
                InputRole.data: InputSpec(
                    artifact_type=ArtifactTypes.CSV,
                    required=True,
                ),
            }
            outputs: ClassVar[dict[str, OutputSpec]] = {
                OutputRole.data: OutputSpec(
                    artifact_type=ArtifactTypes.CSV,
                    derives_from={"inputs": ["data"]},
                ),
            }

            def preprocess(self, _inputs: PreprocessInput) -> dict[str, Any]:
                return {}

            def execute_function(self, _inputs: ExecuteInput) -> Any:
                return {}

            def postprocess(self, _inputs: PostprocessInput) -> ArtifactResult:
                return ArtifactResult(success=True)

        assert OperationDefinition._registry[_Op.name] is _Op

    def test_empty_params_class_imports_cleanly(self) -> None:
        class _Op(OperationDefinition):
            name: ClassVar[str] = "_test_empty_params"
            description: ClassVar[str] = "ok"

            class InputRole(StrEnum):
                data = auto()

            class OutputRole(StrEnum):
                data = auto()

            inputs: ClassVar[dict[str, InputSpec]] = {
                InputRole.data: InputSpec(
                    artifact_type=ArtifactTypes.CSV,
                    required=True,
                ),
            }
            outputs: ClassVar[dict[str, OutputSpec]] = {
                OutputRole.data: OutputSpec(
                    artifact_type=ArtifactTypes.CSV,
                    derives_from={"inputs": ["data"]},
                ),
            }

            class Params(BaseModel):
                """No fields."""

            params: Params = Params()

            def preprocess(self, _inputs: PreprocessInput) -> dict[str, Any]:
                return {}

            def execute_function(self, _inputs: ExecuteInput) -> Any:
                return {}

            def postprocess(self, _inputs: PostprocessInput) -> ArtifactResult:
                return ArtifactResult(success=True)

        assert OperationDefinition._registry[_Op.name] is _Op


class TestUndocumentedParamsAllowed:
    """Undocumented Params fields import cleanly and omit description metadata."""

    def test_undocumented_params_registers_cleanly_without_raising(self) -> None:
        op_name = "_test_undocumented_allowed"
        OperationDefinition._registry.pop(op_name, None)

        class _Op(OperationDefinition):
            name: ClassVar[str] = op_name
            description: ClassVar[str] = "ok"

            class InputRole(StrEnum):
                data = auto()

            class OutputRole(StrEnum):
                data = auto()

            inputs: ClassVar[dict[str, InputSpec]] = {
                InputRole.data: InputSpec(
                    artifact_type=ArtifactTypes.CSV,
                    required=True,
                ),
            }
            outputs: ClassVar[dict[str, OutputSpec]] = {
                OutputRole.data: OutputSpec(
                    artifact_type=ArtifactTypes.CSV,
                    derives_from={"inputs": ["data"]},
                ),
            }

            class Params(BaseModel):
                """Header without Attributes/Args section."""

                undocumented_field: int = 0
                documented_field: str = Field(default="a", description="Kept.")

            params: Params = Params()

            def preprocess(self, _inputs: PreprocessInput) -> dict[str, Any]:
                return {}

            def execute_function(self, _inputs: ExecuteInput) -> Any:
                return {}

            def postprocess(self, _inputs: PostprocessInput) -> ArtifactResult:
                return ArtifactResult(success=True)

        assert OperationDefinition._registry[op_name] is _Op
        schema = params_schema_for(_Op)
        assert "description" not in schema["properties"]["undocumented_field"]
        assert schema["properties"]["documented_field"]["description"] == "Kept."
