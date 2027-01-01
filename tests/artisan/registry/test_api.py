"""Tests for ``artisan.registry.api`` — list_operations, describe, examples."""

from __future__ import annotations

import pytest

from artisan.composites.base.composite_definition import CompositeDefinition
from artisan.errors import ArtisanError
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.registry import describe, examples, list_operations


@pytest.fixture(autouse=True)
def _populated_registry() -> None:
    """Force built-in op imports so the registry has content."""
    import artisan.operations.curator
    import artisan.operations.examples  # noqa: F401


class TestListOperations:
    def test_returns_sorted_summaries(self) -> None:
        summaries = list_operations()
        names = [s.name for s in summaries]
        assert names == sorted(names)
        registered = {
            name
            for name, cls in OperationDefinition._registry.items()
            if not cls.internal
        } | {
            name
            for name, cls in CompositeDefinition._registry.items()
            if not cls.internal
        }
        assert {s.name for s in summaries} == registered

    def test_filter_by_kind_curator_excludes_creators(self) -> None:
        curators = list_operations(kind="curator")
        assert all(s.kind == "curator" for s in curators)
        names = {s.name for s in curators}
        assert "filter" in names
        assert "merge" in names
        assert "data_transformer" not in names

    def test_filter_by_kind_creator_excludes_curators(self) -> None:
        creators = list_operations(kind="creator")
        assert all(s.kind == "creator" for s in creators)
        names = {s.name for s in creators}
        assert "data_transformer" in names
        assert "filter" not in names

    def test_query_filters_by_name_substring(self) -> None:
        results = list_operations(query="transformer")
        names = [s.name for s in results]
        assert "data_transformer" in names
        assert all("transformer" in s.name.lower() for s in results)

    def test_filter_by_tag(self) -> None:
        results = list_operations(tag="fixture")
        names = {s.name for s in results}
        assert "_test_docstring_only_op" in names
        assert all("fixture" in s.tags for s in results)

    def test_unknown_tag_returns_empty(self) -> None:
        assert list_operations(tag="no_such_tag_anywhere") == []

    def test_filters_and_together(self) -> None:
        assert {s.name for s in list_operations(kind="creator", tag="fixture")} == {
            "_test_docstring_only_op"
        }
        assert list_operations(kind="curator", tag="fixture") == []


class TestDescribe:
    def test_csv_ingester_has_one_current_registry_contract(self) -> None:
        names = [summary.name for summary in list_operations()]
        assert names.count("ingest_csv") == 1
        assert "ingest_data" not in names
        metadata = describe("ingest_csv")
        assert metadata.output_roles == ["csv"]
        assert metadata.outputs["csv"].artifact_type == "csv"
        with pytest.raises(ArtisanError) as error:
            describe("ingest_data")
        assert error.value.code == "unknown_operation"

    def test_returns_full_metadata_for_known_op(self) -> None:
        meta = describe("data_transformer")
        assert meta.name == "data_transformer"
        assert meta.kind == "creator"
        assert meta.class_name == "DataTransformer"
        assert meta.import_path == "artisan.operations.examples:DataTransformer"
        assert meta.group_by is None
        assert meta.independent_input_streams is False
        assert meta.has_command_environment is False
        assert meta.input_roles == ["dataset"]
        assert meta.output_roles == ["dataset"]
        assert meta.source_module.startswith("artisan.operations.examples")
        assert "scale_factor" in meta.params_schema["properties"]

    def test_describe_resolves_camel_case_class_name_and_reports_group_by_and_env(
        self, tmp_path
    ) -> None:
        from typing import ClassVar

        from artisan.schemas.enums import GroupByStrategy
        from artisan.schemas.operation_config.environment import Environment
        from artisan.schemas.operation_config.tool_spec import ToolSpec

        assert describe("IngestCSV").name == "ingest_csv"
        assert describe("DataGenerator").name == "data_generator"
        assert describe("Merge").independent_input_streams is True
        assert describe("data_transformer_script").group_by == "ancestor_descendant"

        class _EnvOp(OperationDefinition):
            name: ClassVar[str] = "_test_api_env_op"
            description: ClassVar[str] = "Command op with foreign environment."
            group_by: GroupByStrategy | None = GroupByStrategy.ZIP
            tool: ToolSpec | None = ToolSpec(executable="echo")
            environment: Environment | None = Environment.from_pixi(
                tmp_path / "pyproject.toml", name="gpu"
            )

            def execute_command(self, _inputs):
                return ["echo", "ok"]

        try:
            meta = describe("_EnvOp")
            assert meta.name == "_test_api_env_op"
            assert meta.class_name == "_EnvOp"
            assert meta.group_by == "zip"
            assert meta.has_command_environment is True
            assert meta.import_path == f"{_EnvOp.__module__}:{_EnvOp.__qualname__}"
        finally:
            OperationDefinition._registry.pop("_test_api_env_op", None)

    def test_describe_rejects_ambiguous_class_name_with_suggestions(self) -> None:
        def _make_first() -> type[OperationDefinition]:
            class _SharedNameOp(OperationDefinition):
                name = "_test_api_shared_a"
                description = "First."

                def execute_function(self, inputs):
                    return None

            return _SharedNameOp

        def _make_second() -> type[OperationDefinition]:
            class _SharedNameOp(OperationDefinition):
                name = "_test_api_shared_b"
                description = "Second."

                def execute_function(self, inputs):
                    return None

            return _SharedNameOp

        _make_first()
        _make_second()
        try:
            with pytest.raises(ArtisanError) as exc_info:
                describe("_SharedNameOp")
            assert exc_info.value.code == "unknown_operation"
            assert exc_info.value.envelope.suggestions == [
                "_test_api_shared_a",
                "_test_api_shared_b",
            ]
        finally:
            OperationDefinition._registry.pop("_test_api_shared_a", None)
            OperationDefinition._registry.pop("_test_api_shared_b", None)

    def test_unknown_operation_raises_artisan_error(self) -> None:
        with pytest.raises(ArtisanError) as exc_info:
            describe("does_not_exist")
        assert exc_info.value.code == "unknown_operation"
        assert exc_info.value.envelope.field == "name"
        assert exc_info.value.envelope.hint is not None
        assert "--load-module" in exc_info.value.envelope.hint
        assert "load_modules=" in exc_info.value.envelope.hint

    def test_unknown_operation_suggests_close_match(self) -> None:
        with pytest.raises(ArtisanError) as exc_info:
            describe("data_transformr")
        assert "data_transformer" in exc_info.value.envelope.suggestions

        with pytest.raises(ArtisanError) as exc_info:
            describe("IngestCV")
        assert "ingest_csv" in exc_info.value.envelope.suggestions

    def test_unknown_example_op_hints_examples_module_in_fresh_process(self) -> None:
        import json
        import subprocess
        import sys

        result = subprocess.run(
            [
                sys.executable,
                "-c",
                (
                    "import json; from artisan.registry import describe, discover; "
                    "discover(include_environment=False); "
                    "from artisan.errors import ArtisanError\n"
                    "try:\n"
                    "    describe('DataGenerator')\n"
                    "except ArtisanError as exc:\n"
                    "    print(json.dumps(exc.to_dict()))\n"
                ),
            ],
            capture_output=True,
            text=True,
            timeout=30,
            check=True,
        )
        envelope = json.loads(result.stdout)
        assert envelope["code"] == "unknown_operation"
        assert "--load-module artisan.operations.examples" in envelope["hint"]

    def test_input_spec_metadata_populated(self) -> None:
        meta = describe("data_transformer")
        spec = meta.inputs["dataset"]
        assert spec.artifact_type == "csv"
        assert spec.required is True
        assert spec.materialize is True

    def test_output_spec_metadata_populated(self) -> None:
        meta = describe("data_transformer")
        spec = meta.outputs["dataset"]
        assert spec.artifact_type == "csv"


class TestExamples:
    def test_returns_declared_examples(self) -> None:
        result = examples("_test_docstring_only_op")
        assert len(result) == 1
        assert result[0].description == "Minimal example."
        assert result[0].params == {"alpha": 2}

    def test_empty_for_op_without_examples(self) -> None:
        result = examples("data_transformer")
        assert result == []

    def test_returns_deep_copies_of_mutable_example_data(self) -> None:
        result = examples("_test_docstring_only_op")

        result[0].params["alpha"] = 99
        result[0].inputs["dataset"] = "different_step"

        fresh = examples("_test_docstring_only_op")
        assert fresh[0].params == {"alpha": 2}
        assert fresh[0].inputs == {"dataset": "upstream_step"}

    def test_describe_returns_deep_copies_of_mutable_example_data(self) -> None:
        metadata = describe("_test_docstring_only_op")

        metadata.examples[0].params["alpha"] = 99
        metadata.examples[0].inputs["dataset"] = "different_step"

        fresh = describe("_test_docstring_only_op")
        assert fresh.examples[0].params == {"alpha": 2}
        assert fresh.examples[0].inputs == {"dataset": "upstream_step"}

    def test_unknown_operation_raises_artisan_error(self) -> None:
        with pytest.raises(ArtisanError) as exc_info:
            examples("does_not_exist")
        assert exc_info.value.code == "unknown_operation"


class TestFixtureRegistration:
    """Sanity: the conftest fixture op registered and is described correctly."""

    def test_fixture_op_appears_in_list_operations(self) -> None:
        names = {s.name for s in list_operations()}
        assert "_test_docstring_only_op" in names

    def test_fixture_op_tags_round_trip(self) -> None:
        meta = describe("_test_docstring_only_op")
        assert meta.tags == ["test", "fixture"]


class TestCompositesAndEnrichedMetadata:
    def test_composites_appear_in_list_describe_and_examples(self) -> None:
        from enum import StrEnum, auto
        from typing import ClassVar

        from artisan.composites import CompositeContext, CompositeDefinition
        from artisan.composites.examples import GenerateAndScore, TransformAndScore
        from artisan.operations.base.operation_example import OperationExample
        from artisan.operations.examples import DataTransformer, MetricCalculator
        from artisan.schemas import InputSpec, OutputSpec

        _ = (GenerateAndScore, TransformAndScore)

        class _TaggedComposite(CompositeDefinition):
            name: ClassVar[str] = "_test_api_tagged_composite"
            description: ClassVar[str] = "Tagged composite for registry tests."
            tags: ClassVar[list[str]] = ["composite_test"]
            examples: ClassVar[list[OperationExample]] = [
                OperationExample(
                    description="Run tagged composite.",
                    inputs={"dataset": "gen"},
                )
            ]

            class InputRole(StrEnum):
                dataset = auto()

            class OutputRole(StrEnum):
                metrics = auto()

            inputs: ClassVar[dict[str, InputSpec]] = {
                InputRole.dataset: InputSpec(artifact_type="csv", required=True),
            }
            outputs: ClassVar[dict[str, OutputSpec]] = {
                OutputRole.metrics: OutputSpec(artifact_type="metric"),
            }

            def compose(self, ctx: CompositeContext) -> None:
                transformed = ctx.call(
                    DataTransformer,
                    name="transform",
                    inputs={"dataset": ctx.input("dataset")},
                )
                scored = ctx.call(
                    MetricCalculator,
                    name="score",
                    inputs={"dataset": transformed.output("dataset")},
                )
                ctx.output("metrics", scored.output("metrics"))

        try:
            composites = list_operations(kind="composite")
            names = {s.name for s in composites}
            assert {
                "transform_and_score",
                "generate_and_score",
                "_test_api_tagged_composite",
            } <= names
            assert all(s.kind == "composite" for s in composites)
            assert [s.name for s in list_operations(tag="composite_test")] == [
                "_test_api_tagged_composite"
            ]

            meta = describe("_test_api_tagged_composite")
            assert meta.kind == "composite"
            assert meta.calls_operations is False
            assert meta.composition is not None
            assert meta.composition.status == "compiled_defaults"
            assert [c.call_path for c in meta.composition.calls] == [
                ["transform"],
                ["score"],
            ]
            assert meta.composition.exports == {"metrics": ["score.metrics"]}
            assert [
                (e.call_path, e.role, e.consumed_by)
                for e in meta.composition.ephemeral_outputs
            ] == [(["transform"], "dataset", ["score"])]
            assert len(examples("_test_api_tagged_composite")) == 1
        finally:
            CompositeDefinition._registry.pop("_test_api_tagged_composite", None)

    def test_required_param_composite_degrades_gracefully_and_recompiles_with_params(
        self,
    ) -> None:
        from enum import StrEnum, auto
        from typing import ClassVar

        from pydantic import BaseModel, Field

        from artisan.composites import CompositeContext, CompositeDefinition
        from artisan.operations.examples import DataTransformer, MetricCalculator
        from artisan.schemas import InputSpec, OutputSpec

        class _RequiredParamsComposite(CompositeDefinition):
            name: ClassVar[str] = "_test_api_required_param_composite"
            description: ClassVar[str] = "Requires scale_factor."

            class InputRole(StrEnum):
                dataset = auto()

            class OutputRole(StrEnum):
                metrics = auto()

            inputs: ClassVar[dict[str, InputSpec]] = {
                InputRole.dataset: InputSpec(artifact_type="csv", required=True),
            }
            outputs: ClassVar[dict[str, OutputSpec]] = {
                OutputRole.metrics: OutputSpec(artifact_type="metric"),
            }

            class Params(BaseModel):
                scale_factor: float = Field(description="Required multiplier.")

            params: Params

            def compose(self, ctx: CompositeContext) -> None:
                t = ctx.call(
                    DataTransformer,
                    name="transform",
                    inputs={"dataset": ctx.input("dataset")},
                    params={"scale_factor": self.params.scale_factor},
                )
                s = ctx.call(
                    MetricCalculator,
                    name="score",
                    inputs={"dataset": t.output("dataset")},
                )
                ctx.output("metrics", s.output("metrics"))

        try:
            meta = describe("_test_api_required_param_composite")
            assert meta.composition is not None
            assert meta.composition.status == "requires_params"
            assert meta.composition.required_params == ["scale_factor"]
            assert meta.composition.calls == []
            assert "scale_factor" in meta.params_schema["properties"]

            compiled = describe(
                "_test_api_required_param_composite", params={"scale_factor": 2.5}
            )
            assert compiled.composition is not None
            assert compiled.composition.status == "compiled_params"
            assert [c.call_path for c in compiled.composition.calls] == [
                ["transform"],
                ["score"],
            ]
            assert compiled.composition.calls[0].params["scale_factor"] == 2.5
            assert compiled.composition.calls[1].params == {}

            with pytest.raises(ArtisanError) as exc_info:
                describe("data_transformer", params={"scale_factor": 2.0})
            assert exc_info.value.code == "param_type_mismatch"
        finally:
            CompositeDefinition._registry.pop(
                "_test_api_required_param_composite", None
            )

    def test_enriched_input_and_output_spec_metadata_and_calls_operations(self) -> None:
        from enum import StrEnum, auto
        from typing import Any, ClassVar

        from artisan.schemas import CSVArtifact, InputSpec, OutputSpec
        from artisan.schemas.artifact.types import ArtifactTypes
        from artisan.schemas.operation_config.tool_spec import ToolSpec
        from artisan.schemas.specs.input_models import PreprocessInput

        default_csv = CSVArtifact.draft(b"a\n1\n", "default.csv").finalize()

        class _EnrichedOp(OperationDefinition):
            name: ClassVar[str] = "_test_api_enriched_op"
            description: ClassVar[str] = "Tests enriched registry spec metadata."
            calls_operations: ClassVar[bool] = True
            tool: ToolSpec | None = ToolSpec(executable="echo")

            class InputRole(StrEnum):
                config = auto()
                dataset = auto()

            class OutputRole(StrEnum):
                metrics = auto()

            inputs: ClassVar[dict[str, InputSpec]] = {
                InputRole.config: InputSpec(
                    artifact_type=ArtifactTypes.CONFIG,
                    required=True,
                    materialize=False,
                    hydrate=True,
                    resolve_references=True,
                    description="Config with references.",
                ),
                InputRole.dataset: InputSpec(
                    artifact_type=ArtifactTypes.CSV,
                    required=False,
                    materialize=False,
                    hydrate=False,
                    with_associated=("metric",),
                    default=(default_csv,),
                    description="Optional dataset with default and associations.",
                ),
            }
            outputs: ClassVar[dict[str, OutputSpec]] = {
                OutputRole.metrics: OutputSpec(
                    artifact_type=ArtifactTypes.METRIC,
                    derives_from={"inputs": ["config", "dataset"]},
                    optional_parent_roles=("dataset",),
                    description="Enriched metric.",
                ),
            }

            def preprocess(self, _inputs: PreprocessInput) -> dict[str, Any]:
                return {}

            def execute_command(self, _inputs: dict[str, Any]) -> list[str]:
                return ["echo", "ok"]

        try:
            meta = describe("_test_api_enriched_op")
            assert meta.calls_operations is True
            assert meta.composition is None

            cfg = meta.inputs["config"]
            assert cfg.resolve_references is True
            assert cfg.hydrate is True
            assert cfg.has_default is False
            assert cfg.with_associated == []

            ds = meta.inputs["dataset"]
            assert ds.hydrate is False
            assert ds.with_associated == ["metric"]
            assert ds.resolve_references is False
            assert ds.has_default is True

            out = meta.outputs["metrics"]
            assert out.derives_from == {"inputs": ["config", "dataset"]}
            assert out.optional_parent_roles == ["dataset"]
        finally:
            OperationDefinition._registry.pop("_test_api_enriched_op", None)

    def test_internal_definitions_hidden_by_default_and_lazy_import_keeps_listing_deterministic(
        self, tmp_path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from textwrap import dedent

        (tmp_path / "_lazy_internal_helper_mod.py").write_text(
            dedent("""
            from enum import StrEnum, auto
            from typing import ClassVar
            from artisan.operations.base import OperationDefinition
            from artisan.schemas import InputSpec, OutputSpec

            class LazyInternalHelper(OperationDefinition):
                name: ClassVar[str] = "_test_api_lazy_internal_helper"
                description: ClassVar[str] = "Internal helper loaded lazily."
                internal: ClassVar[bool] = True

                class OutputRole(StrEnum):
                    metrics = auto()

                outputs: ClassVar[dict[str, OutputSpec]] = {
                    OutputRole.metrics: OutputSpec(
                        artifact_type="metric", derives_from={"inputs": []}
                    )
                }

                def execute_function(self, inputs):
                    return None
            """)
        )
        (tmp_path / "_lazy_public_composite_mod.py").write_text(
            dedent("""
            from enum import StrEnum, auto
            from typing import ClassVar
            from artisan.composites import CompositeContext, CompositeDefinition
            from artisan.schemas import OutputSpec

            class LazyPublicComposite(CompositeDefinition):
                name: ClassVar[str] = "_test_api_lazy_public_composite"
                description: ClassVar[str] = "Public composite lazily importing internal helper."

                class OutputRole(StrEnum):
                    metrics = auto()

                outputs: ClassVar[dict[str, OutputSpec]] = {
                    OutputRole.metrics: OutputSpec(artifact_type="metric")
                }

                def compose(self, ctx: CompositeContext) -> None:
                    from _lazy_internal_helper_mod import LazyInternalHelper
                    h = ctx.call(LazyInternalHelper, name="helper")
                    ctx.output("metrics", h.output("metrics"))
            """)
        )
        monkeypatch.syspath_prepend(str(tmp_path))

        import importlib
        import sys

        try:
            importlib.import_module("_lazy_public_composite_mod")
            before = [s.name for s in list_operations()]
            assert "_test_api_lazy_public_composite" in before
            assert "_test_api_lazy_internal_helper" not in before

            meta = describe("_test_api_lazy_public_composite")
            assert meta.composition is not None
            assert (
                meta.composition.calls[0].operation == "_test_api_lazy_internal_helper"
            )

            # Listing must remain identical after describe() imported the internal helper.
            after = [s.name for s in list_operations()]
            assert after == before

            # Internal helper is still visible with include_internal=True, describe(), and get().
            all_names = {s.name for s in list_operations(include_internal=True)}
            assert "_test_api_lazy_internal_helper" in all_names
            assert (
                describe("_test_api_lazy_internal_helper").name
                == "_test_api_lazy_internal_helper"
            )
            assert (
                OperationDefinition.get("_test_api_lazy_internal_helper").name
                == "_test_api_lazy_internal_helper"
            )
        finally:
            CompositeDefinition._registry.pop("_test_api_lazy_public_composite", None)
            OperationDefinition._registry.pop("_test_api_lazy_internal_helper", None)
            sys.modules.pop("_lazy_public_composite_mod", None)
            sys.modules.pop("_lazy_internal_helper_mod", None)
