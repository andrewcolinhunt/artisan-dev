"""Tests for ``artisan.registry.discovery`` — discover, env-var merge, errors."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path
from textwrap import dedent

import pytest

from artisan.operations.base.operation_definition import OperationDefinition
from artisan.registry import discover
from artisan.registry.discovery import _manual_modules


class TestDiscoverBuiltIn:
    def test_built_in_sources_present(self) -> None:
        report = discover()
        kinds = [(s.kind, s.module) for s in report.sources]
        assert ("builtin", "artisan.operations.curator") in kinds

    def test_example_ops_not_auto_discovered(self) -> None:
        report = discover()
        modules = [s.module for s in report.sources]
        assert "artisan.operations.examples" not in modules

    def test_operations_count_matches_registry(self) -> None:
        report = discover()
        assert report.operations_count == len(OperationDefinition._registry)

    def test_idempotent_repeated_call_same_counts(self) -> None:
        first = discover()
        second = discover()
        assert first.operations_count == second.operations_count
        assert [s.module for s in first.sources] == [s.module for s in second.sources]


class TestManualModules:
    def test_extra_modules_kwarg_imported(self) -> None:
        report = discover(extra_modules=["artisan.operations.examples"])
        manual = [s for s in report.sources if s.kind == "manual"]
        assert any(s.module == "artisan.operations.examples" for s in manual)

    def test_failing_import_captured_not_raised(self) -> None:
        report = discover(extra_modules=["this.module.does.not.exist"])
        assert any(
            e.module == "this.module.does.not.exist"
            and e.error_type == "ModuleNotFoundError"
            for e in report.errors
        )

    def test_env_var_and_kwarg_merged_and_deduped(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("ARTISAN_LOAD_MODULES", "a.b,c.d")
        result = _manual_modules(["c.d", "e.f"])
        assert result == ["a.b", "c.d", "e.f"]

    def test_env_var_empty_returns_kwarg_only(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.delenv("ARTISAN_LOAD_MODULES", raising=False)
        assert _manual_modules(["a.b"]) == ["a.b"]

    def test_no_input_returns_empty(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.delenv("ARTISAN_LOAD_MODULES", raising=False)
        assert _manual_modules(None) == []

    def test_env_var_whitespace_stripped(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("ARTISAN_LOAD_MODULES", " a.b , , c.d ")
        assert _manual_modules(None) == ["a.b", "c.d"]


class TestNameCollision:
    def test_second_registration_dropped_and_recorded(self) -> None:
        from enum import StrEnum, auto
        from typing import Any, ClassVar

        from pydantic import BaseModel

        from artisan.schemas import ArtifactResult
        from artisan.schemas.artifact.types import ArtifactTypes
        from artisan.schemas.specs.input_models import (
            ExecuteInput,
            PostprocessInput,
            PreprocessInput,
        )
        from artisan.schemas.specs.input_spec import InputSpec
        from artisan.schemas.specs.output_spec import OutputSpec

        op_name = "_test_collision_op"
        OperationDefinition._registry.pop(op_name, None)
        collisions_before = len(OperationDefinition._name_collisions)

        def _make_op() -> type[OperationDefinition]:
            class _Op(OperationDefinition):
                name: ClassVar[str] = op_name
                description: ClassVar[str] = "collision test"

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
                    """Empty params for the collision fixture."""

                params: Params = Params()

                def preprocess(self, _inputs: PreprocessInput) -> dict[str, Any]:
                    return {}

                def execute_function(self, _inputs: ExecuteInput) -> Any:
                    return {}

                def postprocess(self, _inputs: PostprocessInput) -> ArtifactResult:
                    return ArtifactResult(success=True)

            return _Op

        first = _make_op()
        second = _make_op()

        assert OperationDefinition._registry[op_name] is first
        assert OperationDefinition._registry[op_name] is not second
        assert second is not first

        new = OperationDefinition._name_collisions[collisions_before:]
        assert any(entry[0] == op_name for entry in new)

        OperationDefinition._registry.pop(op_name, None)
        OperationDefinition._name_collisions[:] = OperationDefinition._name_collisions[
            :collisions_before
        ]


def test_failed_import_restores_every_registry_in_fresh_process(tmp_path: Path) -> None:
    (tmp_path / "valid_plugin.py").write_text(
        dedent("""
        from artisan.composites import CompositeDefinition
        from artisan.operations.base import OperationDefinition
        from artisan.schemas import ArtifactTypeDef, CSVArtifact


        class ValidOp(OperationDefinition):
            name = "valid"
            description = "First operation."

            def execute_function(self, inputs):
                return None


        class ValidComposite(CompositeDefinition):
            name = "valid"

            def compose(self, ctx):
                pass


        class ValidArtifact(CSVArtifact):
            artifact_type: str = "valid_artifact"


        class ValidType(ArtifactTypeDef):
            key = "valid_artifact"
            table_path = "artifacts/valid"
            model = ValidArtifact
        """)
    )
    (tmp_path / "failed_plugin.py").write_text(
        dedent("""
        from artisan.schemas import ArtifactTypes
        from valid_plugin import ValidArtifact, ValidComposite, ValidOp, ValidType


        class CollidingOp(ValidOp):
            name = "valid"


        class NewOp(ValidOp):
            name = "failed"


        class ReplacementComposite(ValidComposite):
            name = "valid"


        class NewComposite(ValidComposite):
            name = "failed"


        class NewArtifact(ValidArtifact):
            artifact_type: str = "failed_artifact"


        class NewType(ValidType):
            key = "failed_artifact"
            table_path = "artifacts/failed"
            model = NewArtifact


        assert ValidOp.get("failed") is NewOp
        assert ValidComposite.get("valid") is ReplacementComposite
        assert ValidType.get("failed_artifact") is NewType
        assert ArtifactTypes.FAILED_ARTIFACT == "failed_artifact"
        ArtifactTypes.register("CSV")
        ArtifactTypes.register("only_key")
        raise RuntimeError("failure after registrations")
        """)
    )
    script = dedent("""
        import sys

        from artisan.composites import CompositeDefinition
        from artisan.operations.base import OperationDefinition
        from artisan.registry import discover
        from artisan.schemas import ArtifactTypeDef, ArtifactTypes

        sys.path.insert(0, sys.argv[1])
        csv_before = ArtifactTypes.CSV
        report = discover(["valid_plugin", "failed_plugin"], include_environment=False)

        from valid_plugin import ValidComposite, ValidOp, ValidType

        assert report.sources[-1].module == "valid_plugin"
        assert report.sources[-1].classes_registered == ["valid"]
        assert [(e.error_type, e.error_message) for e in report.errors] == [
            ("RuntimeError", "failure after registrations"),
        ]
        assert report.name_collisions == []
        assert OperationDefinition.get("valid") is ValidOp
        assert "failed" not in OperationDefinition.get_all()
        assert CompositeDefinition.get("valid") is ValidComposite
        assert "failed" not in CompositeDefinition.get_all()
        assert ArtifactTypeDef.get("valid_artifact") is ValidType
        assert "failed_artifact" not in ArtifactTypeDef.get_all()
        assert ArtifactTypes.VALID_ARTIFACT == "valid_artifact"
        assert vars(ArtifactTypes)["VALID_ARTIFACT"] == "valid_artifact"
        assert "FAILED_ARTIFACT" not in vars(ArtifactTypes)
        assert ArtifactTypes.CSV is csv_before and "CSV" not in ArtifactTypes
        assert "failed_artifact" not in ArtifactTypes
        assert "only_key" not in ArtifactTypes
        assert not hasattr(ArtifactTypes, "FAILED_ARTIFACT")
        assert not hasattr(ArtifactTypes, "ONLY_KEY")
    """)
    _run_fresh(script, tmp_path)


@pytest.mark.parametrize("fails_in_plugin", [True, False])
def test_discovery_preserves_registrations_from_other_threads(
    tmp_path: Path, fails_in_plugin: bool
) -> None:
    (tmp_path / "paused_plugin.py").write_text(
        dedent("""
        from __main__ import enter_import, continue_import, register_types

        register_types()
        enter_import.set()
        assert continue_import.wait(5)
        """)
        + ('raise RuntimeError("discovery failed")\n' if fails_in_plugin else "")
    )
    script = dedent("""
        import sys
        from concurrent.futures import ThreadPoolExecutor
        from threading import Event

        from artisan.composites import CompositeDefinition
        from artisan.operations.base import OperationDefinition
        from artisan.registry import discover
        from artisan.schemas import ArtifactTypeDef, ArtifactTypes, CSVArtifact

        sys.path.insert(0, sys.argv[1])
        enter_import = Event()
        continue_import = Event()


        def register_types():
            class ConcurrentOp(OperationDefinition):
                name = "threaded_op"
                description = "Used by both threads."

                def execute_function(self, inputs):
                    return None

            class ConcurrentComposite(CompositeDefinition):
                name = "threaded_composite"

                def compose(self, ctx):
                    pass

            class ConcurrentArtifact(CSVArtifact):
                artifact_type: str = "threaded_artifact"

            class ConcurrentType(ArtifactTypeDef):
                key = "threaded_artifact"
                table_path = "artifacts/threaded"
                model = ConcurrentArtifact

            return ConcurrentOp, ConcurrentComposite, ConcurrentType


        with ThreadPoolExecutor() as executor:
            attempt = executor.submit(discover, ["paused_plugin"], include_environment=False)
            try:
                assert enter_import.wait(5)
                winner_op, winner_composite, winner_type = register_types()
            finally:
                continue_import.set()
            report = attempt.result()

        [error] = report.errors
        if sys.argv[2] == "True":
            assert error.error_type == "RuntimeError"
            assert error.error_message == "discovery failed"
        else:
            assert error.error_type == "ValueError"
            assert "Duplicate artifact table path 'artifacts/threaded'" in error.error_message
            assert "paused_plugin" in sys.modules
        assert report.name_collisions == []
        assert OperationDefinition.get("threaded_op") is winner_op
        assert CompositeDefinition.get("threaded_composite") is winner_composite
        assert ArtifactTypeDef.get("threaded_artifact") is winner_type
        assert ArtifactTypes.THREADED_ARTIFACT == "threaded_artifact"
    """)
    _run_fresh(script, tmp_path, str(fails_in_plugin))


def _run_fresh(script: str, tmp_path: Path, *args: str) -> None:
    result = subprocess.run(
        [sys.executable, "-c", script, str(tmp_path), *args],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
