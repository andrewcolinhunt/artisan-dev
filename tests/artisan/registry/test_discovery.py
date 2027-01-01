"""Tests for ``artisan.registry.discovery`` — discover, env-var merge, errors."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path
from textwrap import dedent

import pytest

from artisan.composites.base.composite_definition import CompositeDefinition
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.registry import discover, list_operations
from artisan.utils.application_modules import resolve_application_modules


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
        public_composites = sum(
            1 for cls in CompositeDefinition.get_all().values() if not cls.internal
        )
        assert report.operations_count == len(list_operations())
        assert report.composites_count == public_composites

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
        result = resolve_application_modules(["c.d", "e.f"])
        assert result == ("a.b", "c.d", "e.f")

    def test_env_var_empty_returns_kwarg_only(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.delenv("ARTISAN_LOAD_MODULES", raising=False)
        assert resolve_application_modules(["a.b"]) == ("a.b",)

    def test_no_input_returns_empty(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.delenv("ARTISAN_LOAD_MODULES", raising=False)
        assert resolve_application_modules(None) == ()

    def test_env_var_whitespace_stripped(
        self,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("ARTISAN_LOAD_MODULES", " a.b , , c.d ")
        assert resolve_application_modules(None) == ("a.b", "c.d")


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
            name = "valid_composite"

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


        class CollidingComposite(ValidComposite):
            name = "valid_composite"


        class NewComposite(ValidComposite):
            name = "failed_composite"


        class NewArtifact(ValidArtifact):
            artifact_type: str = "failed_artifact"


        class NewType(ValidType):
            key = "failed_artifact"
            table_path = "artifacts/failed"
            model = NewArtifact


        assert ValidOp.get("failed") is NewOp
        assert ValidComposite.get("valid_composite") is ValidComposite
        assert ValidComposite.get("failed_composite") is NewComposite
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
        assert report.sources[-1].classes_registered == ["valid", "valid_composite"]
        assert [(e.error_type, e.error_message) for e in report.errors] == [
            ("RuntimeError", "failure after registrations"),
        ]
        assert report.name_collisions == []
        assert OperationDefinition.get("valid") is ValidOp
        assert "failed" not in OperationDefinition.get_all()
        assert CompositeDefinition.get("valid_composite") is ValidComposite
        assert "failed_composite" not in CompositeDefinition.get_all()
        assert CompositeDefinition._name_collisions == []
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


def _write_demo_app(tmp_path: Path) -> None:
    """Create a synthetic application package declaring ``__artisan_operations__``."""
    pkg = tmp_path / "demo_app"
    ops = pkg / "ops"
    sub = ops / "sub"
    sub.mkdir(parents=True)
    (pkg / "schemas.py").write_text(
        dedent("""
        from artisan.schemas import ArtifactTypeDef, CSVArtifact


        class DemoArtifact(CSVArtifact):
            artifact_type: str = "demo_artifact"


        class DemoArtifactTypeDef(ArtifactTypeDef):
            key = "demo_artifact"
            table_path = "artifacts/demo"
            model = DemoArtifact
        """)
    )
    (pkg / "__init__.py").write_text(
        dedent("""
        from demo_app import schemas as _schemas  # noqa: F401

        __artisan_operations__ = (
            "demo_app.ops.alpha",
            "demo_app.ops.beta",
            "demo_app.ops.sub",
        )
        """)
    )
    (ops / "__init__.py").write_text("")
    # alpha transitively imports beta to verify attribution across sibling imports.
    (ops / "alpha.py").write_text(
        dedent("""
        from artisan.operations.base import OperationDefinition
        from demo_app.ops import beta as _beta  # noqa: F401


        class AlphaOp(OperationDefinition):
            name = "demo_alpha"
            description = "Alpha op."

            def execute_function(self, inputs):
                return None
        """)
    )
    (ops / "beta.py").write_text(
        dedent("""
        from artisan.operations.base import OperationDefinition


        class BetaOp(OperationDefinition):
            name = "demo_beta"
            description = "Beta op."

            def execute_function(self, inputs):
                return None
        """)
    )
    # Nested declaration with a cycle back to itself to test cycle safety.
    (sub / "__init__.py").write_text(
        dedent("""
        __artisan_operations__ = (
            "demo_app.ops.sub",
            "demo_app.ops.sub.gamma",
        )
        """)
    )
    (sub / "gamma.py").write_text(
        dedent("""
        from artisan.operations.base import OperationDefinition


        class GammaOp(OperationDefinition):
            name = "demo_gamma"
            description = "Gamma op."

            def execute_function(self, inputs):
                return None
        """)
    )


class TestDeclaredOperations:
    def test_discover_expands_declared_operations_and_is_idempotent(
        self, tmp_path: Path
    ) -> None:
        _write_demo_app(tmp_path)
        script = dedent("""
            import sys
            from artisan.operations.base import OperationDefinition
            from artisan.registry import discover

            sys.path.insert(0, sys.argv[1])
            first = discover(["demo_app"], include_environment=False)
            assert first.errors == []
            assert first.name_collisions == []
            by_mod = {s.module: s for s in first.sources}
            assert by_mod["demo_app"].kind == "manual"
            assert by_mod["demo_app"].classes_registered == []
            assert by_mod["demo_app.ops.alpha"].kind == "application"
            assert by_mod["demo_app.ops.alpha"].classes_registered == ["demo_alpha"]
            assert by_mod["demo_app.ops.beta"].kind == "application"
            assert by_mod["demo_app.ops.beta"].classes_registered == ["demo_beta"]
            assert by_mod["demo_app.ops.sub"].kind == "application"
            assert by_mod["demo_app.ops.sub.gamma"].kind == "application"
            assert by_mod["demo_app.ops.sub.gamma"].classes_registered == ["demo_gamma"]
            assert {"demo_alpha", "demo_beta", "demo_gamma"} <= set(
                OperationDefinition.get_all()
            )

            second = discover(["demo_app"], include_environment=False)
            assert second.operations_count == first.operations_count
            assert [s.module for s in second.sources] == [s.module for s in first.sources]
            assert [s.kind for s in second.sources] == [s.kind for s in first.sources]
        """)
        _run_fresh(script, tmp_path)

    def test_bootstrap_does_not_expand_declared_operations(
        self, tmp_path: Path
    ) -> None:
        _write_demo_app(tmp_path)
        script = dedent("""
            import sys
            from artisan.operations.base import OperationDefinition
            from artisan.registry import bootstrap_applications
            from artisan.schemas import ArtifactTypeDef

            sys.path.insert(0, sys.argv[1])
            bootstrap_applications(("demo_app",))
            assert ArtifactTypeDef.get("demo_artifact").key == "demo_artifact"
            assert "demo_app.ops.alpha" not in sys.modules
            assert "demo_app.ops.beta" not in sys.modules
            assert "demo_app.ops.sub.gamma" not in sys.modules
            assert "demo_alpha" not in OperationDefinition.get_all()
        """)
        _run_fresh(script, tmp_path)

    def test_out_of_scope_and_invalid_declarations_are_rejected(
        self, tmp_path: Path
    ) -> None:
        (tmp_path / "outside_pkg.py").write_text(
            "raise AssertionError('must never be imported')\n"
        )
        pkg = tmp_path / "scoped_app"
        pkg.mkdir()
        (pkg / "__init__.py").write_text(
            dedent("""
            __artisan_operations__ = ("outside_pkg", "scoped_app.good_op")
            """)
        )
        (pkg / "good_op.py").write_text(
            dedent("""
            from artisan.operations.base import OperationDefinition


            class GoodOp(OperationDefinition):
                name = "scoped_good"
                description = "Good op."

                def execute_function(self, inputs):
                    return None
            """)
        )
        (tmp_path / "bad_shape_app.py").write_text(
            '__artisan_operations__ = "bad_shape_app.not_a_sequence"\n'
        )
        script = dedent("""
            import sys
            from artisan.operations.base import OperationDefinition
            from artisan.registry import discover

            sys.path.insert(0, sys.argv[1])
            report = discover(["scoped_app", "bad_shape_app"], include_environment=False)
            assert "outside_pkg" not in sys.modules
            assert "scoped_good" in OperationDefinition.get_all()
            assert any(
                e.module == "scoped_app" and "outside" in e.error_message
                for e in report.errors
            )
            assert any(
                e.module == "bad_shape_app"
                and e.error_type == "ApplicationRegistrationError"
                for e in report.errors
            )
        """)
        _run_fresh(script, tmp_path)

    def test_failed_declared_op_is_isolated_and_blocks_strict_bootstrap(
        self, tmp_path: Path
    ) -> None:
        pkg = tmp_path / "partial_app"
        pkg.mkdir()
        (pkg / "__init__.py").write_text(
            '__artisan_operations__ = ("partial_app.broken", "partial_app.working")\n'
        )
        (pkg / "broken.py").write_text(
            dedent("""
            from artisan.operations.base import OperationDefinition


            class HalfRegisteredOp(OperationDefinition):
                name = "partial_half"
                description = "Rolls back on error."

                def execute_function(self, inputs):
                    return None


            raise RuntimeError("missing optional runtime")
            """)
        )
        (pkg / "working.py").write_text(
            dedent("""
            from artisan.operations.base import OperationDefinition


            class WorkingOp(OperationDefinition):
                name = "partial_working"
                description = "Still loads."

                def execute_function(self, inputs):
                    return None
            """)
        )
        script = dedent("""
            import sys
            from artisan.errors import ApplicationRegistrationError
            from artisan.operations.base import OperationDefinition
            from artisan.registry import bootstrap_applications, discover

            sys.path.insert(0, sys.argv[1])
            report = discover(["partial_app"], include_environment=False)
            assert "partial_half" not in OperationDefinition.get_all()
            assert "partial_working" in OperationDefinition.get_all()
            assert [(e.module, e.error_type) for e in report.errors] == [
                ("partial_app.broken", "RuntimeError")
            ]
            try:
                bootstrap_applications(("partial_app",), purpose="worker startup")
            except ApplicationRegistrationError as exc:
                assert "restart" in str(exc)
            else:
                raise AssertionError("Poisoned application was accepted by bootstrap")
        """)
        _run_fresh(script, tmp_path)

    def test_lazy_catalog_expansion_for_bootstrapped_and_load_modules_in_fresh_process(
        self, tmp_path: Path
    ) -> None:
        _write_demo_app(tmp_path)
        script = dedent("""
            import sys
            from artisan.errors import ApplicationRegistrationError
            from artisan.execution.application_bootstrap import worker_application_scope
            from artisan.operations.base import OperationDefinition
            from artisan.registry import (
                bootstrap_applications,
                bootstrapped_applications,
                describe,
                examples,
                list_operations,
            )

            sys.path.insert(0, sys.argv[1])
            # 1. bootstrap_applications stays lazy
            bootstrap_applications(("demo_app",))
            assert "demo_app.ops.alpha" not in sys.modules
            assert "demo_alpha" not in OperationDefinition.get_all()

            # 2. Inside empty worker_application_scope, demo_app is NOT expanded
            with worker_application_scope(()):
                assert "demo_alpha" not in {s.name for s in list_operations()}
                assert "demo_app.ops.alpha" not in sys.modules

            # 3. Outside worker scope, list_operations() / describe() / examples() auto-expand
            names = {s.name for s in list_operations()}
            assert {"demo_alpha", "demo_beta", "demo_gamma"} <= names
            assert describe("demo_alpha").name == "demo_alpha"
            assert examples("demo_alpha") == []
        """)
        _run_fresh(script, tmp_path)

        # Separate fresh process: load_modules discovers without mutating bootstrapped_applications()
        script_explicit = dedent("""
            import sys
            from artisan.errors import ApplicationRegistrationError
            from artisan.registry import (
                bootstrapped_applications,
                describe,
                examples,
                list_operations,
            )

            sys.path.insert(0, sys.argv[1])
            assert bootstrapped_applications() == ()
            names = {s.name for s in list_operations(load_modules=["demo_app"])}
            assert {"demo_alpha", "demo_beta", "demo_gamma"} <= names
            assert bootstrapped_applications() == ()
            assert describe("demo_beta", load_modules=["demo_app"]).name == "demo_beta"
            assert examples("demo_gamma", load_modules=["demo_app"]) == []
            assert bootstrapped_applications() == ()

            # Typo / missing module and bare str fail fast with ApplicationRegistrationError
            for bad in (["missing_pkg_xyz"], "demo_app"):
                try:
                    list_operations(load_modules=bad)
                except ApplicationRegistrationError:
                    pass
                else:
                    raise AssertionError(f"Expected ApplicationRegistrationError for {bad!r}")
        """)
        _run_fresh(script_explicit, tmp_path)

    @pytest.mark.parametrize("via_bootstrap", [False, True])
    def test_partial_app_repeated_discovery_succeeds_while_strict_bootstrap_stays_blocked(
        self, tmp_path: Path, via_bootstrap: bool
    ) -> None:
        pkg = tmp_path / "partial_app"
        pkg.mkdir()
        (pkg / "__init__.py").write_text(
            '__artisan_operations__ = ("partial_app.broken", "partial_app.working")\n'
        )
        (pkg / "broken.py").write_text(
            dedent("""
            from pathlib import Path
            from artisan.operations.base import OperationDefinition

            counter = Path(__file__).with_name("broken_imports.txt")
            counter.write_text(str(int(counter.read_text()) + 1 if counter.exists() else 1))

            class HalfOp(OperationDefinition):
                name = "partial_half"
                description = "Rolls back."
                def execute_function(self, inputs):
                    return None

            raise RuntimeError("missing optional dependency")
            """)
        )
        (pkg / "working.py").write_text(
            dedent("""
            from artisan.operations.base import OperationDefinition

            class WorkingOp(OperationDefinition):
                name = "partial_working"
                description = "Loads cleanly."
                def execute_function(self, inputs):
                    return None
            """)
        )
        script = dedent("""
            import sys
            from pathlib import Path
            from artisan.errors import ApplicationRegistrationError
            from artisan.registry import (
                bootstrap_applications,
                describe,
                examples,
                list_operations,
            )

            sys.path.insert(0, sys.argv[1])
            via_bootstrap = sys.argv[2] == "True"
            if via_bootstrap:
                bootstrap_applications(("partial_app",))
                kw = {}
            else:
                kw = {"load_modules": ["partial_app"]}

            # Call 1 expands and isolates broken optional child
            names1 = {s.name for s in list_operations(**kw)}
            assert "partial_working" in names1
            assert "partial_half" not in names1

            # Call 2 must NOT crash or re-import broken optional child
            names2 = {s.name for s in list_operations(**kw)}
            assert "partial_working" in names2
            assert describe("partial_working", **kw).name == "partial_working"
            assert examples("partial_working", **kw) == []

            counter = Path(sys.argv[1]) / "partial_app" / "broken_imports.txt"
            assert int(counter.read_text()) == 1

            # Strict bootstrap_applications remains blocked by isolated broken child
            try:
                bootstrap_applications(("partial_app",), purpose="worker startup")
            except ApplicationRegistrationError as exc:
                assert "restart" in str(exc)
            else:
                raise AssertionError("Strict bootstrap should remain blocked")
        """)
        _run_fresh(script, tmp_path, str(via_bootstrap))


class TestCompositeDiscoveryAndCrossRegistryCollisions:
    @pytest.mark.parametrize("op_first", [True, False])
    def test_cross_registry_collision_keeps_first_and_records_collision(
        self, tmp_path: Path, op_first: bool
    ) -> None:
        (tmp_path / "first_pkg.py").write_text(
            dedent("""
            from artisan.operations.base import OperationDefinition

            class FirstOp(OperationDefinition):
                name = "shared_collision_name"
                description = "Winning op."
                def execute_function(self, inputs):
                    return None
            """)
            if op_first
            else dedent("""
            from artisan.composites import CompositeDefinition

            class FirstComposite(CompositeDefinition):
                name = "shared_collision_name"
                description = "Winning composite."
                def compose(self, ctx):
                    pass
            """)
        )
        (tmp_path / "second_pkg.py").write_text(
            dedent("""
            from artisan.composites import CompositeDefinition

            class SecondComposite(CompositeDefinition):
                name = "shared_collision_name"
                description = "Losing composite."
                def compose(self, ctx):
                    pass
            """)
            if op_first
            else dedent("""
            from artisan.operations.base import OperationDefinition

            class SecondOp(OperationDefinition):
                name = "shared_collision_name"
                description = "Losing op."
                def execute_function(self, inputs):
                    return None
            """)
        )
        script = dedent("""
            import sys
            from artisan.composites import CompositeDefinition
            from artisan.errors import ApplicationRegistrationError
            from artisan.operations.base import OperationDefinition
            from artisan.registry import bootstrap_applications, describe, discover

            sys.path.insert(0, sys.argv[1])
            op_first = sys.argv[2] == "True"
            report = discover(["first_pkg", "second_pkg"], include_environment=False)
            assert len(report.name_collisions) == 1
            col = report.name_collisions[0]
            assert (col.name, col.first_module, col.second_module) == (
                "shared_collision_name",
                "first_pkg",
                "second_pkg",
            )
            if op_first:
                assert "shared_collision_name" in OperationDefinition.get_all()
                assert "shared_collision_name" not in CompositeDefinition.get_all()
                assert describe("shared_collision_name").kind == "creator"
            else:
                assert "shared_collision_name" in CompositeDefinition.get_all()
                assert "shared_collision_name" not in OperationDefinition.get_all()
                assert describe("shared_collision_name").kind == "composite"

            try:
                bootstrap_applications(("second_pkg",), purpose="worker startup")
            except ApplicationRegistrationError as exc:
                assert "Conflicting" in str(exc)
            else:
                raise AssertionError("Cross-registry collision was accepted by bootstrap")
        """)
        _run_fresh(script, tmp_path, str(op_first))

    def test_discovery_attributes_composites_and_excludes_internal_from_counts(
        self, tmp_path: Path
    ) -> None:
        (tmp_path / "comp_pkg.py").write_text(
            dedent("""
            from enum import StrEnum, auto
            from typing import ClassVar
            from artisan.composites import CompositeContext, CompositeDefinition
            from artisan.operations.base import OperationDefinition
            from artisan.schemas import OutputSpec

            class InternalHelper(OperationDefinition):
                name = "comp_pkg_internal_helper"
                description = "Internal helper."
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

            class PublicComposite(CompositeDefinition):
                name = "comp_pkg_public_composite"
                description = "Public composite."

                class OutputRole(StrEnum):
                    metrics = auto()

                outputs: ClassVar[dict[str, OutputSpec]] = {
                    OutputRole.metrics: OutputSpec(artifact_type="metric")
                }

                def compose(self, ctx: CompositeContext) -> None:
                    h = ctx.call(InternalHelper, name="helper")
                    ctx.output("metrics", h.output("metrics"))
            """)
        )
        script = dedent("""
            import sys
            from artisan.registry import discover, list_operations

            sys.path.insert(0, sys.argv[1])
            report = discover(["comp_pkg"], include_environment=False)
            assert report.errors == []
            assert report.operations_count == len(list_operations())
            assert report.composites_count == len(list_operations(kind="composite"))
            assert report.composites_count == 1
            by_mod = {s.module: s for s in report.sources}
            assert "comp_pkg_public_composite" in by_mod["comp_pkg"].classes_registered
            assert "comp_pkg_internal_helper" not in {s.name for s in list_operations()}
        """)
        _run_fresh(script, tmp_path)
