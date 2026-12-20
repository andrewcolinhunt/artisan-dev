"""Trusted startup freezes module selection and refuses partial registrations."""

from __future__ import annotations

import importlib
import subprocess
import sys
from pathlib import Path
from textwrap import dedent

import pytest

from artisan.errors import ApplicationRegistrationError
from artisan.operations.base import OperationDefinition
from artisan.registry import (
    bootstrap_applications,
    bootstrapped_applications,
    discover,
)
from artisan.registry.discovery import _reset_bootstrapped_applications
from artisan.schemas.execution.worker_config import WorkerConfig
from artisan.schemas.orchestration.pipeline_config import PipelineConfig
from artisan.utils.application_modules import resolve_application_modules
from artisan.utils.process_call import execute_process_call, serialize_process_call


@pytest.mark.parametrize("value", ["app", [""], ["a..b"], ["a/b"], ["a;secret"], [2]])
@pytest.mark.parametrize("model", [WorkerConfig, PipelineConfig])
def test_application_modules_reject_invalid_names(value: object, model: type) -> None:
    kwargs = {"delta_root": "/delta", "staging_root": "/staging"}
    if model is PipelineConfig:
        kwargs["name"] = "test"
    with pytest.raises(ApplicationRegistrationError):
        model(**kwargs, application_modules=value)


def test_resolution_freezes_environment_before_explicit_modules(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("ARTISAN_LOAD_MODULES", " a.b, ,c.d,a.b ")
    assert resolve_application_modules(["c.d", "e.f"]) == ("a.b", "c.d", "e.f")
    runtime = WorkerConfig(
        delta_root="/delta", staging_root="/staging", application_modules=("a.b",)
    )
    monkeypatch.setenv("ARTISAN_LOAD_MODULES", "malicious.child")
    restored = WorkerConfig.model_validate_json(runtime.model_dump_json())
    call = serialize_process_call(lambda value: value.application_modules, restored)
    assert execute_process_call(call) == ("a.b",)
    assert (
        PipelineConfig(
            name="test", delta_root="/delta", staging_root="/staging"
        ).application_modules
        == ()
    )


def test_bootstrap_ignores_ambient_modules_and_is_idempotent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    marker = tmp_path / "marker"
    (tmp_path / "startup_allowed.py").write_text(
        f"from pathlib import Path\nPath({str(marker)!r}).write_text('loaded')\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setenv("ARTISAN_LOAD_MODULES", "does_not_exist_for_worker")
    bootstrap_applications(("startup_allowed",))
    assert marker.read_text() == "loaded"
    marker.unlink()
    bootstrap_applications(("startup_allowed",))
    assert not marker.exists()


def test_failed_report_import_cannot_be_retried_as_cached_success(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    module = "startup_partial_failure"
    (tmp_path / f"{module}.py").write_text(
        "raise RuntimeError('unsafe-secret-value')\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    assert discover([module], include_environment=False).errors
    with pytest.raises(ApplicationRegistrationError, match="restart") as caught:
        bootstrap_applications((module,))
    assert "unsafe-secret-value" not in str(caught.value.to_dict())
    assert caught.value.__cause__ is None


def test_bootstrap_import_failure_has_no_raw_exception(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    module = "startup_fresh_failure"
    (tmp_path / f"{module}.py").write_text("raise ValueError('unsafe-secret-value')\n")
    monkeypatch.syspath_prepend(str(tmp_path))
    with pytest.raises(ApplicationRegistrationError, match="ValueError") as caught:
        bootstrap_applications((module,), purpose="repair")
    assert "unsafe-secret-value" not in str(caught.value.to_dict())
    assert caught.value.__cause__ is None


def test_bootstrap_rejects_collision_already_seen_by_discovery(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = "startup_collision"
    monkeypatch.setitem(
        sys.modules,
        module,
        importlib.util.module_from_spec(importlib.machinery.ModuleSpec(module, None)),
    )
    monkeypatch.setattr(
        OperationDefinition, "_name_collisions", [("op", module, f"{module}.child")]
    )
    assert not discover([module], include_environment=False).name_collisions
    with pytest.raises(ApplicationRegistrationError, match="Conflicting"):
        bootstrap_applications((module,))


def test_missing_package_is_a_configuration_error() -> None:
    with pytest.raises(ApplicationRegistrationError) as caught:
        bootstrap_applications(("missing_application_for_bootstrap",))
    assert caught.value.error_type == "config"
    assert caught.value.envelope.recovery_hint == "CHECK_INPUT"


@pytest.mark.parametrize(
    "mode", ["strict", "report_then_strict", "parent_then_child", "unrelated"]
)
def test_transitive_collisions_keep_import_attribution_in_fresh_process(tmp_path, mode):
    import os

    package = tmp_path / "review_facade"
    package.mkdir()
    (package / "__init__.py").write_text("import review_shared_ops\n")
    (package / "child.py").write_text("pass\n")
    (tmp_path / "review_unrelated.py").write_text("pass\n")
    (tmp_path / "review_shared_ops.py").write_text(
        "from artisan.operations.examples.data_generator import DataGenerator\n"
        "class ConflictingGenerator(DataGenerator):\n"
        "    name = DataGenerator.name\n"
    )
    script = dedent("""
        import sys
        from artisan.errors import ApplicationRegistrationError
        from artisan.registry import bootstrap_applications, discover
        mode = sys.argv[1]
        if mode != "strict":
            report = discover(["review_facade"], include_environment=False)
            assert len(report.name_collisions) == 1
        if mode == "unrelated":
            bootstrap_applications(("review_unrelated",))
        else:
            try:
                module = "review_facade.child" if mode == "parent_then_child" else "review_facade"
                bootstrap_applications((module,))
            except ApplicationRegistrationError as exc:
                assert "Conflicting" in str(exc)
            else:
                raise AssertionError("transitive collision was accepted")
    """)
    result = subprocess.run(
        [sys.executable, "-c", script, mode],
        env={**os.environ, "PYTHONPATH": os.pathsep.join([str(tmp_path), *sys.path])},
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert result.returncode == 0, result.stderr


def test_bootstrap_rejects_cached_dependency_with_rolled_back_registrations(
    tmp_path: Path,
) -> None:
    (tmp_path / "failed_plugin.py").write_text(
        "import cached_dependency\n"
        "import cached_unrelated\n"
        "raise RuntimeError('unsafe-secret-value')\n"
    )
    package = tmp_path / "cached_dependency"
    package.mkdir()
    (package / "__init__.py").write_text("from . import types\n")
    (package / "types.py").write_text(
        "from artisan.schemas import ArtifactTypes\n"
        "ArtifactTypes.register('dependency_artifact')\n"
    )
    (tmp_path / "cached_unrelated.py").write_text(
        "from artisan.schemas import ArtifactTypes\nArtifactTypes.register('csv')\n"
    )
    script = dedent("""
        import sys

        from artisan.errors import ApplicationRegistrationError
        from artisan.registry import bootstrap_applications, discover
        from artisan.schemas import ArtifactTypes

        sys.path.insert(0, sys.argv[1])
        report = discover(["failed_plugin"], include_environment=False)
        assert [e.error_type for e in report.errors] == ["RuntimeError"]
        assert "cached_dependency.types" in sys.modules
        assert "cached_unrelated" in sys.modules
        assert not hasattr(ArtifactTypes, "DEPENDENCY_ARTIFACT")
        bootstrap_applications(("cached_unrelated",))

        for module in ("cached_dependency", "cached_dependency.types"):
            try:
                bootstrap_applications((module,), purpose="worker startup")
            except ApplicationRegistrationError as exc:
                assert "cached_dependency.types had registrations rolled back" in str(exc)
                assert "restart the interpreter before worker startup" in str(exc)
                assert "unsafe-secret-value" not in str(exc.to_dict())
                assert exc.__cause__ is None
            else:
                raise AssertionError(f"Rolled-back dependency accepted: {module}")
    """)
    result = subprocess.run(
        [sys.executable, "-c", script, str(tmp_path)],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize("outer_fails", [False, True])
def test_bootstrap_rejects_dependency_with_pending_registrations_on_other_thread(
    tmp_path: Path, outer_fails: bool
) -> None:
    (tmp_path / "paused_parent.py").write_text(
        dedent("""
        from __main__ import dependency_loaded, finish_import
        import pending_dependency

        dependency_loaded.set()
        assert finish_import.wait(10)
        """)
        + ('raise RuntimeError("private import error")\n' if outer_fails else "")
    )
    (tmp_path / "pending_dependency.py").write_text(
        dedent("""
        from artisan.operations.base import OperationDefinition


        class PendingOperation(OperationDefinition):
            name = "pending_example"
            description = "Fixture operation."

            def execute_function(self, inputs):
                return None
        """)
    )
    (tmp_path / "unrelated_application.py").write_text("pass\n")
    script = dedent("""
        import sys
        from concurrent.futures import ThreadPoolExecutor
        from threading import Event

        from artisan.errors import ApplicationRegistrationError
        from artisan.operations.base import OperationDefinition
        from artisan.registry import bootstrap_applications, discover

        sys.path.insert(0, sys.argv[1])
        outer_fails = sys.argv[2] == "True"
        dependency_loaded = Event()
        finish_import = Event()
        bootstrap_applications(())
        with ThreadPoolExecutor() as executor:
            attempt = executor.submit(discover, ["paused_parent"], include_environment=False)
            try:
                assert dependency_loaded.wait(10)
                assert "pending_dependency" in sys.modules
                assert "pending_example" not in OperationDefinition.get_all()
                bootstrap_applications(("unrelated_application",))
                try:
                    bootstrap_applications(("pending_dependency",))
                except ApplicationRegistrationError as exc:
                    assert exc.envelope.recovery_hint == "RETRY_LATER"
                    assert exc.__cause__ is None
                else:
                    raise AssertionError("Startup accepted a dependency's pending registrations")
            finally:
                finish_import.set()
            assert bool(attempt.result().errors) is outer_fails

        if outer_fails:
            try:
                bootstrap_applications(("pending_dependency",))
            except ApplicationRegistrationError as exc:
                assert "restart the interpreter" in str(exc)
                assert "private import error" not in str(exc.to_dict())
            else:
                raise AssertionError("Startup accepted a dependency's rolled-back registrations")
            assert "pending_example" not in OperationDefinition.get_all()
        else:
            bootstrap_applications(("pending_dependency",))
            assert OperationDefinition.get("pending_example").__module__ == "pending_dependency"
    """)
    result = subprocess.run(
        [sys.executable, "-c", script, str(tmp_path), str(outer_fails)],
        capture_output=True,
        text=True,
        timeout=30,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr


def test_bootstrapped_applications_records_order_and_deduplicates(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in ("bootstrapped_a", "bootstrapped_b", "bootstrapped_c"):
        (tmp_path / f"{name}.py").write_text("VALUE = 1\n")
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setenv("ARTISAN_LOAD_MODULES", "env_should_not_appear")
    previous = _reset_bootstrapped_applications()
    try:
        assert bootstrapped_applications() == ()
        bootstrap_applications(("bootstrapped_b", "bootstrapped_a"))
        assert bootstrapped_applications() == ("bootstrapped_b", "bootstrapped_a")
        bootstrap_applications(("bootstrapped_a", "bootstrapped_c"))
        assert bootstrapped_applications() == (
            "bootstrapped_b",
            "bootstrapped_a",
            "bootstrapped_c",
        )
    finally:
        _reset_bootstrapped_applications(previous)


def test_bootstrapped_applications_excludes_failed_bootstraps(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "bootstrapped_ok.py").write_text("VALUE = 1\n")
    (tmp_path / "bootstrapped_fail.py").write_text("raise RuntimeError('boom')\n")
    monkeypatch.syspath_prepend(str(tmp_path))
    previous = _reset_bootstrapped_applications()
    try:
        bootstrap_applications(("bootstrapped_ok",))
        with pytest.raises(ApplicationRegistrationError):
            bootstrap_applications(("bootstrapped_fail",))
        assert bootstrapped_applications() == ("bootstrapped_ok",)
    finally:
        _reset_bootstrapped_applications(previous)


def test_bootstrapped_applications_strictly_scoped_inside_worker_scope(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from artisan.execution.application_bootstrap import worker_application_scope

    for name in ("scope_outer_a", "scope_outer_b"):
        (tmp_path / f"{name}.py").write_text("VALUE = 1\n")
    monkeypatch.syspath_prepend(str(tmp_path))
    previous = _reset_bootstrapped_applications()
    try:
        bootstrap_applications(("scope_outer_a", "scope_outer_b"))
        assert bootstrapped_applications() == ("scope_outer_a", "scope_outer_b")
        with worker_application_scope(("scope_outer_a",)):
            assert bootstrapped_applications() == ("scope_outer_a",)
        with worker_application_scope(()):
            assert bootstrapped_applications() == ()
        assert bootstrapped_applications() == ("scope_outer_a", "scope_outer_b")
    finally:
        _reset_bootstrapped_applications(previous)
