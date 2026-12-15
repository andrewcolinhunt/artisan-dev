"""Local contract checks for the portable installed-provider qualification driver."""

from __future__ import annotations

import contextlib
import importlib
import json
import os
import subprocess
import sys
from pathlib import Path
from unittest.mock import AsyncMock, Mock

import pytest

from artisan.orchestration.runner_api import (
    CommandOwnershipError,
    OwnershipState,
)


@pytest.fixture
def harness(monkeypatch: pytest.MonkeyPatch):
    directory = Path(__file__).parents[2] / "qualification/modal"
    monkeypatch.syspath_prepend(str(directory))
    monkeypatch.syspath_prepend(str(directory / "application/src"))
    return importlib.import_module("final_named")


def test_qualification_native_rows_preserve_exact_batch_occurrences(
    harness,
    tmp_path: Path,
) -> None:
    assert harness is not None
    from modal_qualification_app import NativeProbe

    from artisan.execution.composition import execute_compiled_plan
    from artisan.execution.compute.local import LocalExecuteRouter
    from artisan.execution.executor import Executor
    from artisan.orchestration.runner_api import compile_definition
    from artisan.schemas import MetricArtifact

    artifacts = [
        MetricArtifact.draft({"input": n, "value": n}, f"{n}.json") for n in (0, 1)
    ]
    for artifact in artifacts:
        artifact.finalize()
    with Executor(working_root=tmp_path) as executor:
        result = execute_compiled_plan(
            compile_definition(NativeProbe),
            {"source": artifacts},
            executor,
            invocation_id="qualification-native",
            execute_adapter=lambda *_: LocalExecuteRouter(),
        ).result
        assert [item.values["input"] for item in result.artifacts["values"]] == [0, 1]
        assert [item.source_input_index for item in result.lineage["values"]] == [0, 1]
        assert all(
            isinstance(item.values["value"], int) for item in result.artifacts["values"]
        )


def test_qualification_two_tools_compile_exact_declared_features(
    harness, tmp_path: Path
) -> None:
    assert harness is not None
    from modal_qualification_app import TwoTools

    from artisan.orchestration.runner_api import compile_definition

    manifest = tmp_path / "pixi.toml"
    manifest.write_text('[workspace]\nname="fixture"\nplatforms=["linux-64"]\n')
    plan = compile_definition(TwoTools, params={"manifest": str(manifest)})
    assert [call.name for call in plan.calls][-2:] == ["tool_a", "tool_b"]
    assert [call.plan.instantiate().environment.name for call in plan.calls[1:]] == [
        "tool-a",
        "tool-b",
    ]


@pytest.mark.parametrize(
    ("mode", "original", "code"), [("normal", 0, 0), ("fail", 0, 0), ("fail", 1, 7)]
)
def test_exact_installed_tool_program_preserves_nonzero_and_json_shape(
    harness,
    tmp_path: Path,
    mode: str,
    original: int,
    code: int,
) -> None:
    assert harness is not None
    from modal_qualification_app import _PROGRAM

    source = tmp_path / "input.json"
    source.write_text(json.dumps({"input": original, "value": original}))
    output = tmp_path / "output.json"
    result = subprocess.run(
        [sys.executable, "-c", _PROGRAM, str(source), str(output), "a", mode, "false"],
        env={**os.environ, "PROBE_ACTIVATION": "alpha"},
        check=False,
        capture_output=True,
        timeout=10,
    )
    assert result.returncode == code, result.stderr.decode()
    if code == 0:
        value = json.loads(output.read_text())
        assert value["value"] == original + 1
        assert value["tools"][0]["activation"] == "alpha"
        assert value["tools"][0]["python"] == sys.executable
    else:
        assert not output.exists()


@pytest.mark.parametrize("failed", [False, True])
def test_pipeline_closes_before_sdk_worker_stop(
    harness,
    prepared,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failed: bool,
) -> None:
    events = []
    report = {}
    progress = Mock()
    pipeline = Mock()
    pipeline.config.pipeline_run_id = "run"
    pipeline.ownership_state.return_value = OwnershipState.CLOSED
    pipeline.cancel.side_effect = lambda: events.append("cancel")
    pipeline.close.side_effect = lambda: events.append("close")

    @contextlib.contextmanager
    def named(*_args):
        try:
            yield Mock()
        finally:
            events.append("worker-stop")

    def exercise(*_args):
        if failed:
            message = "original body"
            raise ValueError(message)

    monkeypatch.setattr(harness, "named_runner", named)
    monkeypatch.setattr(harness.PipelineManager, "create", Mock(return_value=pipeline))
    monkeypatch.setattr(harness, "_exercise", exercise)
    if failed:
        with pytest.raises(ValueError, match="original body"):
            harness.run_group(
                "cpu", prepared[0], tmp_path, tmp_path, tmp_path, report, progress
            )
        assert events == ["cancel", "close", "worker-stop"]
    else:
        harness.run_group(
            "cpu", prepared[0], tmp_path, tmp_path, tmp_path, report, progress
        )
        assert events == ["close", "worker-stop"]


def test_pipeline_body_error_survives_cleanup_error(harness) -> None:
    pipeline = Mock()
    pipeline.cancel.side_effect = OSError("cancel")
    pipeline.close.side_effect = CommandOwnershipError("unresolved")
    pipeline.ownership_state.return_value = OwnershipState.UNKNOWN
    report = {}
    harness._close_pipeline(pipeline, report, Mock(), failed=True)
    assert report["pipeline_cleanup_errors"] == ["OSError", "CommandOwnershipError"]
    assert report["pipeline_ownership"] == "unknown"


@pytest.mark.parametrize("unknown", [False, True])
def test_inventory_failure_cannot_skip_cleanup_or_remove_unknown_scratch(
    harness,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    unknown: bool,
) -> None:
    scratch = tmp_path / "scratch"
    scratch.mkdir()
    (scratch / "owned").write_text("evidence")
    monkeypatch.setattr(
        harness, "installed_inventory", Mock(side_effect=OSError("read failed"))
    )
    report = {
        "passed": True,
        "pipeline_ownership": "unknown" if unknown else "closed",
        "worker_app_cleanup": {"tasks": 0},
    }
    harness.finish_report(scratch, {}, report, Mock())
    assert report["passed"] is False
    assert scratch.exists() is unknown
    assert report["inventory_error"] == "OSError"


def test_scratch_cleanup_failure_is_recorded_separately(
    harness, tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setattr(harness, "installed_inventory", dict)
    monkeypatch.setattr(
        harness.shutil, "rmtree", Mock(side_effect=OSError("remove failed"))
    )
    report = {
        "passed": True,
        "body_error": "ValueError",
        "pipeline_ownership": "closed",
        "worker_app_cleanup": {"tasks": 0},
    }
    harness.finish_report(tmp_path, {}, report, Mock())
    assert report["body_error"] == "ValueError"
    assert report["scratch_cleanup_error"] == "OSError"
    assert report["passed"] is False


def test_stop_application_observes_only_exact_id(
    harness, monkeypatch, tmp_path
) -> None:
    assert harness is not None
    environment = importlib.import_module("final_environment")
    registry = tmp_path / "apps.json"
    registry.write_text(json.dumps({"app_ids": ["ap-owned"], "pending_creations": 0}))
    monkeypatch.setattr(environment, "recorded_apps", lambda: registry)
    control = AsyncMock(
        side_effect=[[], [{"App ID": "ap-owned", "State": "stopped", "Tasks": 0}]]
    )
    monkeypatch.setattr(environment, "app_control", control)
    assert environment.stop_application("ap-owned") == {
        "app_id": "ap-owned",
        "state": "stopped",
        "tasks": 0,
    }
    assert [call.args for call in control.await_args_list] == [
        (registry, "stop", "ap-owned"),
        (registry, "list", "ap-owned"),
    ]


def test_installed_inventory_rejects_editable_application(harness, monkeypatch) -> None:
    owner = Mock()
    owner.read_text.return_value = '{"dir_info":{"editable":true}}'
    monkeypatch.setattr(harness.importlib.metadata, "distribution", lambda _name: owner)
    with pytest.raises(AssertionError):
        harness.installed_inventory()


def test_named_runner_uses_deployed_exact_normal_lookup(
    harness, prepared, tmp_path, monkeypatch
) -> None:
    assert harness is not None
    environment = importlib.import_module("final_environment")
    app = Mock(app_id="ap-owned")
    app.cls.return_value = lambda cls: cls
    report = {}
    monkeypatch.setattr(environment.modal, "App", lambda **_kwargs: app)
    monkeypatch.setattr(environment.modal.Image, "from_id", Mock(return_value=Mock()))
    monkeypatch.setattr(environment, "publish_image", Mock())
    monkeypatch.setattr(
        environment,
        "stop_application",
        lambda identity: {"app_id": identity, "tasks": 0},
    )
    cls_handle = Mock()
    cls_handle.with_options.return_value = Mock(return_value=Mock(assignment=Mock()))
    lookup = Mock(return_value=cls_handle)
    monkeypatch.setattr(environment.modal.Cls, "from_name", lookup)
    from artisan.modal.resolution import function_profile
    from artisan.orchestration.runner_api import RunnerResources

    resources = RunnerResources(cpus=1, memory_gb=1, gpus=0, time_limit="00:03:00")
    with environment.named_runner(
        prepared[0], tmp_path / "pixi.toml", tmp_path, resources, report, Mock()
    ) as runner:
        profile = function_profile(prepared[0].image_id, resources)
        runner._lookup_profile(profile)
        lookup.assert_called_once_with(
            app.deploy.call_args.kwargs["name"],
            "AssignmentWorker",
            environment_name=None,
        )
    assert report["worker_app_cleanup"] == {"app_id": "ap-owned", "tasks": 0}


def test_preparation_failure_writes_bounded_receipt(
    harness, tmp_path, monkeypatch
) -> None:
    preparation = importlib.import_module("final_prepare")
    report = tmp_path / "report.json"
    binding = tmp_path / "binding.json"
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "prepare",
            "--manifest",
            str(tmp_path / "pixi.toml"),
            "--cache-root",
            str(tmp_path),
            "--binding",
            str(binding),
            "--report",
            str(report),
        ],
    )
    monkeypatch.setattr(
        harness, "installed_inventory", lambda: {"qualified": "snapshot"}
    )
    monkeypatch.setattr(
        preparation, "requirements", Mock(side_effect=ValueError("selected credential"))
    )
    assert preparation.main() == 1
    value = json.loads(report.read_text())
    assert value["body_error"] == "ValueError"
    assert value["source_unchanged"] is True
    assert "selected credential" not in report.read_text()
    assert not binding.exists()


def test_application_composite_runs_native_then_both_real_commands(
    harness,
    tmp_path: Path,
) -> None:
    assert harness is not None
    from fixtures.commands import IdentityCommandEnvironment
    from modal_qualification_app import CommandProbe, Seeds, TwoTools

    from artisan.execution.composition import execute_compiled_plan
    from artisan.execution.compute.local import LocalExecuteRouter
    from artisan.execution.compute.prepared import PreparedExecuteRouter
    from artisan.execution.executor import Executor
    from artisan.orchestration.runner_api import compile_definition

    def adapter(operation, _path):
        if not isinstance(operation, CommandProbe):
            return LocalExecuteRouter()
        environment = IdentityCommandEnvironment(
            env={
                "PATH": str(Path(sys.executable).parent) + os.pathsep + os.defpath,
                "PROBE_ACTIVATION": "alpha" if operation.params.role == "a" else "beta",
            }
        )
        return PreparedExecuteRouter(
            None,
            pixi=Path("unused"),
            system_env=Path("/usr/bin/env"),
            runtime_env={},
            command_environment=lambda *_: environment,
        )

    manifest = tmp_path / "pixi.toml"
    manifest.write_text('[workspace]\nname="fixture"\nplatforms=["linux-64"]\n')
    with Executor(working_root=tmp_path / "work") as executor:
        seeds = execute_compiled_plan(
            compile_definition(Seeds),
            {},
            executor,
            invocation_id="seeds",
            execute_adapter=adapter,
        ).result.artifacts["values"]
        values = []
        for index, seed in enumerate(seeds):
            result = execute_compiled_plan(
                compile_definition(TwoTools, params={"manifest": str(manifest)}),
                {"source": [seed]},
                executor,
                invocation_id=f"compose-{index}",
                execute_adapter=adapter,
            ).result
            value = result.artifacts["values"][0].values
            assert [tool["activation"] for tool in value["tools"]] == ["alpha", "beta"]
            assert [tool["role"] for tool in value["tools"]] == ["a", "b"]
            values.append(value["value"])
        assert values == [2, 4]


def test_stop_application_requires_recorded_scope_before_rpc(
    harness, monkeypatch
) -> None:
    assert harness is not None
    environment = importlib.import_module("final_environment")
    control = AsyncMock()
    monkeypatch.setattr(environment, "app_control", control)
    with pytest.raises(ValueError, match="active recorded ownership"):
        environment.stop_application("ap-unrecorded")
    control.assert_not_called()
