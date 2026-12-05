"""Local contract checks for the portable installed-provider qualification driver."""

from __future__ import annotations

import contextlib
import importlib
import json
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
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
    store = Mock()
    store.root.side_effect = lambda name: "s3://fixture/" + name
    pipeline = Mock()
    pipeline.config.pipeline_run_id = "run"
    pipeline.ownership_state.return_value = OwnershipState.CLOSED
    pipeline.cancel.side_effect = lambda: events.append("cancel")
    pipeline.close.side_effect = lambda: events.append("close")

    @contextlib.contextmanager
    def shared(*_args):
        yield store
        events.append("store-stop")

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

    monkeypatch.setattr(harness, "shared_store", shared)
    monkeypatch.setattr(harness, "named_runner", named)
    monkeypatch.setattr(harness.PipelineManager, "create", Mock(return_value=pipeline))
    monkeypatch.setattr(harness, "_exercise", exercise)
    monkeypatch.setattr(
        harness,
        "_finish_store",
        lambda *_args, **_kwargs: events.append("store-retain"),
    )
    if failed:
        with pytest.raises(ValueError, match="original body"):
            harness.run_group(
                "cpu", prepared[0], tmp_path, tmp_path, tmp_path, report, progress
            )
        assert events == ["cancel", "close", "worker-stop", "store-retain"]
    else:
        harness.run_group(
            "cpu", prepared[0], tmp_path, tmp_path, tmp_path, report, progress
        )
        assert events == ["close", "worker-stop", "store-retain", "store-stop"]


def test_expected_unknown_does_not_hide_store_preservation_failure(
    harness, tmp_path: Path
) -> None:
    report = {"expected_unknown_retained": True, "pipeline_ownership": "unknown"}
    store = Mock()
    store.storage.filesystem.side_effect = OSError("sensitive credential")
    with pytest.raises(OSError, match="sensitive credential"):
        harness._finish_store(store, tmp_path, report, Mock(), failed=False)
    assert report["store_retention_error"] == "OSError"
    assert "sensitive credential" not in json.dumps(report)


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
        "store_app_cleanup": {"tasks": 0},
        "bucket_removed": True,
        "tunnel_closed": True,
        "queue_context_closed": True,
        "server_cleanup": {"server_closed": True, "tunnel_context_closed": True},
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
        "store_app_cleanup": {"tasks": 0},
        "bucket_removed": True,
        "tunnel_closed": True,
        "queue_context_closed": True,
        "server_cleanup": {"server_closed": True, "tunnel_context_closed": True},
    }
    harness.finish_report(tmp_path, {}, report, Mock())
    assert report["body_error"] == "ValueError"
    assert report["scratch_cleanup_error"] == "OSError"
    assert report["passed"] is False


def test_quarantine_rejects_path_escape_before_local_write(
    harness, tmp_path: Path
) -> None:
    fs = Mock()
    fs.find.return_value = {"bucket/../escape": {"size": 1}}
    store = SimpleNamespace(
        bucket="bucket", storage=SimpleNamespace(filesystem=lambda: fs)
    )
    with pytest.raises(AssertionError):
        harness._quarantine(store, tmp_path, {})
    fs.open.assert_not_called()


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
    report = {}
    monkeypatch.setattr(environment.modal, "App", lambda: app)
    monkeypatch.setattr(environment, "_function", Mock())
    monkeypatch.setattr(environment, "publish_image", Mock())
    monkeypatch.setattr(
        environment,
        "stop_application",
        lambda identity: {"app_id": identity, "tasks": 0},
    )
    lookup = Mock()
    monkeypatch.setattr(environment.modal.Function, "from_name", lookup)
    from artisan.orchestration.runner_api import RunnerResources

    resources = RunnerResources(cpus=1, memory_gb=1, gpus=0, time_limit="00:03:00")
    with environment.named_runner(
        prepared[0], tmp_path / "pixi.toml", tmp_path, resources, report, Mock()
    ) as runner:
        profile = environment.function_profile(prepared[0].image_id, resources)
        runner._lookup_profile(prepared[0], profile)
        lookup.assert_called_once_with(
            app.deploy.call_args.kwargs["name"], "assignment"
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


@pytest.mark.parametrize("body_fails", [False, True])
def test_shared_store_cleanup_validation_preserves_body_error(
    harness,
    monkeypatch,
    body_fails: bool,
) -> None:
    assert harness is not None
    import deltalake

    environment = importlib.import_module("final_environment")
    control = Mock()
    control.get.return_value = {
        "url": "https://owned.example.invalid",
        "region": "us-east",
        "cloud": "test-cloud",
    }
    call = Mock()
    call.get.return_value = {"server_closed": False, "tunnel_context_closed": True}
    function = Mock()
    function.spawn.return_value = call
    app = Mock(app_id="ap-store")
    app.function.return_value = lambda _function: function
    app.run.return_value = contextlib.nullcontext()
    monkeypatch.setattr(environment.modal, "App", lambda: app)
    monkeypatch.setattr(environment.modal.Secret, "from_dict", Mock())
    monkeypatch.setattr(environment.modal.Image, "from_registry", Mock())
    monkeypatch.setattr(
        environment.modal.Queue, "ephemeral", lambda: contextlib.nullcontext(control)
    )
    monkeypatch.setattr(environment, "_check_tunnel_closed", Mock())
    monkeypatch.setattr(
        environment, "stop_application", lambda app_id: {"app_id": app_id, "tasks": 0}
    )
    content = {}
    fs = Mock()

    def pipe(path, value, *, mode="overwrite"):
        if mode == "create" and path in content:
            from botocore.exceptions import ClientError
            from s3fs.errors import translate_boto_error

            source = ClientError(
                {
                    "Error": {"Code": "PreconditionFailed"},
                    "ResponseMetadata": {"HTTPStatusCode": 412},
                },
                "PutObject",
            )
            raise translate_boto_error(source)
        content[path] = value

    fs.pipe_file.side_effect = pipe
    fs.cat_file.side_effect = content.__getitem__
    storage = SimpleNamespace(filesystem=lambda: fs, delta_storage_options=dict)
    monkeypatch.setattr(environment, "StorageConfig", lambda **_kwargs: storage)
    monkeypatch.setattr(deltalake, "write_deltalake", Mock())
    table = Mock()
    table.to_pyarrow_table.return_value.to_pydict.return_value = {"value": [42]}
    monkeypatch.setattr(deltalake, "DeltaTable", Mock(return_value=table))
    report = {}
    error = ValueError if body_fails else RuntimeError
    match = "original body" if body_fails else "Store did not confirm"

    def execute():
        with environment.shared_store(report, Mock()):
            if body_fails:
                message = "original body"
                raise ValueError(message)

    with pytest.raises(error, match=match):
        execute()
    assert report["server_cleanup_validation_error"] == "RuntimeError"
    assert report["store_app_cleanup"]["tasks"] == 0
    assert report["tunnel_closed"] is True
    assert report["conditional_create_verified"] is True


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


def test_shared_store_uses_actual_sdk_us_east_placement(harness, monkeypatch) -> None:
    assert harness is not None
    environment = importlib.import_module("final_environment")
    app = environment.modal.App()
    original = app.function
    captured = []

    def decorate(**kwargs):
        def apply(function):
            selected = original(**kwargs)(function)
            captured.append(selected)
            return selected

        return apply

    @contextlib.contextmanager
    def stop_before_launch():
        message = "offline definition boundary"
        raise RuntimeError(message)
        yield

    monkeypatch.setattr(app, "function", decorate)
    monkeypatch.setattr(app, "run", stop_before_launch)
    monkeypatch.setattr(environment.modal, "App", lambda: app)
    monkeypatch.setattr(
        environment.modal.Queue,
        "ephemeral",
        lambda: contextlib.nullcontext(object()),
    )
    with (
        pytest.raises(RuntimeError, match="offline definition boundary"),
        environment.shared_store({}, Mock()),
    ):
        pytest.fail("No store should be entered")
    assert len(captured) == 1
    assert list(captured[0].spec.scheduler_placement.regions) == ["us-east"]
    assert captured[0].spec.cpu == 1
    assert captured[0].spec.memory == 1024
    assert app.app_id is None


@pytest.mark.parametrize("region", ["us-east", "eu-west", None])
def test_store_placement_is_recorded_before_storage_and_cleanup_survives_mismatch(
    harness, tmp_path, monkeypatch, region
) -> None:
    assert harness is not None
    environment = importlib.import_module("final_environment")
    progress_type = importlib.import_module("progress").Progress
    ready = {
        "url": "https://synthetic.invalid",
        "region": region,
        "cloud": "test-cloud",
    }
    control = SimpleNamespace(get=lambda **_kwargs: ready)
    function = SimpleNamespace(spawn=lambda: SimpleNamespace(object_id="fc-synthetic"))
    app = SimpleNamespace(
        app_id="ap-synthetic",
        run=lambda: contextlib.nullcontext(),
        function=lambda **_kwargs: lambda _fn: function,
    )
    image = SimpleNamespace(entrypoint=lambda _args: object())
    monkeypatch.setattr(environment.modal, "App", lambda: app)
    monkeypatch.setattr(
        environment.modal.Image, "from_registry", lambda *_a, **_k: image
    )
    monkeypatch.setattr(environment.modal.Secret, "from_dict", lambda _values: object())
    monkeypatch.setattr(
        environment.modal.Queue, "ephemeral", lambda: contextlib.nullcontext(control)
    )
    storage = Mock(side_effect=RuntimeError("storage initialization failed"))
    monkeypatch.setattr(environment, "StorageConfig", storage)

    def stop(_control, _call, row, _progress):
        row["server_cleanup"] = {"server_closed": True, "tunnel_context_closed": True}

    monkeypatch.setattr(environment, "_stop_store", stop)
    tunnel_closed = Mock()
    monkeypatch.setattr(environment, "_check_tunnel_closed", tunnel_closed)
    monkeypatch.setattr(
        environment,
        "stop_application",
        lambda app_id: {"app_id": app_id, "state": "stopped", "tasks": 0},
    )
    progress = progress_type(tmp_path / "placement.progress.json")
    row = {}
    try:
        error = RuntimeError if region == "us-east" else AssertionError
        with pytest.raises(error), environment.shared_store(row, progress):
            pytest.fail("No store should be entered")
    finally:
        progress.close()
    saved = json.loads(progress.path.read_bytes())
    assert saved["requested_region"] == "us-east"
    assert saved["store_placement"] == {"region": region, "cloud": "test-cloud"}
    assert saved["store_app_id"] == "ap-synthetic"
    assert "synthetic.invalid" not in progress.path.read_text()
    if region == "us-east":
        options = storage.call_args.kwargs["options"]
        assert options["client_kwargs"] == {
            "endpoint_url": ready["url"],
            "region_name": "us-east-1",
        }
        assert options["config_kwargs"] == {
            "s3": {"addressing_style": "path"},
            "retries": {"max_attempts": 2},
            "connect_timeout": 10,
            "read_timeout": 30,
        }
    else:
        storage.assert_not_called()
    tunnel_closed.assert_called_once_with(ready["url"])
    assert row["server_cleanup"] == {
        "server_closed": True,
        "tunnel_context_closed": True,
    }
    assert row["tunnel_closed"] is True
    assert row["store_app_cleanup"] == {
        "app_id": "ap-synthetic",
        "state": "stopped",
        "tasks": 0,
    }
