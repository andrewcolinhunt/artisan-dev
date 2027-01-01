"""CLI replay argument and structured preflight errors."""

from __future__ import annotations

import json

import pytest

from artisan.cli import main


def test_replay_help_exposes_unit_and_diagnostic_options(capsys):
    with pytest.raises(SystemExit) as caught:
        main(["execution", "replay", "--help"])
    assert caught.value.code == 0
    output = capsys.readouterr().out
    for flag in (
        "--debug-root",
        "--runtime",
        "--local-runner",
        "--worker-manifest",
        "--worker-env",
        "--extra-package",
        "--allow-code-change",
    ):
        assert flag in output


def test_replay_rejects_remote_store_roots_with_config_envelope(tmp_path, capsys):
    code = main(
        [
            "execution",
            "replay",
            "id",
            "--operation",
            "artisan.operations.examples.data_generator:DataGenerator",
            "--delta-root",
            "s3://bucket/delta",
            "--debug-root",
            str(tmp_path),
            "--json",
        ]
    )
    assert code == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload["code"] == "incompatible_store"
    assert payload["error_type"] == "config"
    assert "Remote pipeline stores are currently unsupported" in payload["message"]


@pytest.mark.parametrize("supplied", ["=ENV", "TOKEN", "TOKEN="])
def test_replay_runtime_rejects_values_without_key_and_name(tmp_path, capsys, supplied):
    code = main(
        [
            "execution",
            "replay",
            "id",
            "--operation",
            "artisan.operations.examples.data_generator:DataGenerator",
            "--delta-root",
            str(tmp_path / "delta"),
            "--debug-root",
            str(tmp_path / "debug"),
            "--runtime",
            supplied,
            "--json",
        ]
    )
    assert code == 1
    assert json.loads(capsys.readouterr().out)["code"] == "replay_configuration_invalid"


def test_replay_rejected_application_prevents_store_reads(
    tmp_path, capsys, monkeypatch
):
    import importlib
    from unittest.mock import Mock

    replay = importlib.import_module("artisan.orchestration.replay")
    read = Mock(side_effect=AssertionError("read before bootstrap"))
    monkeypatch.setattr(replay, "open_configured_store", read)
    code = main(
        [
            "execution",
            "replay",
            "id",
            "--operation",
            "artisan.operations.examples.data_generator:DataGenerator",
            "--delta-root",
            str(tmp_path / "delta"),
            "--debug-root",
            str(tmp_path / "debug"),
            "--load-module",
            "missing_cli_replay_application",
            "--json",
        ]
    )
    assert code == 1
    assert (
        json.loads(capsys.readouterr().out)["code"] == "application_registration_failed"
    )
    read.assert_not_called()


def test_replay_resolves_explicit_definitions_and_replacement_values(
    tmp_path,
    monkeypatch,
    capsys,
):
    from unittest.mock import Mock

    from artisan import orchestration
    from artisan.operations.examples.data_generator import DataGenerator
    from artisan.orchestration.runners import LocalRunner
    from artisan.schemas.orchestration.replay_result import ReplayResult
    from artisan.schemas.orchestration.step_lifecycle import StepDisposition, StepStatus
    from artisan.schemas.orchestration.step_result import StepResult

    outcome = ReplayResult(
        source_execution_run_id="source",
        pipeline_run_id="diagnostic",
        step_run_id="new-step",
        execution_run_id="new-execution",
        step_result=StepResult(
            step_name="example",
            step_number=0,
            status=StepStatus.SUCCEEDED,
            disposition=StepDisposition.EXECUTED,
        ),
        diagnostic_roots={},
        diagnostic_status="complete",
        diagnostic_errors=[],
        reproducibility_notes=[],
    )
    run = Mock(return_value=outcome)
    monkeypatch.setattr(orchestration, "replay_execution", run)
    monkeypatch.setenv("TEST_RUNTIME_VALUE", '"keep-runtime-quotes"')
    code = main(
        [
            "execution",
            "replay",
            "source",
            "--operation",
            "artisan.operations.examples.data_generator:DataGenerator",
            "--delta-root",
            str(tmp_path / "delta"),
            "--files-root",
            str(tmp_path / "carriers"),
            "--debug-root",
            str(tmp_path / "debug"),
            "--local-runner",
            "--runtime",
            "TOKEN=TEST_RUNTIME_VALUE",
            "--json",
        ]
    )
    assert code == 0
    values = run.call_args.kwargs
    assert values["operation"] is DataGenerator
    assert isinstance(values["step_runner"], LocalRunner)
    assert values["runtime_replacements"] == {"TOKEN": '"keep-runtime-quotes"'}
    assert values["files_root"] == str(tmp_path / "carriers")
    assert "keep-runtime-quotes" not in capsys.readouterr().out


def test_replay_allows_omitting_operation_and_passes_none(
    tmp_path,
    monkeypatch,
    capsys,
):
    from unittest.mock import Mock

    from artisan import orchestration
    from artisan.schemas.orchestration.replay_result import ReplayResult
    from artisan.schemas.orchestration.step_lifecycle import StepDisposition, StepStatus
    from artisan.schemas.orchestration.step_result import StepResult

    outcome = ReplayResult(
        source_execution_run_id="source",
        pipeline_run_id="diagnostic",
        step_run_id="new-step",
        execution_run_id="new-execution",
        step_result=StepResult(
            step_name="example",
            step_number=0,
            status=StepStatus.SUCCEEDED,
            disposition=StepDisposition.EXECUTED,
        ),
        diagnostic_roots={},
        diagnostic_status="complete",
        diagnostic_errors=[],
        reproducibility_notes=[],
    )
    run = Mock(return_value=outcome)
    monkeypatch.setattr(orchestration, "replay_execution", run)

    code = main(
        [
            "execution",
            "replay",
            "source",
            "--delta-root",
            str(tmp_path / "delta"),
            "--debug-root",
            str(tmp_path / "debug"),
            "--json",
        ]
    )
    assert code == 0
    assert run.call_args.kwargs["operation"] is None
    assert json.loads(capsys.readouterr().out)["execution_run_id"] == "new-execution"


def test_replay_json_keeps_stdout_pure_json_and_suppresses_progress(
    tmp_path,
):
    import subprocess
    import sys

    from artisan.operations.examples.data_generator import DataGenerator
    from artisan.orchestration import PipelineManager
    from artisan.visualization.inspect import inspect_executions

    delta_root = tmp_path / "delta"
    staging_root = tmp_path / "staging"
    with PipelineManager.create(
        name="replay_json_source",
        delta_root=str(delta_root),
        staging_root=str(staging_root),
        display=False,
    ) as pipeline:
        pipeline.run(DataGenerator, params={"count": 1})

    executions = inspect_executions(str(delta_root))
    exec_id = str(executions["execution_run_id"][0])

    completed = subprocess.run(
        [
            sys.executable,
            "-m",
            "artisan.cli",
            "execution",
            "replay",
            exec_id,
            "--delta-root",
            str(delta_root),
            "--debug-root",
            str(tmp_path / "debug"),
            "--allow-code-change",
            "--json",
        ],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.count("\n") == 1
    payload = json.loads(completed.stdout)
    assert payload["source_execution_run_id"] == exec_id
    assert payload["execution_run_id"]
    assert "Pipeline " not in completed.stdout
    assert "Pipeline " not in completed.stderr


@pytest.mark.parametrize(
    "extra_args",
    [
        ["--worker-env", "gpu"],
        ["--extra-package", "/tmp"],
    ],
)
def test_replay_rejects_worker_env_or_extra_package_without_manifest(
    tmp_path, capsys, extra_args
):
    code = main(
        [
            "execution",
            "replay",
            "exec-1",
            "--delta-root",
            str(tmp_path / "delta"),
            "--debug-root",
            str(tmp_path / "debug"),
            *extra_args,
            "--json",
        ]
    )
    assert code == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload["code"] == "replay_configuration_invalid"
    assert payload["error_type"] == "config"


def test_replay_rejects_missing_worker_manifest_or_extra_package_as_config_error(
    tmp_path, capsys
):
    # Missing --worker-manifest must NOT be misclassified as store_not_found
    code = main(
        [
            "execution",
            "replay",
            "exec-1",
            "--delta-root",
            str(tmp_path / "delta"),
            "--debug-root",
            str(tmp_path / "debug"),
            "--worker-manifest",
            str(tmp_path / "no-such-pixi.toml"),
            "--json",
        ]
    )
    assert code == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload["code"] == "replay_configuration_invalid"
    assert payload["error_type"] == "config"

    manifest = tmp_path / "pixi.toml"
    manifest.write_text("[workspace]\nname = 'demo'\n")
    code = main(
        [
            "execution",
            "replay",
            "exec-1",
            "--delta-root",
            str(tmp_path / "delta"),
            "--debug-root",
            str(tmp_path / "debug"),
            "--worker-manifest",
            str(manifest),
            "--extra-package",
            str(tmp_path / "missing-pkg"),
            "--json",
        ]
    )
    assert code == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload["code"] == "replay_configuration_invalid"
    assert payload["error_type"] == "config"


def test_replay_early_spec_import_error_emits_actionable_hint_without_store_io(
    tmp_path, capsys, monkeypatch
):
    import importlib
    from unittest.mock import Mock

    replay = importlib.import_module("artisan.orchestration.replay")
    open_store = Mock(side_effect=AssertionError("must not open store"))
    monkeypatch.setattr(replay, "open_configured_store", open_store)
    code = main(
        [
            "execution",
            "replay",
            "exec-1",
            "--operation",
            "nonexistent_pkg_xyz.ops:MissingOp",
            "--delta-root",
            str(tmp_path / "delta"),
            "--debug-root",
            str(tmp_path / "debug"),
            "--json",
        ]
    )
    assert code == 1
    payload = json.loads(capsys.readouterr().out)
    assert payload["code"] == "replay_dependency_unavailable"
    assert "nonexistent_pkg_xyz.ops:MissingOp" in payload["hint"]
    assert "nonexistent_pkg_xyz" in payload["hint"]
    open_store.assert_not_called()


def test_replay_worker_manifest_prepares_runner_with_cpu_resources_and_app_modules(
    tmp_path, monkeypatch, capsys
):
    from unittest.mock import Mock

    from artisan import orchestration
    from artisan.operations.examples.data_generator import DataGenerator
    from artisan.orchestration import PipelineManager
    from artisan.orchestration.runners import LocalRunner
    from artisan.schemas.operation_config.runner_resources import RunnerResources
    from artisan.schemas.orchestration.replay_result import ReplayResult
    from artisan.schemas.orchestration.step_lifecycle import StepDisposition, StepStatus
    from artisan.schemas.orchestration.step_result import StepResult
    from artisan.visualization.inspect import inspect_executions

    delta_root = tmp_path / "delta"
    staging_root = tmp_path / "staging"
    with PipelineManager.create(
        name="worker_manifest_src",
        delta_root=str(delta_root),
        staging_root=str(staging_root),
        display=False,
    ) as pipeline:
        pipeline.run(DataGenerator, params={"count": 1})
    exec_id = str(inspect_executions(str(delta_root))["execution_run_id"][0])

    manifest = tmp_path / "pixi.toml"
    manifest.write_text("[workspace]\nname = 'demo'\n")
    pkg_a = tmp_path / "pkg_a"
    pkg_b = tmp_path / "pkg_b"
    pkg_a.mkdir()
    pkg_b.mkdir()

    prepare_calls: list[dict[str, object]] = []

    def fake_prepare(self, definition, **kwargs):
        prepare_calls.append(
            {
                "runner": self,
                "definition": definition,
                **kwargs,
            }
        )

    monkeypatch.setattr(LocalRunner, "prepare", fake_prepare)
    outcome = ReplayResult(
        source_execution_run_id=exec_id,
        pipeline_run_id="diagnostic",
        step_run_id="new-step",
        execution_run_id="new-execution",
        step_result=StepResult(
            step_name="example",
            step_number=0,
            status=StepStatus.SUCCEEDED,
            disposition=StepDisposition.EXECUTED,
        ),
        diagnostic_roots={},
        diagnostic_status="complete",
        diagnostic_errors=[],
        reproducibility_notes=[],
    )
    run_mock = Mock(return_value=outcome)
    monkeypatch.setattr(orchestration, "replay_execution", run_mock)

    code = main(
        [
            "execution",
            "replay",
            exec_id,
            "--delta-root",
            str(delta_root),
            "--debug-root",
            str(tmp_path / "debug"),
            "--local-runner",
            "--worker-manifest",
            str(manifest),
            "--worker-env",
            "worker",
            "--extra-package",
            str(pkg_a),
            "--extra-package",
            str(pkg_b),
            "--load-module",
            "artisan.operations.examples",
            "--json",
        ]
    )
    assert code == 0, capsys.readouterr().out
    capsys.readouterr()
    assert len(prepare_calls) == 1
    call = prepare_calls[0]
    runner = call["runner"]
    assert isinstance(runner, LocalRunner)
    assert runner.environment is not None
    assert runner.environment.manifest == manifest.resolve()
    assert runner.environment.name == "worker"
    assert set(runner.environment.extra_packages) == {pkg_a.resolve(), pkg_b.resolve()}
    assert call["definition"] is DataGenerator
    assert call["runner_resources"] == RunnerResources(gpus=0)
    assert call["application_modules"] == ("artisan.operations.examples",)
    assert run_mock.call_args.kwargs["step_runner"] is runner

    # Unknown execution_run_id with --worker-manifest yields replay_execution_not_found
    code_missing = main(
        [
            "execution",
            "replay",
            "0" * 32,
            "--delta-root",
            str(delta_root),
            "--debug-root",
            str(tmp_path / "debug"),
            "--worker-manifest",
            str(manifest),
            "--json",
        ]
    )
    assert code_missing == 1
    assert json.loads(capsys.readouterr().out)["code"] == "replay_execution_not_found"

    # FileNotFoundError during runner.prepare wraps into replay_configuration_invalid
    def fail_prepare(self, definition, **kwargs):
        msg = "pixi binary missing"
        raise FileNotFoundError(msg)

    monkeypatch.setattr(LocalRunner, "prepare", fail_prepare)
    code_prep_err = main(
        [
            "execution",
            "replay",
            exec_id,
            "--delta-root",
            str(delta_root),
            "--debug-root",
            str(tmp_path / "debug"),
            "--worker-manifest",
            str(manifest),
            "--json",
        ]
    )
    assert code_prep_err == 1
    prep_payload = json.loads(capsys.readouterr().out)
    assert prep_payload["code"] == "replay_configuration_invalid"
    assert prep_payload["error_type"] == "config"
    assert "pixi binary missing" in prep_payload["message"]
