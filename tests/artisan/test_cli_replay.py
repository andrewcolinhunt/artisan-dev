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
    for flag in ("--debug-root", "--runtime", "--local-runner", "--allow-code-change"):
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
