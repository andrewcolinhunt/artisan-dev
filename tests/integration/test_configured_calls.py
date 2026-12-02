"""Public submissions capture selected calls and retain one parent boundary."""

from __future__ import annotations

import platform
import subprocess
import sys
from pathlib import Path
from threading import Event

import pytest
from fixtures.configured_operations import Scale
from fixtures.pipeline_store import pipeline_store

from artisan.execution import CalledOperation, run_operation
from artisan.execution.exceptions import AssignmentExecutionError
from artisan.operations.examples.configured_generator import ConfiguredGenerator
from artisan.operations.examples.data_generator import DataGenerator
from artisan.orchestration import PipelineManager, StepDisposition
from artisan.orchestration.engine.current_outputs import read_current_step_outputs
from artisan.orchestration.runners import LocalRunner
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.schemas.specs.input_models import ExecuteInput
from artisan.storage.core.artifact_query import query_artifacts
from artisan.utils import command_supervisor

from .conftest import create_native_pipeline

pytestmark = pytest.mark.integration


def test_configured_calls_publish_only_parent_step(
    pipeline_env: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    selections = {"generator": CalledOperation(DataGenerator, {"count": 1})}
    runner = LocalRunner()
    runner.prepare(ConfiguredGenerator, called_operations=selections)
    monkeypatch.setattr(
        "artisan.orchestration.runners.local.prepare_native_environment",
        lambda *args, **kwargs: pytest.fail("Submission provisioned software"),
    )
    with PipelineManager.create(
        "configured-calls", default_step_runner=runner, **pipeline_env
    ) as pipeline:
        first = pipeline.run(ConfiguredGenerator, called_operations=selections)
        assert first.status == StepStatus.SUCCEEDED, first.error
        selections = {"generator": CalledOperation(DataGenerator, {"count": 2})}
        second = pipeline.run(ConfiguredGenerator, called_operations=selections)
        assert second.status == StepStatus.SUCCEEDED, second.error
        assert second.disposition == StepDisposition.EXECUTED
        repeated = pipeline.run(ConfiguredGenerator, called_operations=selections)
        assert repeated.status == StepStatus.SUCCEEDED, repeated.error
        assert repeated.disposition == StepDisposition.EXECUTED
        assert len(pipeline) == 3
        for result, count in ((first, 2), (second, 4)):
            outputs = read_current_step_outputs(
                pipeline_store(pipeline), result.step_run_id
            )
            assert len(outputs) == 1
            assert len(outputs[0].occurrences) == count

        references = query_artifacts(
            pipeline_env["delta_root"], pipeline_run_id=pipeline.config.pipeline_run_id
        )
        origins: dict[str, int] = {}
        for reference in references:
            assert reference.current_step_number is not None
            origin = origins.setdefault(
                reference.artifact_id, reference.current_step_number
            )
            assert reference.origin_step_number == origin
        assert sum(origin == 0 for origin in origins.values()) == 2
        assert sum(origin == 1 for origin in origins.values()) == 2


def test_nested_native_calls_publish_only_parent_step(tmp_path: Path) -> None:
    class Child(Scale):
        name = "nested_pipeline_child"

        def execute_function(self, inputs: ExecuteInput) -> dict[str, list[int]]:
            assert inputs.execute_dir is None
            result = run_operation(
                Scale, params={"value": self.params.value, "factor": 3}
            )
            return {"values": [result.artifacts["metrics"][0].values["value"]]}

    class Parent(Scale):
        name = "nested_pipeline_parent"

        def execute_function(self, inputs: ExecuteInput) -> dict[str, list[int]]:
            result = run_operation(Child, params={"value": self.params.value})
            return {"values": [result.artifacts["metrics"][0].values["value"] + 1]}

    with create_native_pipeline(
        name="nested-calls",
        delta_root=tmp_path / "delta",
        staging_root=tmp_path / "staging",
        working_root=tmp_path / "work",
    ) as pipeline:
        result = pipeline.run(Parent, params={"value": 2})
        assert result.status is StepStatus.SUCCEEDED, result.error
        assert len(pipeline) == 1
        outputs = read_current_step_outputs(
            pipeline_store(pipeline), result.step_run_id
        )
        assert len(outputs) == 1
        assert len(outputs[0].occurrences) == 1


def test_caught_nested_cleanup_failure_cannot_publish(tmp_path: Path) -> None:
    caught = Event()
    ownership_error = command_supervisor.CommandOwnershipError

    class Child(Scale):
        name = "nested_uncertain_child"

        def execute_function(self, inputs: ExecuteInput) -> dict[str, list[int]]:
            scope = command_supervisor._current
            assert scope is not None
            command_supervisor._record_uncertainty(scope.attachment, ownership_error())
            msg = "Child failed after reporting uncertain cleanup"
            raise ValueError(msg)

    class Parent(Scale):
        name = "nested_uncertain_parent"

        def execute_function(self, inputs: ExecuteInput) -> dict[str, list[int]]:
            try:
                run_operation(Child, params={"value": self.params.value})
            except AssignmentExecutionError:
                caught.set()
            return super().execute_function(inputs)

    pipeline = create_native_pipeline(
        name="nested-uncertain",
        delta_root=tmp_path / "delta",
        staging_root=tmp_path / "staging",
        working_root=tmp_path / "work",
    )
    try:
        result = pipeline.run(Parent, params={"value": 2})
        assert result.status is StepStatus.FAILED, result.error
        assert caught.is_set()
        assert not query_artifacts(
            pipeline.config.delta_root, pipeline_run_id=pipeline.config.pipeline_run_id
        )
    finally:
        with pytest.raises(ownership_error):
            pipeline.finalize()


@pytest.mark.skipif(
    sys.platform != "linux" or platform.machine() != "x86_64",
    reason="The prepared local fixture uses a Linux x86-64 Pixi profile",
)
def test_prepared_command_handoff_closes_worker(tmp_path: Path) -> None:
    fixture = (
        Path(__file__).resolve().parents[1] / "fixtures/prepared_local_application"
    )
    profile = tmp_path / "profile"
    manifest = profile / "source/pixi.toml"
    runner = LocalRunner()
    _run_profile_command(
        sys.executable,
        str(fixture / "create_profile.py"),
        "--destination",
        str(profile),
    )
    _run_profile_command(str(runner.pixi), "lock", "--manifest-path", str(manifest))
    _run_profile_command(
        str(runner.pixi),
        "install",
        "--locked",
        "--manifest-path",
        str(manifest),
        "-e",
        "worker",
    )
    _run_profile_command(
        str(profile / "source/.pixi/envs/worker/bin/python"),
        "-I",
        str(fixture / "run_configured_calls.py"),
        "--profile",
        str(profile),
        "--cache",
        str(runner.cache_root),
        "--output",
        str(tmp_path / "proof"),
    )


def _run_profile_command(*argv: str) -> None:
    result = subprocess.run(argv, check=False, capture_output=True, text=True)
    assert result.returncode == 0, f"{argv!r}\n{result.stdout}\n{result.stderr}"
