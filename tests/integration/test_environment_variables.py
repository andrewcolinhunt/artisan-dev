"""Ordinary variables leave runs alone, while real credentials stay protected."""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path
from textwrap import dedent

import pytest
from fixtures.variable_application import SECRET

from artisan.operations.curator import Filter
from artisan.operations.examples import (
    DataGenerator,
    DataTransformer,
    MetricCalculator,
)
from artisan.orchestration import PipelineManager
from artisan.orchestration.runners import LocalRunner
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.visualization import inspect_failures

from .conftest import get_execution_outputs

pytestmark = pytest.mark.integration

_FLAGS = {
    "TOKENIZERS_PARALLELISM": "false",
    "CLAUDE_CODE_SDK_HAS_HOST_AUTH_REFRESH": "1",
    "SMTP_AUTH": "required",
    "MAX_TOKENS": "8",
}


def _pipeline(root: Path) -> PipelineManager:
    return PipelineManager.create(
        name="environment_variables",
        delta_root=str(root / "delta"),
        staging_root=str(root / "staging"),
        working_root=str(root / "working"),
        default_step_runner=LocalRunner(),
    )


def _first_pipeline(root: Path) -> list[list[str]]:
    """Run the pipeline that the README starts with and return its artifact IDs."""
    with _pipeline(root) as pipeline:
        generated = pipeline.run(DataGenerator, params={"count": 5, "seed": 42})
        assert generated.status is StepStatus.SUCCEEDED, generated.error
        transformed = pipeline.run(
            DataTransformer,
            inputs={"dataset": generated.output("datasets")},
            params={"scale_factor": 2.0, "noise_amplitude": 0.0},
        )
        assert transformed.status is StepStatus.SUCCEEDED, transformed.error
        scored = pipeline.run(
            MetricCalculator, inputs={"dataset": transformed.output("dataset")}
        )
        assert scored.status is StepStatus.SUCCEEDED, scored.error
        filtered = pipeline.run(
            Filter,
            inputs={"passthrough": transformed.output("dataset")},
            params={
                "criteria": [
                    {
                        "metric": "distribution.median",
                        "operator": "gt",
                        "value": 1.0,
                        "step_number": scored.step_number,
                    }
                ]
            },
        )
        assert filtered.status is StepStatus.SUCCEEDED, filtered.error
    return [
        sorted(get_execution_outputs(str(root / "delta"), step, role))
        for step, role in enumerate(("datasets", "dataset", "metrics", "passthrough"))
    ]


@pytest.fixture(scope="module")
def _expected_outputs(tmp_path_factory: pytest.TempPathFactory) -> list[list[str]]:
    with pytest.MonkeyPatch.context() as patch:
        for name in _FLAGS:
            patch.delenv(name, raising=False)
        return _first_pipeline(tmp_path_factory.mktemp("expected"))


@pytest.mark.parametrize(("name", "value"), _FLAGS.items())
def test_first_pipeline_ignores_ordinary_variables(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    _expected_outputs: list[list[str]],
    name: str,
    value: str,
) -> None:
    monkeypatch.setenv(name, value)
    assert _first_pipeline(tmp_path) == _expected_outputs


@pytest.fixture(scope="module")
def _run_application(
    tmp_path_factory: pytest.TempPathFactory,
) -> Callable[..., str]:
    """Run programs in an environment that has the test operations installed."""
    environment = tmp_path_factory.mktemp("application") / "environment"
    venv = [sys.executable, "-m", "venv", "--without-pip", "--system-site-packages"]
    subprocess.run([*venv, str(environment)], check=True)
    (site,) = (environment / "lib").glob("python*/site-packages")
    module = Path(__file__).parents[1] / "fixtures/variable_application.py"
    shutil.copy(module, site)
    metadata = site / "variable_application-1.0.dist-info"
    metadata.mkdir()
    (metadata / "METADATA").write_text("Name: variable_application\nVersion: 1.0\n")
    (metadata / "RECORD").write_text("variable_application.py,,\n")

    def run(program: str, root: Path, **variables: str) -> str:
        completed = subprocess.run(
            [str(environment / "bin/python"), "-c", dedent(program), str(root)],
            check=False,
            env={**os.environ, **variables},
            capture_output=True,
            text=True,
            timeout=120,
        )
        assert completed.returncode == 0, completed.stderr
        return completed.stdout

    return run


_CREATE_PIPELINE = """
import sys
from dataclasses import replace
from pathlib import Path
from artisan.execution import CalledOperation
from artisan.operations.examples import ConfiguredGenerator
from artisan.orchestration import PipelineManager
from artisan.orchestration.runners import LocalRunner
from variable_application import *

root = Path(sys.argv[1])

def create(runner):
    return PipelineManager.create(
        "variables",
        str(root / "delta"),
        str(root / "staging"),
        working_root=str(root / "working"),
        default_step_runner=runner,
    )
"""
_TEXT = "parallel=false part 1 of 10 in /root/run1/part-01.csv: <redacted>"


def test_operation_reads_a_credential_that_records_never_show(
    tmp_path: Path, _run_application: Callable[..., str]
) -> None:
    """A plain LocalRunner passes the variable on; only its value is redacted."""
    program = """
with create(LocalRunner()) as pipeline:
    pipeline.run(RaisesInCreator)
"""
    _run_application(
        _CREATE_PIPELINE + program, tmp_path, **_FLAGS, EXAMPLE_API_TOKEN=SECRET
    )
    (failure,) = inspect_failures(str(tmp_path / "delta")).to_dicts()
    log = (tmp_path / "logs" / "failures" / failure["log"]).read_text()
    for text in (failure["error"], log):
        assert _TEXT in text
        assert SECRET not in text


@pytest.mark.parametrize(
    ("call", "variables"),
    [
        ("CalledOperation(SecretInSchema)", {"EXAMPLE_API_TOKEN": SECRET}),
        ("CalledOperation(SecretParameters, {'key': SECRET})", {}),
        ("CalledOperation(SecretParameters, {'api_token': SECRET})", {}),
    ],
)
def test_secret_in_a_configured_call_never_reaches_a_file(
    tmp_path: Path,
    _run_application: Callable[..., str],
    call: str,
    variables: dict[str, str],
) -> None:
    program = f"""
with create(LocalRunner()) as pipeline:
    called = {{"generator": {call}}}
    print(pipeline.run(ConfiguredGenerator, called_operations=called).error)
"""
    error = _run_application(_CREATE_PIPELINE + program, tmp_path, **variables)
    files = [path for path in tmp_path.rglob("*") if path.is_file()]
    assert files
    assert not [path for path in files if SECRET.encode() in path.read_bytes()]
    assert "of configured call `generator`" in error
    assert SECRET not in error


def test_scheduler_variables_leave_worker_errors_readable(
    tmp_path: Path, _run_application: Callable[..., str]
) -> None:
    program = """
with create(SchedulerRunner()) as pipeline:
    print(pipeline.run(RaisesInCreator).error)
    print(pipeline.run(ExitsInCurator).error)
"""
    errors = _run_application(_CREATE_PIPELINE + program, tmp_path)
    assert f"RuntimeError: {_TEXT}\n" in errors
    assert f"Prepared local worker failed (1): {_TEXT}\n" in errors


def test_scheduler_variables_leave_isolated_callback_errors_readable(
    tmp_path: Path, _run_application: Callable[..., str]
) -> None:
    program = """
from artisan.composites.base.compiler import compile_definition
from artisan.execution.callback_client import CallbackExecutionError
from artisan.execution.callback_router import (
    CallbackRouter,
    IsolatedLocalCallbackDispatcher,
)
from artisan.execution.environments.called_operations import seal_callee_payload
from artisan.execution.environments.observed_worker import observe_current_worker
from artisan.execution.local_assignment import PreparedLocalBindings
from artisan.schemas.execution.called_operations import IsolatedLocalCalledOperation
from artisan.schemas.execution.worker_transport import TRANSPORT_PACKAGES
from artisan.utils.command_supervisor import managed_invocation

worker = observe_current_worker(TRANSPORT_PACKAGES)
(captured,) = compile_definition(
    ConfiguredGenerator,
    called_operations={"generator": CalledOperation(RaisesInCallback)},
).called_operations
bindings = PreparedLocalBindings(
    worker=worker,
    tools=(),
    pixi=Path("/bin/true"),
    system_env=Path("/usr/bin/env"),
    launcher=None,
    cache_root=root / "cache",
)
callee = IsolatedLocalCalledOperation(
    contract=captured.contract,
    callee_software_digest=bindings.software_digest,
    callee_payload=seal_callee_payload(
        captured, bindings, compatibility=worker.compatibility
    ),
)
router = CallbackRouter(
    prepared={"generator": callee},
    in_process_targets={},
    worker_target=worker,
    pixi=bindings.pixi,
    system_env=bindings.system_env,
    runtime_env=SCHEDULER_ENV,
    public_runtime_env=PUBLIC_ENV,
    working_root=root / "work",
    isolated_dispatcher=IsolatedLocalCallbackDispatcher(
        callees={"generator": callee},
        worker_profile=bindings.worker_profile,
        runtime_env=SCHEDULER_ENV,
    ),
)
with managed_invocation():
    try:
        router.invoke_live("generator")
    except CallbackExecutionError as error:
        print(error.message)
"""
    error = _run_application(_CREATE_PIPELINE + program, tmp_path)
    assert f"{_TEXT} ('SLURM_PROCID', 'SLURM_NTASKS')\n" in error
