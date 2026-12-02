"""Configured calls execute real phases without provisioning or publication."""

from __future__ import annotations

import os
import sys
from concurrent.futures import ThreadPoolExecutor
from contextvars import copy_context
from enum import StrEnum
from pathlib import Path
from typing import Any, ClassVar, cast

import pytest
from fixtures.configured_operations import CommandScale, ControllerScale, Scale

from artisan.composites.base.called_operations import capture_called_operations
from artisan.execution import CalledOperation, local_execution, run_operation
from artisan.execution.configured_calls import configured_calls, current_call_scope
from artisan.execution.invocation import ExecuteFailure
from artisan.execution.runtime_compatibility import capture_runtime_compatibility
from artisan.operations.base import OperationDefinition
from artisan.operations.examples import CsvHead
from artisan.schemas import InputSpec, MetricArtifact
from artisan.schemas.execution.called_operations import (
    ConfiguredCallScope,
    PreparedCalledOperation,
)
from artisan.schemas.execution.worker_transport import TRANSPORT_PACKAGES
from artisan.schemas.specs.input_models import ExecuteInput, PreprocessInput


def test_configured_python_command_captures_adapter_mode() -> None:
    (captured,) = capture_called_operations({"head": CalledOperation(CsvHead)})
    assert captured.contract.execution.mode == "python_adapter"


def scope_for(
    selections: dict[str, CalledOperation], *, step_number: int | None = None
) -> ConfiguredCallScope:
    return ConfiguredCallScope(
        operations=tuple(
            PreparedCalledOperation(contract=item.contract, environment_key=None)
            for item in capture_called_operations(selections)
        ),
        caller_prefix=Path(sys.prefix),
        caller_compatibility=capture_runtime_compatibility(TRANSPORT_PACKAGES),
        pixi=Path.home() / ".pixi/bin/pixi",
        system_env=Path("/usr/bin/env"),
        runtime_env={},
        step_number=step_number,
    )


def test_fileless_calls_use_fixed_settings_and_current_process(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scope = scope_for(
        {
            "small": CalledOperation(Scale, {"factor": 2}),
            "large": CalledOperation(Scale, {"factor": 4}),
        }
    )
    monkeypatch.setattr(
        local_execution,
        "select_local_software",
        lambda *args, **kwargs: pytest.fail("software lookup"),
    )
    with configured_calls(scope):
        for key, expected in [("small", 6), ("large", 12), ("small", 6)]:
            result = run_operation(Scale, selection_key=key, params={"value": 3})
            metric = result.artifacts["metrics"][0]
            assert metric.values["value"] == expected
            assert metric.values["pid"] == os.getpid()
            assert metric.is_finalized


def test_first_joined_thread_call_retains_configured_selection() -> None:
    with (
        configured_calls(scope_for({"score": CalledOperation(Scale, {"factor": 2})})),
        ThreadPoolExecutor(max_workers=1) as pool,
    ):
        copied = copy_context()
        result = pool.submit(
            copied.run, run_operation, Scale, selection_key="score", params={"value": 3}
        ).result()
        assert result.artifacts["metrics"][0].values["value"] == 6
        with pytest.raises(ValueError, match="requires its selection_key"):
            pool.submit(
                copied.run, run_operation, Scale, params={"value": 3, "factor": 9}
            ).result()
    assert copied.run(current_call_scope) is None


@pytest.mark.parametrize(
    ("key", "definition", "params", "message"),
    [
        ("missing", Scale, {"value": 1}, "Unknown configured"),
        ("score", CommandScale, {"value": 1}, "definition or software"),
        ("score", Scale, {"factor": 5, "value": 1}, "override"),
    ],
)
def test_invalid_selection_fails_before_execution(
    key: str,
    definition: type[OperationDefinition],
    params: dict[str, int],
    message: str,
) -> None:
    with (
        configured_calls(scope_for({"score": CalledOperation(Scale, {"factor": 2})})),
        pytest.raises(ValueError, match=message),
    ):
        run_operation(definition, selection_key=key, params=params)


def test_command_call_runs_subprocess_and_leaves_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(
        local_execution,
        "select_local_software",
        lambda *args, **kwargs: pytest.fail("software lookup"),
    )
    with configured_calls(
        scope_for({"score": CalledOperation(CommandScale, {"factor": 3})})
    ):
        result = run_operation(
            CommandScale, selection_key="score", params={"value": 4}, work_dir=tmp_path
        )
    assert result.artifacts["metrics"][0].values["value"] == 12
    assert result.artifacts["metrics"][0].values["pid"] != os.getpid()
    assert list(tmp_path.rglob("metric.json"))


def test_native_call_inherits_configured_command_selection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    unbound = copy_context()

    class Parent(Scale):
        name = "configured_native_parent"

        def execute_function(self, inputs: ExecuteInput) -> dict[str, list[int]]:
            assert current_call_scope() is scope
            for replacement in (
                scope.model_copy(update={"operations": ()}),
                cast(ConfiguredCallScope, None),
            ):
                with (
                    pytest.raises(ValueError, match="Cannot change the active"),
                    configured_calls(replacement),
                ):
                    pytest.fail("Active selection was changed")
            with pytest.raises(ValueError, match="requires its selection_key"):
                unbound.run(
                    run_operation, CommandScale, params={"value": 4}, work_dir=tmp_path
                )
            with pytest.raises(ValueError, match="override"):
                run_operation(
                    CommandScale,
                    selection_key="score",
                    params={"value": 4, "factor": 8},
                    work_dir=tmp_path,
                )
            result = run_operation(
                CommandScale,
                selection_key="score",
                params={"value": self.params.value},
                work_dir=tmp_path,
            )
            metric = result.artifacts["metrics"][0]
            assert metric.values["pid"] != os.getpid()
            assert metric.values["prefix"] == sys.prefix
            assert current_call_scope() is scope
            return {"values": [metric.values["value"]]}

    scope = scope_for(
        {
            "parent": CalledOperation(Parent),
            "score": CalledOperation(CommandScale, {"factor": 3}),
        }
    )
    monkeypatch.setattr(
        local_execution,
        "select_local_software",
        lambda *args, **kwargs: pytest.fail("software lookup"),
    )
    with configured_calls(scope):
        result = run_operation(Parent, selection_key="parent", params={"value": 4})
    assert result.artifacts["metrics"][0].values["value"] == 12
    assert list(tmp_path.rglob("metric.json"))


def test_running_command_reuses_selection_for_native_and_command_calls(
    tmp_path: Path,
) -> None:
    import json

    from artisan.execution.configured_calls import ConfiguredCommandEnvironment
    from artisan.execution.environments.observed_worker import (
        ObservedCommandEnvironment,
        observe_current_worker,
    )
    from artisan.utils.external_tools import run_command

    scope = scope_for(
        {
            "native": CalledOperation(Scale, {"factor": 2}),
            "command": CalledOperation(CommandScale, {"factor": 3}),
            "controller": CalledOperation(ControllerScale),
            **{
                f"candidate_{index}": CalledOperation(Scale, {"factor": index})
                for index in range(100)
            },
        },
        step_number=7,
    )
    assert len(scope.model_dump_json()) > 65_536
    worker = observe_current_worker(TRANSPORT_PACKAGES)
    environment = ConfiguredCommandEnvironment(
        ObservedCommandEnvironment(worker, tmp_path / "parent", {}),
        scope,
        tmp_path / "parent",
    )
    fixture_root = Path(__file__).resolve().parents[2]
    program = """
import json, os, sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from fixtures.configured_operations import Scale, CommandScale, ControllerScale
from artisan.execution import run_operation
from artisan.execution import local_execution

def reject_lookup(*args: object, **kwargs: object) -> None:
    raise AssertionError("Configured call performed software lookup")
local_execution.select_local_software = reject_lookup
values = []
origins = []
for value in (2, 4):
    native = run_operation(Scale, selection_key="native", params={"value": value})
    command = run_operation(CommandScale, selection_key="command", params={"value": value}, work_dir=Path.cwd())
    artifacts = [native.artifacts["metrics"][0], command.artifacts["metrics"][0]]
    values.append([artifact.values for artifact in artifacts])
    origins.append([artifact.origin_step_number for artifact in artifacts])
controller = run_operation(ControllerScale, selection_key="controller", params={"value": 7}, work_dir=Path.cwd())
Path("report.json").write_text(json.dumps({"pid": os.getpid(), "values": values, "origins": origins, "controller": controller.artifacts["metrics"][0].values}))
"""
    run_command(
        environment,
        ["python", "-I", "-c", program, str(fixture_root)],
        cwd=str(tmp_path),
    )
    report = json.loads((tmp_path / "report.json").read_text())
    assert report["origins"] == [[7, 7], [7, 7]]
    assert report["controller"]["value"] == 14
    assert report["controller"]["pid"] != report["pid"]
    assert [pair[0]["value"] for pair in report["values"]] == [4, 8]
    assert [pair[1]["value"] for pair in report["values"]] == [6, 12]
    assert all(pair[0]["pid"] == report["pid"] for pair in report["values"])
    assert all(pair[1]["pid"] != report["pid"] for pair in report["values"])


def test_reused_command_environment_gives_each_launch_its_own_handoff(
    tmp_path: Path,
) -> None:
    import hashlib
    import json
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    from fixtures.commands import IdentityCommandEnvironment

    from artisan.execution.configured_calls import ConfiguredCommandEnvironment
    from artisan.utils.external_tools import run_command

    both_wrapped = Barrier(2)

    class ConcurrentCommands(IdentityCommandEnvironment):
        def wrap_command(self, command: list[str], cwd: str | None = None) -> list[str]:
            both_wrapped.wait(timeout=30)
            return super().wrap_command(command, cwd)

    scope = scope_for({"scale": CalledOperation(Scale)})
    environment = ConfiguredCommandEnvironment(ConcurrentCommands(), scope, tmp_path)
    program = (
        "import json; from artisan.utils.command_supervisor import configured_call_context; "
        "print(json.dumps(configured_call_context()))"
    )
    with ThreadPoolExecutor(max_workers=2) as pool:
        runs = [
            pool.submit(run_command, environment, [sys.executable, "-I", "-c", program])
            for _ in range(2)
        ]
        references = [json.loads(run.result().stdout) for run in runs]
    assert references[0]["path"] != references[1]["path"]
    for reference in references:
        path = Path(reference["path"])
        data = path.read_bytes()
        assert path.stat().st_mode & 0o777 == 0o600
        assert reference == {
            "path": str(path),
            "size": len(data),
            "sha256": hashlib.sha256(data).hexdigest(),
        }
        assert ConfiguredCallScope.model_validate_json(data) == scope


def test_invalid_attachment_creates_no_configured_handoff(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from fixtures.commands import IdentityCommandEnvironment

    from artisan.execution.configured_calls import ConfiguredCommandEnvironment
    from artisan.utils.command_supervisor import CommandOwnershipError
    from artisan.utils.configuration_secrets import COMMAND_ATTACHMENT_ENV
    from artisan.utils.external_tools import run_command

    monkeypatch.setenv(COMMAND_ATTACHMENT_ENV[0], str(tmp_path / "missing.sock"))
    environment = ConfiguredCommandEnvironment(
        IdentityCommandEnvironment(), scope_for({}), tmp_path
    )
    with pytest.raises(CommandOwnershipError):
        run_command(environment, [sys.executable, "-V"])
    assert not list(tmp_path.glob("configured-calls-*.json"))


def test_configured_command_failure_retains_runtime_and_record(tmp_path: Path) -> None:
    from fixtures.commands import IdentityCommandEnvironment

    from artisan.execution.configured_calls import ConfiguredCommandEnvironment
    from artisan.execution.recording.commands import capture_commands
    from artisan.utils.external_tools import ExternalToolError, run_command

    environment = ConfiguredCommandEnvironment(
        IdentityCommandEnvironment(), scope_for({}), tmp_path
    )
    argv = [sys.executable, "-I", "-c", "raise SystemExit(17)"]
    with capture_commands() as recorder, pytest.raises(ExternalToolError) as caught:
        run_command(environment, argv)
    assert caught.value.runtime is environment
    (record,) = recorder.snapshot().commands
    assert record.environment.type == "ConfiguredCommandEnvironment"
    assert (record.outcome, record.returncode) == ("failed", 17)


def test_configured_command_uses_separate_prepared_software(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from fixtures.lightweight_commands import PreparedCommandProbe

    from artisan.composites.base.called_operations import environment_key
    from artisan.composites.base.compiler import compile_definition
    from artisan.execution.environments.command_witness import lookup_command_witness
    from artisan.execution.environments.observed_worker import observe_current_worker
    from artisan.execution.local_assignment import bind_local_software
    from artisan.execution.local_software import LocalSoftware, local_software_scope
    from artisan.operations.examples import DataGenerator

    cache = os.environ.get("ARTISAN_TEST_PREPARED_CACHE")
    if cache is None:
        pytest.skip("Explicit existing command-witness qualification cache required")
    captured = capture_called_operations(
        {"compiler": CalledOperation(PreparedCommandProbe)}
    )[0]
    assert captured.environment is not None
    plan = compile_definition(
        DataGenerator,
        called_operations={"compiler": CalledOperation(PreparedCommandProbe)},
    )
    bound = bind_local_software(
        plan,
        observe_current_worker(TRANSPORT_PACKAGES),
        cache_root=Path(cache),
        pixi=Path.home() / ".pixi/bin/pixi",
        system_env=Path("/usr/bin/env"),
    )
    target = bound.called_operations[0].target
    assert target is not None

    class Parent(Scale):
        name = "configured_parent_of_prepared_command"

        def execute_function(self, inputs: ExecuteInput) -> dict[str, list[int]]:
            scope = current_call_scope()
            result = run_operation(
                PreparedCommandProbe,
                selection_key="compiler" if scope is not None else None,
                work_dir=tmp_path,
            )
            assert current_call_scope() is scope
            assert result.artifacts["metrics"][0].values == {"compiler_ran": True}
            return super().execute_function(inputs)

    parent_scope = scope_for({"parent": CalledOperation(Parent)})
    scope = parent_scope.model_copy(
        update={
            "operations": (
                *parent_scope.operations,
                PreparedCalledOperation(
                    contract=captured.contract,
                    environment_key=environment_key(
                        captured.definition, captured.environment
                    ),
                    target=target,
                ),
            ),
            "witness": lookup_command_witness(Path(cache)),
        }
    )
    software = LocalSoftware(Path(cache), scope.pixi, scope.system_env, {})
    with local_software_scope(software):
        standalone = run_operation(Parent, params={"value": 4})
    with monkeypatch.context() as patch, configured_calls(scope):
        patch.setattr(
            local_execution,
            "select_local_software",
            lambda *args, **kwargs: pytest.fail("software lookup"),
        )
        configured = run_operation(Parent, selection_key="parent", params={"value": 4})
    assert (
        standalone.artifacts["metrics"][0].artifact_id
        == configured.artifacts["metrics"][0].artifact_id
    )
    assert target.prefix != Path(sys.prefix)
    assert len(list(tmp_path.rglob("macros.txt"))) == 2


@pytest.mark.parametrize("cancelled", [False, True])
def test_configured_failure_propagates_and_releases_call_guard(cancelled: bool) -> None:
    from concurrent.futures import CancelledError

    from artisan.execution.invocation import ExecuteFailure

    class Failure(Scale):
        name = "configured_failure_scale"

        def execute_function(self, inputs: ExecuteInput) -> dict[str, list[int]]:
            error = CancelledError if cancelled else ValueError
            message = "configured failure"
            raise error(message)

    scope = scope_for(
        {"failure": CalledOperation(Failure), "good": CalledOperation(Scale)}
    )
    with configured_calls(scope):
        with pytest.raises(
            CancelledError if cancelled else ExecuteFailure, match="configured failure"
        ):
            run_operation(Failure, selection_key="failure", params={"value": 1})
        assert run_operation(Scale, selection_key="good", params={"value": 1}).success


class CommandInputs(CommandScale):
    name = "configured_command_inputs"

    class InputRole(StrEnum):
        source = "source"

    inputs: ClassVar = {"source": InputSpec(artifact_type="metric", materialize=False)}

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        return {}


@pytest.mark.parametrize("case", ["empty", "missing", "unknown", "no_directory"])
def test_configured_input_checks_precede_interpreter_observation(
    monkeypatch: pytest.MonkeyPatch,
    case: str,
) -> None:
    scope = scope_for({"score": CalledOperation(CommandInputs, {"value": 3})})
    monkeypatch.setattr(
        "artisan.execution.configured_calls.observe_current_worker",
        lambda *args: pytest.fail("Invalid or empty call observed software"),
    )
    source = MetricArtifact.draft({"value": 1}, "source.json").finalize()
    inputs = {
        "empty": {"source": []},
        "missing": {},
        "unknown": {"unknown": []},
        "no_directory": {"source": [source]},
    }[case]
    with configured_calls(scope):
        if case == "empty":
            result = run_operation(CommandInputs, selection_key="score", inputs=inputs)
            assert result.artifacts == {"metrics": []}
            assert result.lineage == {"metrics": []}
            assert result.support is None
        else:
            with pytest.raises(ValueError):
                run_operation(CommandInputs, selection_key="score", inputs=inputs)


def test_configured_command_observes_once_across_partitions(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from artisan.execution.environments.observed_worker import (
        ObservedWorker,
        observe_current_worker,
    )

    observations = []

    def observe(names: tuple[str, ...]) -> ObservedWorker:
        worker = observe_current_worker(names)
        observations.append(worker)
        return worker

    monkeypatch.setattr(
        "artisan.execution.configured_calls.observe_current_worker", observe
    )
    sources = [
        MetricArtifact.draft({"value": value}, f"{value}.json").finalize()
        for value in (1, 2)
    ]
    with configured_calls(
        scope_for({"score": CalledOperation(CommandInputs, {"value": 3})})
    ):
        result = run_operation(
            CommandInputs,
            selection_key="score",
            inputs={"source": sources},
            work_dir=tmp_path,
        )
    assert len(result.artifacts["metrics"]) == 2
    assert len(observations) == 1


class FailedCredentialCommand(CommandScale):
    name = "configured_failed_credential"

    def execute_command(self, inputs: dict[str, Any]) -> list[str]:
        return [
            "python",
            "-I",
            "-c",
            "import os,sys;print(os.environ['EXAMPLE_API_TOKEN'],file=sys.stderr);sys.exit(2)",
        ]


def test_configured_observed_credentials_are_redacted_from_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secret = "synthetic-observed-credential"
    monkeypatch.setenv("EXAMPLE_API_TOKEN", secret)
    with (
        configured_calls(
            scope_for({"score": CalledOperation(FailedCredentialCommand, {"value": 1})})
        ),
        pytest.raises(ExecuteFailure) as caught,
    ):
        run_operation(FailedCredentialCommand, selection_key="score", work_dir=tmp_path)
    assert secret not in str(caught.value)
    assert "<redacted>" in str(caught.value)


def test_prepared_native_routing_records_each_helper_once(tmp_path: Path) -> None:
    from artisan.execution.compute.native_routing import native_router
    from artisan.execution.environments.observed_worker import (
        ObservedCommandEnvironment,
        observe_current_worker,
    )
    from artisan.execution.recording.commands import capture_commands
    from artisan.schemas.specs.input_models import ExecuteInput
    from artisan.utils.command_supervisor import managed_invocation
    from artisan.utils.external_tools import run_command

    environment = ObservedCommandEnvironment(
        observe_current_worker(TRANSPORT_PACKAGES), tmp_path / "helper", {}
    )

    class NativeHelper(Scale):
        name = "configured_native_helper"

        def execute_function(self, inputs: ExecuteInput) -> dict[str, list[int]]:
            run_command(environment, ["python", "-I", "-c", "pass"], cwd=str(tmp_path))
            return super().execute_function(inputs)

    router = native_router(
        None,
        pixi=Path.home() / ".pixi/bin/pixi",
        system_env=Path("/usr/bin/env"),
        runtime_env={},
    )
    inputs = [
        ExecuteInput(inputs={}, execute_dir=None, log_path=None, files_dir=None)
    ] * 2
    with managed_invocation(), capture_commands() as recorder, router.context():
        result = router.route_execute(NativeHelper(params={"value": 3}), inputs, None)
    assert result == [{"values": [6]}, {"values": [6]}]
    assert [command.invocation for command in recorder.snapshot().commands] == [0, 1]
