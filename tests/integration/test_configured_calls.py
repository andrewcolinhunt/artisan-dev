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


def test_command_op_stdlib_ipc_in_process_composite_and_isolated_worker(
    tmp_path: Path,
) -> None:
    """Process 2 speaks framed JSON over AF_UNIX to Process 1 (in-process, composite, isolated)."""
    import json
    import os
    from enum import StrEnum
    from typing import ClassVar

    from artisan.composites import CompositeContext, CompositeDefinition
    from artisan.composites.base.compiler import compile_definition
    from artisan.composites.examples import GenerateAndScore
    from artisan.execution.callback_router import (
        CallbackRouter,
        CallbackServer,
        IsolatedLocalCallbackDispatcher,
    )
    from artisan.execution.environments.called_operations import seal_callee_payload
    from artisan.execution.environments.observed_worker import observe_current_worker
    from artisan.execution.local_assignment import PreparedLocalBindings
    from artisan.schemas import OutputSpec
    from artisan.schemas.execution.called_operations import (
        InProcessCalledOperation,
        IsolatedLocalCalledOperation,
    )
    from artisan.schemas.execution.worker_transport import TRANSPORT_PACKAGES
    from artisan.utils.command_supervisor import managed_invocation

    class CompositeScale(CompositeDefinition):
        name = "integration_composite_scale"

        class OutputRole(StrEnum):
            metrics = "metrics"

        inputs: ClassVar = {}
        outputs: ClassVar = {"metrics": OutputSpec(artifact_type="metric")}

        def compose(self, ctx: CompositeContext) -> None:
            res = ctx.call(Scale, name="scale", params={"value": 4, "factor": 3})
            ctx.output("metrics", res.output("metrics"))

    worker = observe_current_worker(TRANSPORT_PACKAGES)
    # Build a controller-sealed isolated local callee for installed GenerateAndScore composite.
    isolated_plan = compile_definition(
        DataGenerator,
        called_operations={
            "iso": CalledOperation(GenerateAndScore, {"count": 2, "seed": 11}),
        },
    )
    iso_captured = isolated_plan.called_operations[0]
    callee_bindings = PreparedLocalBindings(
        worker=worker,
        tools=(),
        pixi=Path("/bin/true"),
        system_env=Path("/usr/bin/env"),
        launcher=None,
    )
    sealed = seal_callee_payload(
        iso_captured,
        callee_bindings,
        compatibility=worker.compatibility,
    )
    iso_entry = IsolatedLocalCalledOperation(
        contract=iso_captured.contract,
        callee_software_digest=callee_bindings.software_digest,
        callee_payload=sealed,
    )

    in_proc_plan = compile_definition(
        DataGenerator,
        called_operations={
            "local_scale": CalledOperation(Scale, {"factor": 2}),
            "local_comp": CalledOperation(CompositeScale),
        },
    )
    in_proc_targets = {
        item.contract.key: item for item in in_proc_plan.called_operations
    }
    prepared_map = {
        "local_scale": InProcessCalledOperation(
            contract=in_proc_targets["local_scale"].contract
        ),
        "local_comp": InProcessCalledOperation(
            contract=in_proc_targets["local_comp"].contract
        ),
        "iso": iso_entry,
    }
    parent_bindings = PreparedLocalBindings(
        worker=worker,
        tools=(),
        pixi=Path("/bin/true"),
        system_env=Path("/usr/bin/env"),
        launcher=None,
        called_operations=tuple(prepared_map[k] for k in sorted(prepared_map)),
    )
    dispatcher = IsolatedLocalCallbackDispatcher(
        callees={"iso": iso_entry},
        worker_profile=parent_bindings.worker_profile,
        runtime_env={},
    )
    router = CallbackRouter(
        prepared=prepared_map,
        in_process_targets=in_proc_targets,
        worker_target=worker,
        pixi=Path("/bin/true"),
        system_env=Path("/usr/bin/env"),
        runtime_env={},
        working_root=tmp_path / "work",
        step_number=1,
        isolated_dispatcher=dispatcher,
    )
    client_file = (
        Path(__file__).resolve().parents[2] / "src/artisan/execution/callback_client.py"
    )
    p2_script = f"""
import importlib.util, json, os, sys
from pathlib import Path
spec = importlib.util.spec_from_file_location("cb_client", {str(client_file)!r})
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)
client = mod.CallbackClient.from_env()
def read_metric(reply, call_dir):
    rel = reply["artifacts"]["metrics"][0]["blobs"]["content"]
    return json.loads((call_dir / rel).read_text())

cid1, d1, _ = client.prepare_call_dir()
r1 = read_metric(client.call_operation("local_scale", call_id=cid1, params={{"value": 7}}), d1)
cid2, d2, _ = client.prepare_call_dir()
r2 = read_metric(client.call_operation("local_comp", call_id=cid2), d2)
cid3, d3, _ = client.prepare_call_dir()
r3_raw = client.call_operation("iso", call_id=cid3)
print(json.dumps({{
    "p2_pid": os.getpid(),
    "local": r1,
    "comp": r2,
    "iso_datasets": len(r3_raw["artifacts"]["dataset"]),
    "iso_metrics": len(r3_raw["artifacts"]["metrics"]),
}}))
"""
    p1_pid = os.getpid()
    with (
        managed_invocation(),
        CallbackServer(router, callback_dir=tmp_path / "callbacks") as server,
    ):
        proc = subprocess.run(
            [sys.executable, "-I", "-c", p2_script],
            env={**os.environ, **server.env_vars()},
            capture_output=True,
            text=True,
            check=False,
        )
        assert proc.returncode == 0, proc.stderr
    data = json.loads(proc.stdout)
    assert data["local"]["value"] == 14
    assert data["local"]["pid"] == p1_pid  # Ran in-process on Process 1!
    assert data["comp"]["value"] == 12
    assert data["comp"]["pid"] == p1_pid  # Composite ran in-process on Process 1!
    assert data["iso_datasets"] == 2
    assert data["iso_metrics"] == 2


def test_callback_server_close_cancels_in_flight_isolated_worker_cleanly(
    tmp_path: Path,
) -> None:
    """Closing CallbackServer mid-isolated-callback tears down the child worker subtree cleanly."""
    import threading
    import time

    from artisan.composites.base.compiler import compile_definition
    from artisan.execution.callback_client import CallbackClient
    from artisan.execution.callback_router import (
        CallbackRouter,
        CallbackServer,
        IsolatedLocalCallbackDispatcher,
    )
    from artisan.execution.environments.called_operations import seal_callee_payload
    from artisan.execution.environments.observed_worker import observe_current_worker
    from artisan.execution.local_assignment import PreparedLocalBindings
    from artisan.operations.examples import Wait
    from artisan.schemas.execution.called_operations import IsolatedLocalCalledOperation
    from artisan.schemas.execution.worker_transport import TRANSPORT_PACKAGES
    from artisan.utils.command_supervisor import managed_invocation

    worker = observe_current_worker(TRANSPORT_PACKAGES)
    iso_plan = compile_definition(
        DataGenerator,
        called_operations={"sleep": CalledOperation(Wait, {"duration": 30.0})},
    )
    iso_captured = iso_plan.called_operations[0]
    callee_bindings = PreparedLocalBindings(
        worker=worker,
        tools=(),
        pixi=Path("/bin/true"),
        system_env=Path("/usr/bin/env"),
        launcher=None,
    )
    sealed = seal_callee_payload(
        iso_captured,
        callee_bindings,
        compatibility=worker.compatibility,
    )
    iso_entry = IsolatedLocalCalledOperation(
        contract=iso_captured.contract,
        callee_software_digest=callee_bindings.software_digest,
        callee_payload=sealed,
    )
    parent_bindings = PreparedLocalBindings(
        worker=worker,
        tools=(),
        pixi=Path("/bin/true"),
        system_env=Path("/usr/bin/env"),
        launcher=None,
        called_operations=(iso_entry,),
    )
    dispatcher = IsolatedLocalCallbackDispatcher(
        callees={"sleep": iso_entry},
        worker_profile=parent_bindings.worker_profile,
        runtime_env={},
    )
    router = CallbackRouter(
        prepared={"sleep": iso_entry},
        in_process_targets={},
        worker_target=worker,
        pixi=Path("/bin/true"),
        system_env=Path("/usr/bin/env"),
        runtime_env={},
        working_root=tmp_path / "work",
        isolated_dispatcher=dispatcher,
    )
    client_errors: list[BaseException] = []
    with managed_invocation():
        server = CallbackServer(router, callback_dir=tmp_path / "callbacks").start()
        assert server.socket_path is not None
        client = CallbackClient(
            server.socket_path, server.token, tmp_path / "callbacks"
        )

        def _call() -> None:
            try:
                client.call_operation("sleep")
            except BaseException as exc:
                client_errors.append(exc)

        caller_thread = threading.Thread(target=_call)
        caller_thread.start()
        # Wait until the isolated callback worker has actually started.
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and server._active_child is None:
            time.sleep(0.05)
        assert server._active_child is not None
        started = time.monotonic()
        server.close()
        elapsed = time.monotonic() - started
        caller_thread.join(timeout=5.0)
        assert not caller_thread.is_alive()
        assert elapsed < 8.0
        assert client_errors  # In-flight call failed/cancelled cleanly.
        assert not (server.socket_path and server.socket_path.exists())
