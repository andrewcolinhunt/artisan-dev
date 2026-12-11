"""Public submissions capture selected calls and retain one parent boundary."""

from __future__ import annotations

import platform
import subprocess
import sys
from enum import StrEnum
from pathlib import Path
from threading import Event
from typing import Any, ClassVar

import pytest
from fixtures.configured_operations import Scale
from fixtures.pipeline_store import pipeline_store

from artisan.composites import CompositeContext, CompositeDefinition
from artisan.execution import CalledOperation, run_operation
from artisan.execution.exceptions import AssignmentExecutionError
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.operations.examples.configured_generator import ConfiguredGenerator
from artisan.operations.examples.data_generator import DataGenerator
from artisan.orchestration import PipelineManager, StepDisposition
from artisan.orchestration.engine.current_outputs import read_current_step_outputs
from artisan.orchestration.runners import LocalRunner
from artisan.schemas import (
    ArtifactResult,
    InputSpec,
    MetricArtifact,
    OutputSpec,
    PostprocessInput,
    PreprocessInput,
)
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

    from artisan.composites import CompositeDefinition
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


class _SpecificityReducer(OperationDefinition):
    """Whole-stream reducer taking candidates (K), target (1), and optional off_targets (M)."""

    name = "integration_specificity_reducer"
    independent_input_streams: ClassVar[bool] = True
    per_artifact_dispatch: ClassVar[bool] = False

    class InputRole(StrEnum):
        candidates = "candidates"
        target = "target"
        off_targets = "off_targets"

    class OutputRole(StrEnum):
        scores = "scores"

    inputs: ClassVar = {
        "candidates": InputSpec(artifact_type="metric", materialize=False),
        "target": InputSpec(artifact_type="metric", materialize=False),
        "off_targets": InputSpec(
            artifact_type="metric", required=False, materialize=False
        ),
    }
    outputs: ClassVar = {
        "scores": OutputSpec(
            artifact_type="metric",
            derives_from={"inputs": ["candidates", "target", "off_targets"]},
            optional_parent_roles=("off_targets",),
        )
    }

    def preprocess(self, inputs: PreprocessInput) -> dict[str, object]:
        return {
            "candidates": [a.values["v"] for a in inputs.input_artifacts["candidates"]],
            "target": [a.values["v"] for a in inputs.input_artifacts["target"]],
            "off_targets": [
                a.values["v"] for a in inputs.input_artifacts.get("off_targets", [])
            ],
        }

    def execute_function(self, inputs: ExecuteInput) -> dict[str, object]:
        cands = list(inputs.inputs["candidates"])
        tgt = float(inputs.inputs["target"][0])
        offs = list(inputs.inputs["off_targets"])
        off_sum = sum(offs)
        return {
            "scores": [float(c) + tgt - off_sum for c in cands],
            "off_count": len(offs),
        }

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        scores = inputs.memory_outputs["scores"]
        off_count = int(inputs.memory_outputs["off_count"][0])
        target_ref = inputs.ref("target", index=0)
        off_refs = [inputs.ref("off_targets", index=i) for i in range(off_count)]
        result = ArtifactResult()
        for idx, score in enumerate(scores):
            sources: dict[str, list[Any]] = {
                "candidates": [inputs.ref("candidates", index=idx)],
                "target": [target_ref],
            }
            if off_refs:
                sources["off_targets"] = off_refs
            result.add_artifact(
                "scores",
                MetricArtifact.draft(
                    {"score": score, "off_count": off_count},
                    f"score_{idx}",
                    step_number=inputs.step_number,
                ),
                sources=sources,
            )
        return result


class _IndependentSpecificityComposite(CompositeDefinition):
    """Composite with independent_input_streams=True (unequal stream lengths)."""

    name = "integration_independent_specificity_composite"
    independent_input_streams: ClassVar[bool] = True

    class InputRole(StrEnum):
        candidates = "candidates"
        target = "target"
        off_targets = "off_targets"

    class OutputRole(StrEnum):
        scores = "scores"

    inputs: ClassVar = dict(_SpecificityReducer.inputs)
    outputs: ClassVar = {"scores": OutputSpec(artifact_type="metric")}

    def compose(self, ctx: CompositeContext) -> None:
        scored = ctx.call(
            _SpecificityReducer,
            inputs={
                "candidates": ctx.input("candidates"),
                "target": ctx.input("target"),
                "off_targets": ctx.input("off_targets"),
            },
        )
        ctx.output("scores", scored.output("scores"))


class _SharedTargetScorer(OperationDefinition):
    """Creator with shared singleton target role attached to every candidate."""

    name = "integration_shared_target_scorer"
    shared_input_roles: ClassVar[tuple[str, ...]] = ("target",)
    per_artifact_dispatch: ClassVar[bool] = False

    class InputRole(StrEnum):
        candidates = "candidates"
        target = "target"

    class OutputRole(StrEnum):
        scores = "scores"

    inputs: ClassVar = {
        "candidates": InputSpec(artifact_type="metric", materialize=False),
        "target": InputSpec(artifact_type="metric", materialize=False),
    }
    outputs: ClassVar = {
        "scores": OutputSpec(
            artifact_type="metric",
            derives_from={"inputs": ["candidates", "target"]},
        )
    }

    def preprocess(self, inputs: PreprocessInput) -> dict[str, object]:
        return {
            "candidates": [a.values["v"] for a in inputs.input_artifacts["candidates"]],
            "target": inputs.input_artifacts["target"][0].values["v"],
        }

    def execute_function(self, inputs: ExecuteInput) -> dict[str, object]:
        tgt = float(inputs.inputs["target"])
        return {"scores": [float(c) + tgt for c in inputs.inputs["candidates"]]}

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        scores = inputs.memory_outputs["scores"]
        target_ref = inputs.ref("target", index=0)
        result = ArtifactResult()
        for idx, score in enumerate(scores):
            result.add_artifact(
                "scores",
                MetricArtifact.draft(
                    {"score": score}, f"shared_{idx}", step_number=inputs.step_number
                ),
                sources={
                    "candidates": [inputs.ref("candidates", index=idx)],
                    "target": [target_ref],
                },
            )
        return result


class _SharedTargetComposite(CompositeDefinition):
    """Composite with shared_input_roles=('target',)."""

    name = "integration_shared_target_composite"
    shared_input_roles: ClassVar[tuple[str, ...]] = ("target",)

    class InputRole(StrEnum):
        candidates = "candidates"
        target = "target"

    class OutputRole(StrEnum):
        scores = "scores"

    inputs: ClassVar = dict(_SharedTargetScorer.inputs)
    outputs: ClassVar = {"scores": OutputSpec(artifact_type="metric")}

    def compose(self, ctx: CompositeContext) -> None:
        scored = ctx.call(
            _SharedTargetScorer,
            inputs={
                "candidates": ctx.input("candidates"),
                "target": ctx.input("target"),
            },
        )
        ctx.output("scores", scored.output("scores"))


def test_composite_independent_streams_and_shared_roles_in_pipeline_and_callback_ipc(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Composites with independent_input_streams or shared_input_roles work via pipeline.run and CallbackServer."""
    from artisan.composites.base.called_operations import capture_called_operations
    from artisan.execution.callback_router import CallbackRouter, CallbackServer
    from artisan.execution.environments.observed_worker import observe_current_worker
    from artisan.schemas.execution.called_operations import InProcessCalledOperation
    from artisan.schemas.execution.worker_transport import TRANSPORT_PACKAGES

    cands = [
        MetricArtifact.draft({"v": 10}, "cand_0").finalize(),
        MetricArtifact.draft({"v": 20}, "cand_1").finalize(),
    ]
    target = [MetricArtifact.draft({"v": 5}, "tgt_0").finalize()]
    offs = [
        MetricArtifact.draft({"v": 1}, "off_0").finalize(),
        MetricArtifact.draft({"v": 2}, "off_1").finalize(),
    ]

    # 1. pipeline.run with independent_input_streams=True (off_targets=2 and off_targets=0)
    with create_native_pipeline(
        name="composite_stream_policies",
        delta_root=tmp_path / "delta",
        staging_root=tmp_path / "staging",
        working_root=tmp_path / "work",
    ) as pipeline:
        store = pipeline_store(pipeline)

        step_with_offs = pipeline.run(
            _IndependentSpecificityComposite,
            inputs={"candidates": cands, "target": target, "off_targets": offs},
        )
        assert step_with_offs.status is StepStatus.SUCCEEDED, step_with_offs.error
        assert step_with_offs.succeeded_count == 1
        out_with_offs = [
            occ.artifact
            for occ in read_current_step_outputs(store, step_with_offs.step_run_id)[
                0
            ].occurrences
        ]
        assert sorted(a.values["score"] for a in out_with_offs) == [12.0, 22.0]
        assert all(a.values["off_count"] == 2 for a in out_with_offs)

        step_no_offs = pipeline.run(
            _IndependentSpecificityComposite,
            inputs={"candidates": cands, "target": target, "off_targets": []},
        )
        assert step_no_offs.status is StepStatus.SUCCEEDED, step_no_offs.error
        assert step_no_offs.succeeded_count == 1
        out_no_offs = [
            occ.artifact
            for occ in read_current_step_outputs(store, step_no_offs.step_run_id)[
                0
            ].occurrences
        ]
        assert sorted(a.values["score"] for a in out_no_offs) == [15.0, 25.0]
        assert all(a.values["off_count"] == 0 for a in out_no_offs)

        # 2. pipeline.run with shared_input_roles=('target',) partitioned per candidate
        step_shared = pipeline.run(
            _SharedTargetComposite,
            inputs={"candidates": cands, "target": target},
            batch_strategy={"artifacts_per_unit": 1},
        )
        assert step_shared.status is StepStatus.SUCCEEDED, step_shared.error
        assert step_shared.succeeded_count == 2
        out_shared = [
            occ.artifact
            for occ in read_current_step_outputs(store, step_shared.step_run_id)[
                0
            ].occurrences
        ]
        assert sorted(a.values["score"] for a in out_shared) == [15.0, 25.0]

    # 3. CallbackServer / run_operation IPC with both composites (K=2, target=1, off_targets=2 & 0)
    captured = capture_called_operations(
        {
            "specificity": CalledOperation(_IndependentSpecificityComposite),
            "shared": CalledOperation(_SharedTargetComposite),
        }
    )
    worker = observe_current_worker(TRANSPORT_PACKAGES)
    router = CallbackRouter(
        prepared={
            item.contract.key: InProcessCalledOperation(contract=item.contract)
            for item in captured
        },
        in_process_targets={item.contract.key: item for item in captured},
        worker_target=worker,
        pixi=Path("/bin/true"),
        system_env=Path("/usr/bin/env"),
        runtime_env={},
        working_root=tmp_path / "cb_work",
    )
    with CallbackServer(router, callback_dir=tmp_path / "cb_dir") as server:
        for k, v in server.env_vars().items():
            monkeypatch.setenv(k, v)

        ipc_with_offs = run_operation(
            _IndependentSpecificityComposite,
            selection_key="specificity",
            inputs={"candidates": cands, "target": target, "off_targets": offs},
        )
        assert [a.values["score"] for a in ipc_with_offs.artifacts["scores"]] == [
            12.0,
            22.0,
        ]

        ipc_no_offs = run_operation(
            _IndependentSpecificityComposite,
            selection_key="specificity",
            inputs={"candidates": cands, "target": target, "off_targets": []},
        )
        assert [a.values["score"] for a in ipc_no_offs.artifacts["scores"]] == [
            15.0,
            25.0,
        ]

        ipc_shared = run_operation(
            _SharedTargetComposite,
            selection_key="shared",
            inputs={"candidates": cands, "target": target},
        )
        assert [a.values["score"] for a in ipc_shared.artifacts["scores"]] == [
            15.0,
            25.0,
        ]
