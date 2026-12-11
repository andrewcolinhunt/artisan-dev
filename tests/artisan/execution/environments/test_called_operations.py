"""Unit tests for runner-neutral called_operations routing classification and schemas."""

from __future__ import annotations

import ast
import hashlib
from enum import StrEnum
from pathlib import Path
from typing import ClassVar

import pytest

from artisan.composites import CompositeContext, CompositeDefinition
from artisan.composites.base.compiler import compile_definition
from artisan.execution import CalledOperation
from artisan.execution.environments.called_operations import (
    classify_called_operations,
    contract_has_commands,
    in_process_called_definitions,
    strip_isolated_called_operations,
)
from artisan.operations.base import OperationDefinition
from artisan.operations.examples import DataGenerator, DataTransformer, StreamingEcho
from artisan.schemas import Environment, OutputSpec, RunnerResources
from artisan.schemas.execution.called_operations import (
    ExternalCalledOperation,
    InProcessCalledOperation,
    PreparedCalleePayload,
)
from artisan.schemas.execution.worker_transport import (
    WorkerTransportHeader,
)


def _env(tmp_path: Path, name: str) -> Environment:
    manifest = tmp_path / "pixi.toml"
    manifest.write_text(
        '[workspace]\nname = "demo"\nchannels = []\nplatforms = ["linux-64"]\n'
        f"[environments]\n{name} = []\n"
    )
    return Environment.from_pixi(manifest, name=name)


def test_strict_worker_env_routing_and_composite_classification(
    tmp_path: Path,
) -> None:
    worker_env = _env(tmp_path, "worker")
    rfd4_env = _env(tmp_path, "rfd4")
    tool_a = _env(tmp_path, "tool_a")
    tool_b = _env(tmp_path, "tool_b")

    class ForeignCaller(StreamingEcho):
        name = "foreign_caller_routing_test"
        calls_operations = True
        environment: Environment | None = rfd4_env

    class WorkerCmd(StreamingEcho):
        name = "worker_cmd_routing_test"
        environment: Environment | None = worker_env

    class ForeignA(StreamingEcho):
        name = "foreign_a_routing_test"
        environment: Environment | None = tool_a

    class ForeignB(StreamingEcho):
        name = "foreign_b_routing_test"
        environment: Environment | None = tool_b

    class AllWorkerComposite(CompositeDefinition):
        name = "all_worker_composite"

        class OutputRole(StrEnum):
            metrics = "metrics"

        inputs: ClassVar = {}
        outputs: ClassVar = {"metrics": OutputSpec(artifact_type="csv")}

        def compose(self, ctx: CompositeContext) -> None:
            ctx.call(DataGenerator, name="gen", params={"count": 1})
            out = ctx.call(WorkerCmd, name="cmd")
            ctx.output("metrics", out.output("output"))

    class SingleForeignComposite(CompositeDefinition):
        name = "single_foreign_composite"

        class OutputRole(StrEnum):
            metrics = "metrics"

        inputs: ClassVar = {}
        outputs: ClassVar = {"metrics": OutputSpec(artifact_type="csv")}

        def compose(self, ctx: CompositeContext) -> None:
            ctx.call(DataGenerator, name="gen", params={"count": 1})
            out = ctx.call(ForeignA, name="cmd_a")
            ctx.output("metrics", out.output("output"))

    class MultiForeignComposite(CompositeDefinition):
        name = "multi_foreign_composite"

        class OutputRole(StrEnum):
            metrics = "metrics"

        inputs: ClassVar = {}
        outputs: ClassVar = {"metrics": OutputSpec(artifact_type="csv")}

        def compose(self, ctx: CompositeContext) -> None:
            ctx.call(ForeignA, name="cmd_a")
            out = ctx.call(ForeignB, name="cmd_b")
            ctx.output("metrics", out.output("output"))

    plan = compile_definition(
        ForeignCaller,
        called_operations={
            "a_native": CalledOperation(DataGenerator, {"count": 1}),
            "b_worker_cmd": CalledOperation(WorkerCmd),
            "c_all_worker_comp": CalledOperation(AllWorkerComposite),
            "d_foreign_single": CalledOperation(ForeignA),
            "e_single_foreign_comp": CalledOperation(SingleForeignComposite),
            "f_multi_foreign_comp": CalledOperation(MultiForeignComposite),
        },
    )

    classified = {
        item.captured.contract.key: item
        for item in classify_called_operations(
            plan, worker_env, parent_resources=RunnerResources()
        )
    }

    # Even though caller.environment is rfd4_env, env=None and env==worker_env route in_process!
    assert classified["a_native"].route == "in_process"
    assert classified["a_native"].tool_environments == ()
    assert classified["b_worker_cmd"].route == "in_process"
    assert classified["b_worker_cmd"].tool_environments == ()
    assert classified["c_all_worker_comp"].route == "in_process"
    assert classified["c_all_worker_comp"].tool_environments == ()

    # Foreign environments route isolated with exact unique foreign env sets.
    assert classified["d_foreign_single"].route == "isolated"
    assert classified["d_foreign_single"].tool_environments == (tool_a,)
    assert classified["e_single_foreign_comp"].route == "isolated"
    assert classified["e_single_foreign_comp"].tool_environments == (tool_a,)
    assert classified["f_multi_foreign_comp"].route == "isolated"
    assert classified["f_multi_foreign_comp"].tool_environments == (tool_a, tool_b)

    # contract_has_commands distinguishes native-only vs command/composite-with-command.
    assert not contract_has_commands(classified["a_native"].captured.contract)
    assert contract_has_commands(classified["b_worker_cmd"].captured.contract)
    assert contract_has_commands(classified["c_all_worker_comp"].captured.contract)
    assert contract_has_commands(classified["e_single_foreign_comp"].captured.contract)

    # in_process_called_definitions excludes isolated callees completely.
    in_proc_defs = in_process_called_definitions(plan, worker_env)
    assert DataGenerator in in_proc_defs
    assert WorkerCmd in in_proc_defs
    assert AllWorkerComposite in in_proc_defs
    assert ForeignA not in in_proc_defs
    assert ForeignB not in in_proc_defs
    assert SingleForeignComposite not in in_proc_defs
    assert MultiForeignComposite not in in_proc_defs


def test_in_process_rejects_runner_resources_and_gpu_escalation(tmp_path: Path) -> None:
    worker_env = _env(tmp_path, "worker")

    class GpuInProcessOp(DataGenerator):
        name = "gpu_in_process_op"
        runner_resources: RunnerResources = RunnerResources(gpus=1)

    override_plan = compile_definition(
        DataTransformer,
        called_operations={
            "local": CalledOperation(DataGenerator, runner_resources={"cpus": 2})
        },
    )
    with pytest.raises(ValueError, match="does not accept runner_resources"):
        classify_called_operations(
            override_plan, worker_env, parent_resources=RunnerResources()
        )

    gpu_plan = compile_definition(
        DataTransformer,
        called_operations={"gpu_local": CalledOperation(GpuInProcessOp)},
    )
    with pytest.raises(ValueError, match="requires more GPUs"):
        classify_called_operations(
            gpu_plan, worker_env, parent_resources=RunnerResources(gpus=0)
        )
    # Succeeds when parent allocates sufficient GPUs.
    (classified,) = classify_called_operations(
        gpu_plan, worker_env, parent_resources=RunnerResources(gpus=1)
    )
    assert classified.route == "in_process"


def test_worker_requirements_excludes_isolated_callee_packages(
    tmp_path: Path,
) -> None:
    worker_env = _env(tmp_path, "worker")
    foreign_env = _env(tmp_path, "foreign")

    class ForeignCallee(StreamingEcho):
        name = "foreign_callee_pkg_test"
        environment: Environment | None = foreign_env

    # ForeignCallee is defined in this test module (not an installed distribution).
    # Because it routes isolated, collect_worker_packages for the parent must NOT
    # inspect or fail on ForeignCallee!
    from artisan.execution.worker_requirements import observed_controller_sources

    plan = compile_definition(
        DataGenerator,
        called_operations={"foreign": CalledOperation(ForeignCallee)},
    )
    packages, _ = observed_controller_sources(
        plan, (OperationDefinition,), worker_environment=worker_env
    )
    assert "dexterity-artisan" in packages


def test_prepared_callee_payload_verifies_hash_and_schemas_have_no_modal_imports() -> (
    None
):
    from artisan.execution.runtime_compatibility import capture_runtime_compatibility
    from artisan.schemas.execution.worker_transport import TRANSPORT_PACKAGES

    compatibility = capture_runtime_compatibility(TRANSPORT_PACKAGES)
    payload = b"sealed-bytes"
    valid = PreparedCalleePayload(
        header=WorkerTransportHeader(
            compatibility=compatibility,
            payload_sha256=hashlib.sha256(payload).hexdigest(),
        ),
        payload=payload,
    )
    assert valid.payload == payload

    with pytest.raises(ValueError, match="differs from its transport header"):
        PreparedCalleePayload(
            header=WorkerTransportHeader(
                compatibility=compatibility,
                payload_sha256="0" * 64,
            ),
            payload=payload,
        )

    # Verify provider-neutral layering: schemas/execution/called_operations.py imports no modal.
    source_path = (
        Path(__file__).resolve().parents[4]
        / "src/artisan/schemas/execution/called_operations.py"
    )
    tree = ast.parse(source_path.read_text())
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            assert all("modal" not in alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            assert "modal" not in node.module


def test_strip_isolated_called_operations_keeps_only_in_process(
    tmp_path: Path,
) -> None:
    foreign_env = _env(tmp_path, "foreign")

    class ForeignCallee(StreamingEcho):
        name = "foreign_strip_test"
        environment: Environment | None = foreign_env

    plan = compile_definition(
        DataGenerator,
        called_operations={
            "a_local": CalledOperation(DataGenerator, {"count": 1}),
            "b_foreign": CalledOperation(ForeignCallee),
        },
    )
    prepared = (
        InProcessCalledOperation(contract=plan.recipe.called_operations[0]),
        ExternalCalledOperation(
            contract=plan.recipe.called_operations[1],
            callee_software_digest="a" * 64,
        ),
    )
    stripped = strip_isolated_called_operations(plan, prepared)
    assert stripped.recipe == plan.recipe
    assert [item.contract.key for item in stripped.called_operations] == ["a_local"]
    stripped.instantiate()
