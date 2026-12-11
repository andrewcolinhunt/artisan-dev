"""Parent-worker callback routing, Process-2 IPC, and depth-1 enforcement tests."""

from __future__ import annotations

from enum import StrEnum
from pathlib import Path
from typing import ClassVar

import pytest
from fixtures.configured_operations import Scale

from artisan.composites import CompositeContext, CompositeDefinition
from artisan.composites.base.compiler import compile_definition
from artisan.execution import CalledOperation, run_operation
from artisan.execution.callback_router import (
    CallbackRouter,
    bind_callback_router,
    inside_callback_scope,
)
from artisan.execution.environments.observed_worker import observe_current_worker
from artisan.operations.examples import DataGenerator, DataTransformer
from artisan.schemas import OutputSpec
from artisan.schemas.artifact.metric import MetricArtifact
from artisan.schemas.execution.called_operations import InProcessCalledOperation
from artisan.schemas.execution.worker_transport import TRANSPORT_PACKAGES


class DoubleScaleComposite(CompositeDefinition):
    name = "double_scale_callback_composite"

    class OutputRole(StrEnum):
        metrics = "metrics"

    inputs: ClassVar = {}
    outputs: ClassVar = {"metrics": OutputSpec(artifact_type="metric")}

    def compose(self, ctx: CompositeContext) -> None:
        first = ctx.call(Scale, name="scale", params={"value": 3, "factor": 2})
        ctx.output("metrics", first.output("metrics"))


def _make_router(
    tmp_path: Path,
    called_operations: dict[str, CalledOperation],
    *,
    step_number: int | None = 5,
) -> CallbackRouter:
    plan = compile_definition(DataGenerator, called_operations=called_operations)
    worker = observe_current_worker(TRANSPORT_PACKAGES)
    prepared = {
        item.contract.key: InProcessCalledOperation(contract=item.contract)
        for item in plan.called_operations
    }
    in_process = {item.contract.key: item for item in plan.called_operations}
    return CallbackRouter(
        prepared=prepared,
        in_process_targets=in_process,
        worker_target=worker,
        pixi=Path("/bin/true"),
        system_env=Path("/usr/bin/env"),
        runtime_env={},
        working_root=tmp_path,
        step_number=step_number,
    )


def test_run_operation_routes_directly_via_bound_router_and_omits_definition(
    tmp_path: Path,
) -> None:
    router = _make_router(
        tmp_path,
        {"scale": CalledOperation(Scale, {"factor": 4})},
        step_number=7,
    )
    with bind_callback_router(router):
        # Calling with definition works.
        res1 = run_operation(Scale, selection_key="scale", params={"value": 3})
        assert res1.artifacts["metrics"][0].values["value"] == 12
        assert res1.artifacts["metrics"][0].origin_step_number == 7

        # Calling with selection_key only (definition=None) also works.
        res2 = run_operation(selection_key="scale", params={"value": 5})
        assert res2.artifacts["metrics"][0].values["value"] == 20

        # Overriding fixed parameter fails.
        with pytest.raises(ValueError, match="override configured fixed settings"):
            run_operation(
                Scale, selection_key="scale", params={"value": 3, "factor": 9}
            )

        # Mismatched definition fails.
        with pytest.raises(ValueError, match="does not match configured operation"):
            run_operation(DataGenerator, selection_key="scale")

        # Unknown selection_key fails.
        with pytest.raises(ValueError, match="Unknown configured operation key"):
            run_operation(selection_key="missing")

        # Missing selection_key inside callback context fails.
        with pytest.raises(ValueError, match="requires its selection_key"):
            run_operation(Scale, params={"value": 2})


def test_run_operation_executes_static_composite_callback_and_rejects_params(
    tmp_path: Path,
) -> None:
    router = _make_router(
        tmp_path,
        {"comp": CalledOperation(DoubleScaleComposite)},
        step_number=2,
    )
    with bind_callback_router(router):
        result = run_operation(DoubleScaleComposite, selection_key="comp")
        metric = result.artifacts["metrics"][0]
        assert isinstance(metric, MetricArtifact)
        assert metric.values["value"] == 6
        assert metric.origin_step_number == 2

        with pytest.raises(ValueError, match="reject request parameters"):
            run_operation(selection_key="comp", params={"extra": 1})


def test_runtime_depth_1_guard_blocks_nested_callbacks(tmp_path: Path) -> None:
    router = _make_router(
        tmp_path,
        {"scale": CalledOperation(Scale, {"factor": 2})},
    )
    with (
        bind_callback_router(router),
        inside_callback_scope(),
        pytest.raises(ValueError, match="Nested callbacks are not allowed"),
    ):
        run_operation(Scale, selection_key="scale", params={"value": 2})


def test_standalone_run_operation_rejects_selection_key_or_missing_definition() -> None:
    with pytest.raises(ValueError, match="selection_key requires"):
        run_operation(DataTransformer, selection_key="tx")
    with pytest.raises(ValueError, match="requires a definition class"):
        run_operation()
