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


def test_in_process_callback_progress_and_delivery_diagnostics(
    tmp_path: Path,
) -> None:
    import json
    import time

    from artisan.execution.progress import progress_file_scope
    from artisan.execution.recording.delivery_diagnostics import (
        DeliveryRecorder,
        _failure_log,
    )
    from artisan.operations.base import OperationDefinition
    from artisan.schemas.execution.assignment import (
        AssignmentAttempt,
        AssignmentIdentity,
        DeliveryIdentity,
    )
    from artisan.schemas.specs.input_models import ExecuteInput

    class _FailingCallee(OperationDefinition):
        name = "failing_in_process_callee_diag"
        inputs: ClassVar = {}
        outputs: ClassVar = {}

        def execute_function(self, inputs: ExecuteInput) -> None:
            del inputs
            msg = "callback failure with secret-value-xyz"
            raise RuntimeError(msg)

    recorder = DeliveryRecorder(sensitive_values=("secret-value-xyz",))
    router = _make_router(
        tmp_path,
        {
            "scale": CalledOperation(Scale, {"factor": 3}),
            "fail": CalledOperation(_FailingCallee),
        },
        step_number=4,
    )
    router.diagnostics = recorder
    progress_file = tmp_path / "progress.json"

    try:
        with progress_file_scope(progress_file), bind_callback_router(router):
            res1 = run_operation(Scale, selection_key="scale", params={"value": 2})
            assert res1.artifacts["metrics"][0].values["value"] == 6
            snap1 = json.loads(progress_file.read_bytes())
            assert snap1["phase"] == "callbacks_completed"
            assert snap1["current"] == 1
            assert snap1["unit"] == "callbacks"
            assert snap1["metrics"]["callbacks_completed"] == 1
            assert snap1["metrics"]["callback_key"] == "scale"

            res2 = run_operation(Scale, selection_key="scale", params={"value": 4})
            assert res2.artifacts["metrics"][0].values["value"] == 12
            snap2 = json.loads(progress_file.read_bytes())
            assert snap2["phase"] == "callbacks_completed"
            assert snap2["current"] == 2
            assert snap2["metrics"]["callbacks_completed"] == 2

            with pytest.raises(Exception, match="callback failure"):
                run_operation(_FailingCallee, selection_key="fail")
            snap_fail = json.loads(progress_file.read_bytes())
            assert snap_fail["phase"] == "callback_failed:fail"
            assert snap_fail["current"] == 2
            assert snap_fail["metrics"]["callbacks_completed"] == 2

        recorder.cleanup = "closed"
        delivery = DeliveryIdentity.new(
            AssignmentAttempt(
                assignment=AssignmentIdentity(step_run_id="a" * 32, unit_index=0),
                attempt=0,
                generation=0,
                recipe_digest="b" * 32,
                input_context_digest="c" * 32,
                software_digest="d" * 64,
            )
        )
        diag = recorder.finish(delivery, started=time.perf_counter(), failure=None)
        assert len(diag.callbacks) == 3
        assert [cb.selection_key for cb in diag.callbacks] == ["scale", "scale", "fail"]
        assert [cb.operation_name for cb in diag.callbacks] == [
            Scale.name,
            Scale.name,
            _FailingCallee.name,
        ]
        assert [cb.succeeded for cb in diag.callbacks] == [True, True, False]
        assert set(diag.callbacks[0].timings) == {
            "setup",
            "preprocess",
            "execute",
            "postprocess",
        }
        assert diag.callbacks[2].error is not None
        assert "secret-value-xyz" not in diag.callbacks[2].error
        assert "<redacted>" in diag.callbacks[2].error
        assert diag.invocations == ()

        log_text = _failure_log(diag).decode("utf-8")
        assert f"=== Callback: scale ({Scale.name}, succeeded) ===" in log_text
        assert f"=== Callback: fail ({_FailingCallee.name}, failed) ===" in log_text
        assert "<redacted>" in log_text
        assert "secret-value-xyz" not in log_text
    finally:
        OperationDefinition._registry.pop(_FailingCallee.name, None)
