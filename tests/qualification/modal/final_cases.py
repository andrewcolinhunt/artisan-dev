"""Exact public-pipeline assertions for the installed final provider image."""

from __future__ import annotations

from dataclasses import replace
from pathlib import Path
from typing import Any

from final_control import ObservedRunner
from modal_qualification_app import (
    CallbackLoop,
    CallbackReward,
    CommandProbe,
    NativeProbe,
    Seeds,
    TwoTools,
)

from artisan.execution import CalledOperation
from artisan.modal import ModalRunner
from artisan.modal.software import ModalSoftware
from artisan.modal.unit_owner import ModalUnitOwner
from artisan.orchestration import PipelineManager
from artisan.orchestration.runner_api import (
    CompiledPlan,
    LocalRunner,
    OwnershipState,
    RunnerResources,
    SealedDelivery,
)
from artisan.schemas import MetricArtifact
from artisan.schemas.enums import FailurePolicy
from artisan.schemas.execution.batch_strategy import BatchStrategy
from artisan.schemas.orchestration.output_reference import OutputReference
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.storage import ArtifactStore
from artisan.storage.core.artifact_query import query_artifacts

APPLICATIONS = ("modal_qualification_app",)
BATCH = BatchStrategy(artifacts_per_unit=1, units_per_worker=2, max_workers=1)


def native_callbacks(
    pipeline: PipelineManager, runner: ModalRunner, resources: RunnerResources
) -> dict[str, Any]:
    observed = ObservedRunner(runner)
    result = pipeline.run(
        CallbackLoop,
        called_operations={"reward": CalledOperation(CallbackReward)},
        step_runner=observed,
        runner_resources=resources,
        skip_cache=True,
    )
    assert result.status == StepStatus.SUCCEEDED, result.error
    (value,) = metrics(pipeline, result.step_number)
    assert value["total"] == sum(i**2 for i in range(100))
    assert value["platform"] == "linux"
    assert value["calls"] == 100
    assert len(observed.handles) == 1
    return value


def metrics(pipeline: PipelineManager, step_number: int) -> list[dict[str, Any]]:
    config = pipeline.config
    refs = query_artifacts(
        config.delta_root,
        artifact_type="metric",
        pipeline_run_id=pipeline.config.pipeline_run_id,
        storage=config.storage,
        files_root=config.files_root,
    )
    store = ArtifactStore(
        config.delta_root,
        files_root=config.files_root,
        fs=config.storage.filesystem(),
        storage_options=config.storage.delta_storage_options(),
    )
    values = []
    for item in refs:
        if item.current_step_number == step_number:
            artifact = store.get_artifact(item.artifact_id, "metric")
            assert isinstance(artifact, MetricArtifact)
            values.append(artifact.values)
    return values


def seed(pipeline: PipelineManager) -> OutputReference:
    result = pipeline.run(Seeds, step_runner=LocalRunner(), skip_cache=True)
    assert result.status == StepStatus.SUCCEEDED
    assert sorted(item["input"] for item in metrics(pipeline, result.step_number)) == [
        0,
        1,
    ]
    return result.output("values")


def nominal(
    pipeline: PipelineManager,
    runner: ModalRunner,
    manifest: Path,
    resources: RunnerResources,
) -> dict[str, object]:
    source = seed(pipeline)
    observed = ObservedRunner(runner)
    result = pipeline.run(
        TwoTools,
        step_runner=observed,
        inputs={"source": source},
        params={"manifest": str(manifest), "gpu": resources.gpus > 0},
        runner_resources=resources,
        batch_strategy=BATCH,
        skip_cache=True,
    )
    assert result.status == StepStatus.SUCCEEDED, result.error
    values = sorted(
        metrics(pipeline, result.step_number), key=lambda value: value["input"]
    )
    assert [value["input"] for value in values] == [0, 1]
    assert [value["value"] for value in values] == (
        [42, 42] if resources.gpus else [2, 4]
    )
    for value in values:
        assert [tool["role"] for tool in value["tools"]] == ["a", "b"]
        assert [tool["activation"] for tool in value["tools"]] == ["alpha", "beta"]
        assert [tool["packaging"] for tool in value["tools"]] == ["24.2", "25.0"]
        assert (
            len({value["worker_python"], *(tool["python"] for tool in value["tools"])})
            == 3
        )
        if resources.gpus:
            assert value["native_gpu"]["output"] == 42
            assert [gpu["output"] for gpu in value["gpu"]] == [42, 42]
    handles = observed.handles
    assert len(handles) == 2
    assert all(handle.ownership_state() == OwnershipState.CLOSED for handle in handles)
    receipts = [handle.result() for handle in handles]
    assert all(isinstance(receipt, SealedDelivery) for receipt in receipts)
    assert (
        len(
            {
                receipt.delivery.delivery_id
                for receipt in receipts
                if isinstance(receipt, SealedDelivery)
            }
        )
        == 2
    )
    return {
        "status": result.status.value,
        "values": values,
        "step_number": result.step_number,
    }


def nonzero(
    pipeline: PipelineManager,
    runner: ModalRunner,
    manifest: Path,
    resources: RunnerResources,
) -> dict[str, object]:
    source = seed(pipeline)
    observed = ObservedRunner(runner)
    result = pipeline.run(
        CommandProbe,
        step_runner=observed,
        inputs={"source": source},
        params={"manifest": str(manifest), "role": "a", "mode": "fail"},
        runner_resources=resources,
        batch_strategy=BATCH,
        failure_policy=FailurePolicy.CONTINUE,
        skip_cache=True,
    )
    assert result.status == StepStatus.PARTIAL, result.error
    values = metrics(pipeline, result.step_number)
    assert len(values) == 1
    assert values[0]["input"] == 0
    assert all(
        handle.ownership_state() == OwnershipState.CLOSED for handle in observed.handles
    )
    return {
        "status": result.status.value,
        "accepted_sibling": values[0],
    }


class StaleGPU(ObservedRunner):
    """Alter only the resolved measurement to prove worker-side drift rejection."""

    name = "modal"

    def resolve(
        self,
        plan: CompiledPlan,
        runner_resources: RunnerResources,
        *,
        application_modules: tuple[str, ...] = (),
    ) -> ModalSoftware:
        selected = self.delegate.resolve(
            plan, runner_resources, application_modules=application_modules
        )
        assert isinstance(selected, ModalSoftware)
        assert selected.gpu is not None
        return replace(
            selected,
            gpu=selected.gpu.model_copy(
                update={"device_classes": ("stale-gpu-class",)}
            ),
        )


def stale_gpu(
    pipeline: PipelineManager, runner: ModalRunner, resources: RunnerResources
) -> dict[str, object]:
    source = seed(pipeline)
    selected = StaleGPU(runner)
    failure = None
    try:
        result = pipeline.run(
            NativeProbe,
            inputs={"source": source},
            params={"gpu": True},
            step_runner=selected,
            runner_resources=resources,
            batch_strategy=BATCH,
            skip_cache=True,
        )
    except Exception as error:
        failure = type(error).__name__
    else:
        assert result.status == StepStatus.FAILED
    handles = selected.handles
    assert len(handles) == 2
    owner = handles[0].worker_owner
    assert isinstance(owner, ModalUnitOwner)
    assert owner.ownership_state() == OwnershipState.CLOSED
    diagnostics = " ".join(event.message or "" for event in owner.observations)
    assert "Modal GPU software changed after current qualification" in diagnostics
    assert "device_classes" in diagnostics
    assert any(event.gpu_host is not None for event in owner.observations)
    return {
        "worker_rejected_before_inert_entry": True,
        "controller_failure": failure,
        "unknown_retained": False,
    }
