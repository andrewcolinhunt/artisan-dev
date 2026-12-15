"""Modal GPU verification runs at execution time with zero resolution probes."""

from __future__ import annotations

import hashlib
import json
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from test_software import binding

from artisan.modal import gpu, runner, software, transport
from artisan.modal.bindings import PreparedModalImage
from artisan.modal.gpu import GPUProfileMismatchError
from artisan.modal.image_store import publish_image
from artisan.modal.resolution import function_profile
from artisan.modal.software import ModalSoftware
from artisan.modal.transport import ModalCall
from artisan.operations.examples.data_transformer import DataTransformer
from artisan.orchestration.runner_api import (
    AssignmentAttempt,
    InertCallControl,
    NativeGPUAllocation,
    PreparedLocalBindings,
    RunnerResources,
    compile_definition,
)
from artisan.schemas.execution.assignment import AssignmentIdentity
from artisan.schemas.execution.delivery_diagnostics import ExecutionResourcesObservation
from artisan.schemas.provenance.projection import BoundaryProjection
from artisan.storage.cache.retained_identity import retained_cache_key


def allocation(
    device: str = "00000000-0000-0000-0000-000000000001",
    *,
    devices: tuple[str, ...] | None = None,
    driver_version: str = "test-driver",
    device_models: tuple[str, ...] = ("NVIDIA A10G",),
    libcuda_sha256: str = "a" * 64,
    nvidia_smi_sha256: str = "b" * 64,
    ptxjit_sha256: str = "c" * 64,
    shell_sha256: str = "d" * 64,
) -> NativeGPUAllocation:
    return NativeGPUAllocation.model_validate(
        {
            "devices": list(devices) if devices is not None else ["GPU-" + device],
            "driver": {
                "driver_version": driver_version,
                "device_models": list(device_models),
                "libcuda_sha256": libcuda_sha256,
                "nvidia_smi_sha256": nvidia_smi_sha256,
            },
            "libraries": [
                {
                    "name": "libcuda.so.1",
                    "path": "/driver/libcuda.so.1",
                    "sha256": libcuda_sha256,
                },
                {
                    "name": "libnvidia-ptxjitcompiler.so.1",
                    "path": "/driver/libnvidia-ptxjitcompiler.so.1",
                    "sha256": ptxjit_sha256,
                },
            ],
            "shell_sha256": shell_sha256,
        }
    )


def selected(
    image: PreparedModalImage, *, gpu_count: int = 1, gpu_type: str = "A10G"
) -> ModalSoftware:
    current = binding(image)
    return replace(
        current,
        function=current.function.model_copy(
            update={"gpu_count": gpu_count, "gpu_type": gpu_type}
        ),
    )


@pytest.mark.parametrize(
    ("extra", "count"),
    [
        ({}, 1),
        ({"gpu_type": "A10G"}, 0),
        ({"gpu_type": "A10G:2"}, 1),
        ({"gpu_type": "a10g"}, 1),
        ({"gpu_type": "A10G", "other": True}, 1),
    ],
)
def test_resource_validation_rejects_implicit_or_ambiguous_gpu(
    extra: dict, count: int
) -> None:
    with pytest.raises(ValueError, match="Modal"):
        function_profile("im-qualified", RunnerResources(gpus=count, extra=extra))


def test_resource_configuration_matches_pinned_sdk() -> None:
    from modal._utils.function_utils import parse_gpu_config

    profile = function_profile(
        "im-qualified", RunnerResources(gpus=2, extra={"gpu_type": "A10G"})
    )
    actual = parse_gpu_config(f"{profile.gpu_type}:{profile.gpu_count}")
    assert (actual.count, actual.gpu_type) == (2, "A10G")


def test_resolve_performs_zero_gpu_probes_and_caches_by_canonical_gpu(
    prepared: tuple, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    image, worker, tool = prepared
    publish_image(image, cache_root=tmp_path)
    names = tuple(
        package.name for package in image.startup.worker.compatibility.packages
    )
    monkeypatch.setattr(runner.ModalRunner, "_providers", lambda _: ())
    monkeypatch.setattr(runner, "requirements", lambda *_: (names, (tool,)))
    monkeypatch.setattr(
        runner,
        "controller_compatibility",
        lambda *_: image.startup.worker.compatibility,
    )
    monkeypatch.setattr(
        runner.ModalRunner,
        "_check_deployment",
        lambda *_args: ("match", image.image_id),
    )
    monkeypatch.setattr(
        runner.ModalRunner,
        "_lookup_profile",
        Mock(side_effect=AssertionError("resolve must not launch Modal containers")),
    )
    provider = runner.ModalRunner(worker, "sample", cache_root=tmp_path)
    plan = compile_definition(DataTransformer)

    a100_1 = provider.resolve(
        plan,
        RunnerResources(
            cpus=2,
            memory_gb=8,
            gpus=1,
            time_limit="00:10:00",
            extra={"gpu_type": "A100-80GB"},
        ),
    )
    a100_2 = provider.resolve(
        plan,
        RunnerResources(
            cpus=4,
            memory_gb=32,
            gpus=1,
            time_limit="01:00:00",
            extra={"gpu_type": "A100-80GB"},
        ),
    )
    a100_40 = provider.resolve(
        plan, RunnerResources(gpus=1, extra={"gpu_type": "A100-40GB"})
    )
    l4 = provider.resolve(plan, RunnerResources(gpus=1, extra={"gpu_type": "L4"}))
    cpu = provider.resolve(plan, RunnerResources(gpus=0))

    assert a100_1.software_digest == a100_2.software_digest
    assert a100_40.software_digest != a100_1.software_digest
    assert l4.software_digest != a100_1.software_digest
    assert cpu.software_digest != a100_1.software_digest

    expected_cpu_payload = json.dumps(
        {
            "base_image": cpu.image.base_image,
            "builder_version": cpu.image.builder_version,
            "runtime": cpu.image.startup.runtime.model_dump(mode="json"),
            "selection": cpu.local.scientific_software_digest(),
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode()
    assert (
        cpu.software_digest
        == hashlib.sha256(
            b"artisan.modal-software-v3\0" + expected_cpu_payload
        ).hexdigest()
    )

    boundary = BoundaryProjection(
        boundary_inputs=(),
        input_attribution=(),
        occurrences=(),
        exports=(),
    )
    a100_attempt_1 = AssignmentAttempt(
        assignment=AssignmentIdentity(step_run_id="a" * 32, unit_index=0),
        attempt=0,
        generation=0,
        recipe_digest=plan.recipe.digest,
        software_digest=a100_1.software_digest,
        input_context_digest=boundary.input_context_digest,
    )
    a100_attempt_2 = a100_attempt_1.model_copy(
        update={"software_digest": a100_2.software_digest}
    )
    l4_attempt = a100_attempt_1.model_copy(
        update={"software_digest": l4.software_digest}
    )
    assert retained_cache_key(
        plan.recipe, a100_attempt_1, boundary
    ) == retained_cache_key(plan.recipe, a100_attempt_2, boundary)
    assert retained_cache_key(
        plan.recipe, a100_attempt_1, boundary
    ) != retained_cache_key(plan.recipe, l4_attempt, boundary)


@pytest.mark.parametrize("phase", ["code", "driver"])
def test_gpu_preflight_rejects_before_any_unpickle(
    modal_call: ModalCall, monkeypatch: pytest.MonkeyPatch, phase: str
) -> None:
    call = ModalCall.model_validate(
        {
            **modal_call.model_dump(),
            "function": modal_call.function.model_copy(
                update={"gpu_count": 1, "gpu_type": "A10G"}
            ),
        }
    )
    for name in (
        "verify_worker_activation",
        "verify_modal_runtime",
        "verify_modal_function",
    ):
        monkeypatch.setattr(transport, name, Mock())
    code = Mock(side_effect=ValueError("changed code") if phase == "code" else None)
    driver = Mock(side_effect=ValueError("changed driver"))
    monkeypatch.setattr(transport, "verify_runtime_compatibility", code)
    monkeypatch.setattr(transport, "capture_worker_gpu", driver)
    execute = Mock()
    monkeypatch.setattr(transport, "execute_inert_call", execute)
    with pytest.raises(ValueError, match="changed"):
        transport.execute_call(call, InertCallControl())
    execute.assert_not_called()
    if phase == "code":
        driver.assert_not_called()
    else:
        driver.assert_called_once_with(1, expected_gpu_type="A10G")


def test_gpu_software_rechecks_actual_driver_before_creator(
    prepared: tuple, monkeypatch: pytest.MonkeyPatch
) -> None:
    selected_software = selected(prepared[0])
    monkeypatch.setattr(software, "verify_modal_runtime", Mock())
    monkeypatch.setattr(software, "verify_modal_function", Mock())
    monkeypatch.setattr(
        software,
        "capture_worker_gpu",
        Mock(side_effect=ValueError("current driver differs")),
    )
    verify_creator = Mock()
    monkeypatch.setattr(PreparedLocalBindings, "verify", verify_creator)
    with pytest.raises(ValueError, match="current driver"):
        selected_software.verify(compile_definition(DataTransformer))
    verify_creator.assert_not_called()


def test_assignment_function_uses_exact_gpu_resource_string(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import modal

    from artisan.modal._cls_workers import bind_worker_cls

    seen = []
    bound_method = Mock()
    bound_instance = SimpleNamespace(assignment=bound_method)
    bound_cls = Mock(return_value=bound_instance)

    class _FakeCls:
        def with_options(self, **options: object) -> object:
            seen.append(options)
            return bound_cls

    from_name = Mock(return_value=_FakeCls())
    monkeypatch.setattr(modal.Cls, "from_name", from_name)
    profile = function_profile(
        "im-qualified", RunnerResources(gpus=2, extra={"gpu_type": "A10G"})
    )
    result = bind_worker_cls(
        "sample",
        "AssignmentWorker",
        "assignment",
        profile,
        environment_name="science",
        max_containers=3,
    )
    assert result is bound_method
    from_name.assert_called_once_with(
        "sample", "AssignmentWorker", environment_name="science"
    )
    assert seen == [
        {
            "cpu": 1.0,
            "memory": 4096,
            "timeout": 3600,
            "gpu": "A10G:2",
            "max_containers": 3,
        }
    ]


@pytest.mark.parametrize(
    ("gpu_type", "worker_model"),
    [
        ("T4", "Tesla T4"),
        ("L4", "NVIDIA L4"),
        ("A10G", "NVIDIA A10G"),
        ("L40S", "NVIDIA L40S"),
        ("A100-40GB", "NVIDIA A100-PCIE-40GB"),
        ("A100-80GB", "NVIDIA A100-SXM4-80GB"),
        ("A100-80GB", "NVIDIA A100 80GB PCIe"),
        ("H100!", "NVIDIA H100 80GB HBM3"),
        ("H100!", "NVIDIA H100-SXM5-80GB"),
        ("H100", "NVIDIA H100 80GB HBM3"),
        ("H100", "NVIDIA H200 141GB HBM3"),
        ("H200", "NVIDIA H200 141GB HBM3"),
        # Newer SKUs omitted from MODAL_GPU_ALLOWED_CLASSES verify count + CUDA loader.
        ("B200", "NVIDIA B200 180GB HBM3e"),
        ("RTX-PRO-6000", "NVIDIA RTX PRO 6000 Blackwell"),
    ],
)
def test_worker_accepts_allowed_canonical_gpu_classes_and_records_execution_resources(
    prepared: tuple,
    monkeypatch: pytest.MonkeyPatch,
    gpu_type: str,
    worker_model: str,
) -> None:
    worker_alloc = allocation(
        "00000000-0000-0000-0000-000000000002",
        driver_version="570.133.20",
        device_models=(worker_model,),
    )
    monkeypatch.setattr(gpu, "capture_native_gpu", lambda _: worker_alloc)
    loader = Mock()
    monkeypatch.setattr(gpu, "verify_native_gpu_loader", loader)
    monkeypatch.setattr(
        "artisan.execution.local_assignment.verify_native_gpu_loader", Mock()
    )

    assert gpu.capture_worker_gpu(1, expected_gpu_type=gpu_type) == worker_alloc
    loader.assert_called_once_with(worker_alloc)

    modal_software = selected(prepared[0], gpu_count=1, gpu_type=gpu_type)
    assignment = SimpleNamespace(inputs={}, context_artifacts={}, step_number=None)
    adapter = modal_software.create_adapter(
        assignment, working_root=Path("/worker"), runtime_env={}
    )
    assert getattr(adapter, "observed_gpu_host", None) == worker_alloc.observed_host()
    assert getattr(adapter, "bindings", None).native_gpu == worker_alloc
    assert getattr(
        adapter, "execution_resources", None
    ) == ExecutionResourcesObservation(
        provider="modal",
        milli_cpu=modal_software.function.milli_cpu,
        memory_mb=modal_software.function.memory_mb,
        gpu_count=1,
        gpu_type=gpu_type,
        timeout_seconds=modal_software.function.timeout_seconds,
        image_id=modal_software.function.image_id,
    )


@pytest.mark.parametrize(
    ("gpu_type", "actual_models", "expected_count", "actual_count"),
    [
        ("A100-80GB", ("NVIDIA A100-PCIE-40GB",), 1, 1),
        ("H100!", ("NVIDIA H200 141GB HBM3",), 1, 1),
        ("H100!", ("NVIDIA H100 NVL",), 1, 1),
        ("A100-80GB", ("NVIDIA L4",), 1, 1),
        ("A100-80GB", ("NVIDIA A100-SXM4-80GB",), 2, 1),
    ],
)
def test_worker_rejects_mismatched_gpu_class_or_count(
    monkeypatch: pytest.MonkeyPatch,
    gpu_type: str,
    actual_models: tuple[str, ...],
    expected_count: int,
    actual_count: int,
) -> None:
    actual_devices = tuple(
        f"GPU-00000000-0000-0000-0000-00000000000{i}"
        for i in range(1, actual_count + 1)
    )
    actual_alloc = allocation(devices=actual_devices, device_models=actual_models)
    monkeypatch.setattr(gpu, "capture_native_gpu", lambda _: actual_alloc)
    loader = Mock()
    monkeypatch.setattr(gpu, "verify_native_gpu_loader", loader)

    with pytest.raises(GPUProfileMismatchError) as caught:
        gpu.capture_worker_gpu(expected_count, expected_gpu_type=gpu_type)

    assert caught.value.observed_host == actual_alloc.observed_host()
    assert "GPU-" not in str(caught.value)
    assert "/driver/" not in str(caught.value)
    loader.assert_not_called()
