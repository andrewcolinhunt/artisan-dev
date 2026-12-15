"""GPU evidence is measured on the worker and never freezes physical placement."""

from __future__ import annotations

import hashlib
import json
import logging
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

import pytest
from test_software import binding

from artisan.errors import ArtisanError, ErrorCode
from artisan.modal import gpu, runner, software, transport, unit_worker
from artisan.modal.bindings import PreparedModalImage
from artisan.modal.gpu import GPUProbe, GPUProbeReply, GPUProfileMismatchError
from artisan.modal.image_store import publish_image
from artisan.modal.resolution import function_profile
from artisan.modal.software import ModalSoftware
from artisan.modal.transport import ModalCall
from artisan.operations.examples.data_transformer import DataTransformer
from artisan.orchestration.runner_api import (
    AssignmentAttempt,
    AssignmentLaunchError,
    CancellationStatus,
    CommandOwnershipError,
    GPUCompatibilityProfile,
    NativeGPUAllocation,
    NativeGPUSoftware,
    OwnershipState,
    PreparedLocalBindings,
    RunnerResources,
    compile_definition,
)
from artisan.schemas.execution.assignment import AssignmentIdentity
from artisan.schemas.provenance.projection import BoundaryProjection
from artisan.storage.cache.retained_identity import retained_cache_key


def allocation(
    device: str = "00000000-0000-0000-0000-000000000001",
    *,
    devices: tuple[str, ...] | None = None,
    driver_version: str = "test-driver",
    device_models: tuple[str, ...] = ("test-model",),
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


def selected(image: PreparedModalImage) -> ModalSoftware:
    current = binding(image)
    return replace(
        current,
        function=current.function.model_copy(
            update={"gpu_count": 1, "gpu_type": "A10G"}
        ),
        gpu=allocation().compatibility_profile(),
    )


def request(image: PreparedModalImage) -> GPUProbe:
    current = selected(image)
    return GPUProbe(
        nonce=uuid4(),
        function=current.function,
        runtime=image.startup.runtime,
        compatibility=current.compatibility,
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


def test_live_allocation_is_not_in_scientific_identity(
    prepared: tuple, monkeypatch: pytest.MonkeyPatch
) -> None:
    current = selected(prepared[0])
    first = allocation(
        driver_version="570.124.06",
        device_models=("NVIDIA A100 80GB PCIe",),
    )
    second = allocation(
        "00000000-0000-0000-0000-000000000002",
        driver_version="570.133.20",
        device_models=("NVIDIA A100-SXM4-80GB",),
        libcuda_sha256="1" * 64,
        nvidia_smi_sha256="2" * 64,
        ptxjit_sha256="3" * 64,
        shell_sha256="4" * 64,
    )
    assert first != second
    assert first.compatibility_profile() == second.compatibility_profile()
    a100_software = replace(current, gpu=first.compatibility_profile())
    assert (
        a100_software.software_digest
        == replace(current, gpu=second.compatibility_profile()).software_digest
    )
    seen = []
    monkeypatch.setattr(software, "capture_worker_gpu", lambda *_: second)
    original_create = PreparedLocalBindings.create_adapter

    def capture_local_create(
        local: PreparedLocalBindings, *args: object, **kwargs: object
    ) -> object:
        seen.append(local)
        return original_create(local, *args, **kwargs)

    monkeypatch.setattr(gpu, "verify_native_gpu_loader", Mock())
    monkeypatch.setattr(
        "artisan.execution.local_assignment.verify_native_gpu_loader", Mock()
    )
    monkeypatch.setattr(PreparedLocalBindings, "create_adapter", capture_local_create)
    assignment = SimpleNamespace(inputs={}, context_artifacts={}, step_number=None)
    adapter = current.create_adapter(
        assignment, working_root=Path("/worker"), runtime_env={}
    )
    assert seen[0].native_gpu == second
    assert getattr(adapter, "observed_gpu_host", None) == second.observed_host()
    assert current.local.native_gpu is None
    changed_class = a100_software.gpu.model_copy(
        update={"device_classes": ("NVIDIA A100-40GB",)}
    )
    assert (
        a100_software.software_digest
        != replace(a100_software, gpu=changed_class).software_digest
    )
    changed_count = replace(
        a100_software,
        function=a100_software.function.model_copy(update={"gpu_count": 2}),
        gpu=GPUCompatibilityProfile(
            device_count=2, device_classes=a100_software.gpu.device_classes
        ),
    )
    assert a100_software.software_digest != changed_count.software_digest


def test_gpu_probe_verifies_qualified_code_before_measurement(
    prepared: tuple, monkeypatch: pytest.MonkeyPatch
) -> None:
    probe = request(prepared[0])
    seen = []
    for name in (
        "verify_worker_activation",
        "verify_modal_runtime",
        "verify_modal_function",
        "verify_runtime_compatibility",
    ):
        monkeypatch.setattr(gpu, name, lambda *_args, phase=name: seen.append(phase))
    monkeypatch.setattr(
        gpu, "capture_worker_gpu", lambda *_: (seen.append("measure"), allocation())[1]
    )
    reply = gpu.probe_gpu(probe)
    reply.verify(probe)
    assert reply.software == allocation().software_profile()
    assert seen == [
        "verify_worker_activation",
        "verify_modal_runtime",
        "verify_modal_function",
        "verify_runtime_compatibility",
        "measure",
    ]
    assert "GPU-" not in reply.model_dump_json()
    assert "/driver/" not in reply.model_dump_json()
    with pytest.raises(ValueError, match="fresh request"):
        reply.verify(probe.model_copy(update={"nonce": uuid4()}))
    invalid_model = allocation(device_models=("   ",))
    monkeypatch.setattr(gpu, "capture_worker_gpu", lambda *_: invalid_model)
    failed_reply = gpu.probe_gpu(probe)
    assert failed_reply.software is None
    assert failed_reply.error is not None
    assert "empty" in failed_reply.error
    with pytest.raises(ValueError, match="empty"):
        reply.model_copy(update={"software": invalid_model.software_profile()}).verify(
            probe
        )


def test_probe_compatibility_failure_never_measures_gpu(
    prepared: tuple, monkeypatch: pytest.MonkeyPatch
) -> None:
    for name in (
        "verify_worker_activation",
        "verify_modal_runtime",
        "verify_modal_function",
    ):
        monkeypatch.setattr(gpu, name, Mock())
    monkeypatch.setattr(
        gpu,
        "verify_runtime_compatibility",
        Mock(side_effect=ValueError("code changed")),
    )
    measure = Mock()
    monkeypatch.setattr(gpu, "capture_worker_gpu", measure)
    reply = gpu.probe_gpu(request(prepared[0]))
    assert reply.software is None
    assert "code changed" in reply.error
    measure.assert_not_called()


def test_worker_rejects_incompatible_profile_and_invalid_loader(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    current = allocation(
        driver_version="570.133.20",
        device_models=("NVIDIA A100-SXM4-80GB",),
    )
    monkeypatch.setattr(gpu, "capture_native_gpu", lambda _: current)
    loader = Mock()
    monkeypatch.setattr(gpu, "verify_native_gpu_loader", loader)
    changed = GPUCompatibilityProfile(
        device_count=1, device_classes=("NVIDIA A100-40GB",)
    )
    with pytest.raises(GPUProfileMismatchError, match="changed after") as caught:
        gpu.capture_worker_gpu(1, changed)
    assert isinstance(caught.value, ValueError)
    assert caught.value.observed_host == current.observed_host()
    assert "device_classes(('NVIDIA A100-40GB',)->('NVIDIA A100-80GB',))" in str(
        caught.value
    )
    loader.assert_not_called()
    loader.side_effect = ValueError("foreign libcuda")
    with pytest.raises(ValueError, match="foreign libcuda"):
        gpu.capture_worker_gpu(1, current.compatibility_profile())


@pytest.mark.parametrize(
    ("field_name", "expected_fragment"),
    [
        ("device_count", "device_count(2->1)"),
        (
            "device_classes",
            "device_classes(('NVIDIA A100-80GB',)->('test-model',))",
        ),
    ],
)
def test_gpu_profile_mismatch_reports_exact_drifted_field(
    monkeypatch: pytest.MonkeyPatch,
    field_name: str,
    expected_fragment: str,
) -> None:
    current = allocation()
    monkeypatch.setattr(gpu, "capture_native_gpu", lambda _: current)
    loader = Mock()
    monkeypatch.setattr(gpu, "verify_native_gpu_loader", loader)

    payload = current.compatibility_profile().model_dump(mode="python")
    if field_name == "device_count":
        payload["device_count"] = 2
    else:
        payload["device_classes"] = ("NVIDIA A100-80GB",)

    expected = GPUCompatibilityProfile.model_validate(payload)
    with pytest.raises(GPUProfileMismatchError) as caught:
        gpu.capture_worker_gpu(1, expected)

    message = str(caught.value)
    assert isinstance(caught.value, ValueError)
    assert caught.value.observed_host == current.observed_host()
    assert message.startswith(
        "Modal GPU software changed after current qualification: "
    )
    assert expected_fragment in message
    all_fields = {"device_count", "device_classes"}
    for unchanged in all_fields - {field_name}:
        assert unchanged not in message
    assert "GPU-" not in message
    assert "/driver/" not in message
    assert len(message) <= 512
    loader.assert_not_called()


def test_gpu_profile_mismatch_all_fields_differ_and_length_bounded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import artisan.modal as modal_pkg

    assert "GPUProfileMismatchError" not in modal_pkg.__all__
    assert GPUProfileMismatchError("plain message").observed_host is None

    current = allocation()
    monkeypatch.setattr(gpu, "capture_native_gpu", lambda _: current)
    monkeypatch.setattr(gpu, "verify_native_gpu_loader", Mock())

    expected = GPUCompatibilityProfile(
        device_count=2, device_classes=("NVIDIA A100-80GB",)
    )
    with pytest.raises(GPUProfileMismatchError) as caught:
        gpu.capture_worker_gpu(1, expected)

    message = str(caught.value)
    assert caught.value.observed_host == current.observed_host()
    assert len(message) <= 512
    assert "GPU-" not in message
    assert "/driver/" not in message
    for token in (
        "device_count(2->1)",
        "device_classes(('NVIDIA A100-80GB',)->('test-model',))",
    ):
        assert token in message

    huge_expected = GPUCompatibilityProfile(device_count=2, device_classes=("m" * 500,))
    with pytest.raises(GPUProfileMismatchError) as huge_caught:
        gpu.capture_worker_gpu(1, huge_expected)
    assert len(str(huge_caught.value)) == 512
    assert str(huge_caught.value).endswith("...")


@pytest.mark.usefixtures("unit_runtime")
def test_probe_and_science_share_poisoned_worker_lease(
    prepared: tuple, monkeypatch: pytest.MonkeyPatch
) -> None:
    probe = request(prepared[0])
    monkeypatch.setattr(
        unit_worker, "probe_gpu", Mock(side_effect=CommandOwnershipError("unknown"))
    )
    with pytest.raises(CommandOwnershipError, match="unknown"):
        unit_worker.invoke_unit(probe.model_dump_json().encode())
    with pytest.raises(CommandOwnershipError, match="unresolved unit"):
        unit_worker.invoke_unit(probe.model_dump_json().encode())


@pytest.mark.usefixtures("unit_runtime")
def test_completed_probe_releases_lease_without_authored_entry(
    prepared: tuple, monkeypatch: pytest.MonkeyPatch
) -> None:
    probe = request(prepared[0])
    reply = GPUProbeReply(
        nonce=probe.nonce,
        request_sha256=probe.digest,
        entry_id=uuid4(),
        software=allocation().software_profile(),
    )
    monkeypatch.setattr(unit_worker, "probe_gpu", lambda _: reply)
    science = Mock(side_effect=AssertionError("authored science"))
    monkeypatch.setattr(unit_worker, "execute_call", science)
    assert (
        unit_worker.invoke_unit(probe.model_dump_json().encode())
        == reply.model_dump_json().encode()
    )
    assert (
        unit_worker.invoke_unit(probe.model_dump_json().encode())
        == reply.model_dump_json().encode()
    )
    science.assert_not_called()


def test_resolve_remeasures_before_each_cache_decision(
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
    seen = []

    def spawn(encoded: bytes) -> Mock:
        probe = GPUProbe.model_validate_json(encoded)
        seen.append(probe)
        reply = GPUProbeReply(
            nonce=probe.nonce,
            request_sha256=probe.digest,
            entry_id=uuid4(),
            software=allocation().software_profile(),
        )
        return Mock(get=lambda: reply.model_dump_json().encode())

    monkeypatch.setattr(
        runner.ModalRunner,
        "_check_deployment",
        lambda *_args: ("match", image.image_id),
    )
    monkeypatch.setattr(
        runner.ModalRunner,
        "_lookup_profile",
        lambda *_args, **_kwargs: Mock(spawn=spawn),
    )
    provider = runner.ModalRunner(worker, "sample", cache_root=tmp_path)
    resources = RunnerResources(gpus=1, extra={"gpu_type": "A10G"})

    def resolve() -> object:
        return provider.resolve(compile_definition(DataTransformer), resources)

    assert resolve().software_digest == resolve().software_digest
    assert len(seen) == 2
    assert seen[0].nonce != seen[1].nonce


@pytest.mark.parametrize(
    ("profile_timeout", "ready_after", "budget"),
    [
        pytest.param(3600, 90, 300, id="queued-past-one-minute"),
        pytest.param(3600, 300, 300, id="startup-deadline"),
        pytest.param(45, 90, 45, id="shorter-function-timeout"),
    ],
)
def test_gpu_probe_uses_bounded_startup_budget(
    prepared: tuple,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    profile_timeout: int,
    ready_after: int,
    budget: int,
) -> None:
    image, worker, _ = prepared
    started = 10.0
    now = started
    measured = allocation().software_profile()
    owner = Mock(spec=runner.GPUProbeOwner)
    owner.ownership_state.return_value = OwnershipState.UNKNOWN

    def wait_for_probe(timeout: float) -> NativeGPUSoftware:
        nonlocal now
        now += min(timeout, ready_after)
        if ready_after >= timeout:
            raise TimeoutError
        owner.ownership_state.return_value = OwnershipState.CLOSED
        return measured

    owner.result.side_effect = wait_for_probe
    monkeypatch.setattr(runner, "time", SimpleNamespace(monotonic=lambda: now))
    monkeypatch.setattr(runner, "GPUProbeOwner", Mock(return_value=owner))
    monkeypatch.setattr(runner.ModalRunner, "_lookup_profile", Mock())
    provider = runner.ModalRunner(worker, "sample")
    profile = selected(image).function.model_copy(
        update={"timeout_seconds": profile_timeout}
    )
    if ready_after < budget:
        with caplog.at_level(logging.INFO, logger="artisan.modal.runner"):
            assert (
                provider._measure_gpu(image, profile)
                == measured.compatibility_profile()
            )
        assert measured.observed_host().model_dump_json() in caplog.text
        owner.request_close.assert_not_called()
    else:
        with pytest.raises(AssignmentLaunchError) as caught:
            provider._measure_gpu(image, profile)
        assert isinstance(caught.value.__cause__, TimeoutError)
        assert caught.value.handles == ()
        assert caught.value.worker_owners == (owner,)
        assert caught.value.cancellation.status == CancellationStatus.UNKNOWN
        owner.request_close.assert_called_once_with(started + budget)
    owner.result.assert_called_once_with(budget)


def test_resolution_failure_retains_unknown_probe_owner(
    prepared: tuple, monkeypatch: pytest.MonkeyPatch
) -> None:
    image, worker, _ = prepared
    function = Mock(spawn=Mock(side_effect=OSError("submission ambiguous")))
    monkeypatch.setattr(
        runner.ModalRunner, "_lookup_profile", lambda *_args, **_kwargs: function
    )
    provider = runner.ModalRunner(worker, "sample")
    with pytest.raises(AssignmentLaunchError) as caught:
        provider._measure_gpu(image, selected(image).function)
    assert caught.value.handles == ()
    assert len(caught.value.worker_owners) == 1
    assert caught.value.worker_owners[0].ownership_state() == OwnershipState.UNKNOWN


@pytest.mark.parametrize("phase", ["code", "driver"])
def test_gpu_preflight_rejects_before_any_unpickle(
    modal_call: ModalCall, monkeypatch: pytest.MonkeyPatch, phase: str
) -> None:
    from artisan.orchestration.runner_api import InertCallControl

    call = ModalCall.model_validate(
        {
            **modal_call.model_dump(),
            "function": modal_call.function.model_copy(
                update={"gpu_count": 1, "gpu_type": "A10G"}
            ),
            "gpu": allocation().compatibility_profile(),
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
        driver.assert_called_once_with(1, call.gpu)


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
    ("probe_model", "worker_model"),
    [
        ("NVIDIA A100 80GB PCIe", "NVIDIA A100-SXM4-80GB"),
        ("NVIDIA A100-PCIE-80GB", "NVIDIA A100-SXM4-80GB"),
        ("NVIDIA H100 PCIe", "NVIDIA H100 80GB HBM3"),
        ("NVIDIA H100 80GB HBM3", "NVIDIA H100-SXM5-80GB"),
        ("NVIDIA A100-PCIE-40GB", "NVIDIA A100-SXM4-40GB"),
        ("NVIDIA H200", "NVIDIA H200 141GB HBM3"),
        ("NVIDIA B200", "NVIDIA B200 180GB HBM3e"),
        ("Tesla T4", "NVIDIA T4"),
        ("NVIDIA L4", "NVIDIA L4"),
        ("NVIDIA L40S", "NVIDIA L40S"),
    ],
)
def test_worker_tolerates_form_factor_and_driver_rollout_and_binds_host_allocation(
    prepared: tuple,
    monkeypatch: pytest.MonkeyPatch,
    probe_model: str,
    worker_model: str,
) -> None:
    probe_alloc = allocation(
        driver_version="570.124.06",
        device_models=(probe_model,),
        libcuda_sha256="1" * 64,
        nvidia_smi_sha256="2" * 64,
        ptxjit_sha256="3" * 64,
        shell_sha256="4" * 64,
    )
    worker_alloc = allocation(
        "00000000-0000-0000-0000-000000000002",
        driver_version="570.133.20",
        device_models=(worker_model,),
        libcuda_sha256="a" * 64,
        nvidia_smi_sha256="b" * 64,
        ptxjit_sha256="c" * 64,
        shell_sha256="d" * 64,
    )
    monkeypatch.setattr(gpu, "capture_native_gpu", lambda _: worker_alloc)
    loader = Mock()
    monkeypatch.setattr(gpu, "verify_native_gpu_loader", loader)
    monkeypatch.setattr(
        "artisan.execution.local_assignment.verify_native_gpu_loader", Mock()
    )

    expected_profile = probe_alloc.compatibility_profile()
    assert gpu.capture_worker_gpu(1, expected_profile) == worker_alloc
    loader.assert_called_once_with(worker_alloc)

    modal_software = replace(
        selected(prepared[0]),
        gpu=expected_profile,
    )
    assignment = SimpleNamespace(inputs={}, context_artifacts={}, step_number=None)
    adapter = modal_software.create_adapter(
        assignment, working_root=Path("/worker"), runtime_env={}
    )
    assert getattr(adapter, "observed_gpu_host", None) == worker_alloc.observed_host()
    assert getattr(adapter, "bindings", None).native_gpu == worker_alloc


@pytest.mark.parametrize(
    ("expected_models", "actual_models", "expected_count", "actual_count"),
    [
        (("NVIDIA A100 80GB PCIe",), ("NVIDIA A100-PCIE-40GB",), 1, 1),
        (("NVIDIA H100 80GB HBM3",), ("NVIDIA H100 NVL",), 1, 1),
        (("NVIDIA A100 80GB PCIe",), ("NVIDIA L4",), 1, 1),
        (("NVIDIA A100-SXM4-80GB",), ("NVIDIA A100-SXM4-80GB",), 2, 1),
    ],
)
def test_worker_rejects_incompatible_gpu_tier_or_count(
    monkeypatch: pytest.MonkeyPatch,
    expected_models: tuple[str, ...],
    actual_models: tuple[str, ...],
    expected_count: int,
    actual_count: int,
) -> None:
    expected_devices = tuple(
        f"GPU-00000000-0000-0000-0000-00000000000{i}"
        for i in range(1, expected_count + 1)
    )
    actual_devices = tuple(
        f"GPU-00000000-0000-0000-0000-00000000000{i}"
        for i in range(1, actual_count + 1)
    )
    expected_alloc = allocation(devices=expected_devices, device_models=expected_models)
    actual_alloc = allocation(devices=actual_devices, device_models=actual_models)
    monkeypatch.setattr(gpu, "capture_native_gpu", lambda _: actual_alloc)
    loader = Mock()
    monkeypatch.setattr(gpu, "verify_native_gpu_loader", loader)

    with pytest.raises(GPUProfileMismatchError) as caught:
        gpu.capture_worker_gpu(expected_count, expected_alloc.compatibility_profile())

    assert caught.value.observed_host == actual_alloc.observed_host()
    assert "GPU-" not in str(caught.value)
    assert "/driver/" not in str(caught.value)
    loader.assert_not_called()


def test_modal_cache_key_and_replay_stable_across_form_factors_and_driver_rollout(
    prepared: tuple,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    from artisan.orchestration.retained_replay import RetainedReplayPreparation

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

    probes = iter(
        [
            allocation(
                driver_version="570.124.06",
                device_models=("NVIDIA A100 80GB PCIe",),
                libcuda_sha256="1" * 64,
                nvidia_smi_sha256="2" * 64,
                ptxjit_sha256="3" * 64,
                shell_sha256="4" * 64,
            ).software_profile(),
            allocation(
                driver_version="570.133.20",
                device_models=("NVIDIA A100-SXM4-80GB",),
                libcuda_sha256="a" * 64,
                nvidia_smi_sha256="b" * 64,
                ptxjit_sha256="c" * 64,
                shell_sha256="d" * 64,
            ).software_profile(),
            allocation(
                driver_version="570.133.20",
                device_models=("NVIDIA A100-PCIE-40GB",),
            ).software_profile(),
            allocation(
                driver_version="570.133.20",
                device_models=("NVIDIA L4",),
            ).software_profile(),
        ]
    )

    def spawn(encoded: bytes) -> Mock:
        probe = GPUProbe.model_validate_json(encoded)
        reply = GPUProbeReply(
            nonce=probe.nonce,
            request_sha256=probe.digest,
            entry_id=uuid4(),
            software=next(probes),
        )
        return Mock(get=lambda: reply.model_dump_json().encode())

    monkeypatch.setattr(
        runner.ModalRunner,
        "_check_deployment",
        lambda *_args: ("match", image.image_id),
    )
    monkeypatch.setattr(
        runner.ModalRunner,
        "_lookup_profile",
        lambda *_args, **_kwargs: Mock(spawn=spawn),
    )
    provider = runner.ModalRunner(worker, "sample", cache_root=tmp_path)
    plan = compile_definition(DataTransformer)

    a100_resources = RunnerResources(gpus=1, extra={"gpu_type": "A100-80GB"})
    pcie_software = provider.resolve(plan, a100_resources)
    sxm4_software = provider.resolve(plan, a100_resources)
    a100_40gb_software = provider.resolve(
        plan, RunnerResources(gpus=1, extra={"gpu_type": "A100-40GB"})
    )
    l4_software = provider.resolve(
        plan, RunnerResources(gpus=1, extra={"gpu_type": "L4"})
    )
    cpu_software = provider.resolve(plan, RunnerResources(gpus=0))

    assert pcie_software.software_digest == sxm4_software.software_digest
    assert a100_40gb_software.software_digest != pcie_software.software_digest
    assert l4_software.software_digest != pcie_software.software_digest

    expected_cpu_payload = json.dumps(
        {
            "image": cpu_software.image.digest,
            "selection": cpu_software.local.software_digest,
            "function": cpu_software.function.scientific_profile(),
        },
        sort_keys=True,
        separators=(",", ":"),
    ).encode()
    assert (
        cpu_software.software_digest
        == hashlib.sha256(
            b"artisan.modal-software-v2\0" + expected_cpu_payload
        ).hexdigest()
    )

    boundary = BoundaryProjection(
        boundary_inputs=(),
        input_attribution=(),
        occurrences=(),
        exports=(),
    )
    pcie_attempt = AssignmentAttempt(
        assignment=AssignmentIdentity(step_run_id="a" * 32, unit_index=0),
        attempt=0,
        generation=0,
        recipe_digest=plan.recipe.digest,
        software_digest=pcie_software.software_digest,
        input_context_digest=boundary.input_context_digest,
    )
    sxm4_attempt = pcie_attempt.model_copy(
        update={"software_digest": sxm4_software.software_digest}
    )
    l4_attempt = pcie_attempt.model_copy(
        update={"software_digest": l4_software.software_digest}
    )
    assert retained_cache_key(
        plan.recipe, pcie_attempt, boundary
    ) == retained_cache_key(plan.recipe, sxm4_attempt, boundary)
    assert retained_cache_key(
        plan.recipe, pcie_attempt, boundary
    ) != retained_cache_key(plan.recipe, l4_attempt, boundary)

    from artisan.schemas.execution.admission import AdmissionReference
    from artisan.schemas.execution.assignment import DeliveryIdentity, SealedDelivery
    from artisan.schemas.execution.retained_replay import RetainedReplayConfiguration
    from artisan.storage.core.execution_source import ScientificExecutionSource
    from artisan.storage.core.retained_reader import RetainedReader

    receipt = SealedDelivery(
        delivery=DeliveryIdentity.new(pcie_attempt),
        seal_uri="memory://seal.json",
        seal_digest="e" * 32,
    )
    admission = AdmissionReference(attempt=pcie_attempt, record_digest="f" * 32)
    source = ScientificExecutionSource(
        plan=SimpleNamespace(receipt=receipt, admission=admission),
        admission=Mock(),
    )
    monkeypatch.setattr(
        "artisan.orchestration.retained_replay.read_execution_source",
        lambda *_a, **_kw: source,
    )
    prep = RetainedReplayPreparation(
        identity=AssignmentIdentity(step_run_id="b" * 32, unit_index=0),
        source=source,
        plan=plan,
        boundary=boundary,
        artifacts={},
        runtime_env={},
        allow_code_change=False,
    )
    monkeypatch.setattr(RetainedReader, "read", lambda *_a, **_kw: None)
    monkeypatch.setattr(
        "artisan.orchestration.retained_replay.read_replay_configuration",
        lambda *_a, **_kw: RetainedReplayConfiguration(
            delivery=receipt.delivery,
            admission_digest=admission.record_digest,
            seal_digest=receipt.seal_digest,
            status="available",
            required_runtime_keys=(),
        ),
    )
    committer = SimpleNamespace(delta_root="memory://delta", fs=Mock())
    diagnostic = prep.validate_selection(committer, sxm4_software.software_digest)
    assert diagnostic.selected_software_digest == pcie_software.software_digest
    with pytest.raises(ArtisanError) as replay_err:
        prep.validate_selection(committer, l4_software.software_digest)
    assert replay_err.value.code == ErrorCode.REPLAY_CODE_CHANGED
