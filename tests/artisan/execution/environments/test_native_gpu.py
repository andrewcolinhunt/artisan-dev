"""Native GPU placement binds visibility via nvidia-smi and CUDA_VISIBLE_DEVICES."""

from __future__ import annotations

import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from artisan.execution.compute.prepared import PreparedCommandEnvironment
from artisan.execution.environments import native_gpu
from artisan.execution.environments.observed_worker import ObservedCommandEnvironment
from artisan.schemas.execution.container_environment import PreparedOCIEnvironment
from artisan.schemas.execution.gpu import GPUDriverIdentity

UUID_A = "GPU-00000000-0000-0000-0000-000000000001"
UUID_B = "GPU-00000000-0000-0000-0000-000000000002"


@pytest.fixture
def hardware(monkeypatch: pytest.MonkeyPatch) -> dict[str, str]:
    state = {"driver_version": "synthetic-driver"}
    monkeypatch.delenv("CUDA_VISIBLE_DEVICES", raising=False)
    monkeypatch.setattr(
        native_gpu.subprocess,
        "check_output",
        lambda *_a, **_kw: f"0, {UUID_A}\n1, {UUID_B}\n",
    )
    monkeypatch.setattr(
        native_gpu,
        "capture_gpu_driver",
        lambda devices: GPUDriverIdentity(
            driver_version=state["driver_version"],
            device_models=("synthetic-device",),
        ),
    )
    return state


def test_zero_request_does_not_inspect_or_claim_hardware(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        native_gpu.subprocess,
        "check_output",
        lambda *a, **kw: pytest.fail("CPU work inspected GPU hardware"),
    )
    assert native_gpu.capture_native_gpu(0) is None
    assert native_gpu.native_gpu_environment(None, {"CUDA_VISIBLE_DEVICES": ""}) == {}


def test_requested_subset_preserves_visibility_order_and_exact_uuid(
    hardware: dict[str, str], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "1,0")
    allocation = native_gpu.capture_native_gpu(1)
    assert allocation is not None
    assert allocation.devices == (UUID_B,)
    assert native_gpu.resolve_container_gpu_devices(("0",)) == (UUID_A,)
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", UUID_B)
    native_gpu.verify_native_gpu(allocation)
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", UUID_A)
    with pytest.raises(ValueError, match="allocation or driver changed"):
        native_gpu.verify_native_gpu(allocation)


@pytest.mark.parametrize(
    "visibility", ["", "-1", "all", "2", f"0,{UUID_A}", "GPU-0000"]
)
def test_hidden_unavailable_duplicate_or_ambiguous_visibility_rejects(
    hardware: dict[str, str], monkeypatch: pytest.MonkeyPatch, visibility: str
) -> None:
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", visibility)
    with pytest.raises(ValueError, match="GPU"):
        native_gpu.capture_native_gpu(1)


def test_request_count_and_driver_changes_are_checked(hardware: dict[str, str]) -> None:
    with pytest.raises(ValueError, match="count exceeds"):
        native_gpu.capture_native_gpu(3)
    allocation = native_gpu.capture_native_gpu(1)
    assert allocation is not None
    hardware["driver_version"] = "999.0.0"
    with pytest.raises(ValueError, match="driver changed"):
        native_gpu.verify_native_gpu(allocation)


def test_software_identity_excludes_uuid(hardware: dict[str, str]) -> None:
    allocation = native_gpu.capture_native_gpu(1)
    assert allocation is not None
    relocated = allocation.model_copy(update={"devices": (UUID_B,)})
    assert allocation != relocated
    assert allocation.software_descriptor() == relocated.software_descriptor()


def test_runtime_cannot_expand_or_replace_allocated_visibility(
    hardware: dict[str, str],
) -> None:
    allocation = native_gpu.capture_native_gpu(1)
    assert allocation is not None
    expected = {"CUDA_VISIBLE_DEVICES": UUID_A, "NVIDIA_VISIBLE_DEVICES": UUID_A}
    assert native_gpu.native_gpu_environment(allocation, {}) == expected
    assert native_gpu.native_gpu_environment(allocation, expected) == expected
    for name in expected:
        with pytest.raises(ValueError, match="cannot replace"):
            native_gpu.native_gpu_environment(allocation, {name: "all"})


def test_process_pack_cannot_mix_concrete_gpu_allocations(
    hardware: dict[str, str], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from artisan.execution import local_packing

    allocation = native_gpu.capture_native_gpu(1)
    assert allocation is not None
    requests = tuple(
        SimpleNamespace(
            bindings=SimpleNamespace(
                worker=SimpleNamespace(digest="same-worker"),
                compatibility="same-compatibility",
                launcher="same-launcher",
                native_gpu=allocation.model_copy(update={"devices": (device,)}),
            )
        )
        for device in (UUID_A, UUID_B)
    )
    monkeypatch.setattr(
        local_packing,
        "_LocalPack",
        lambda *a: pytest.fail("Mismatched GPU pack started"),
    )
    with pytest.raises(ValueError, match="GPU allocation"):
        local_packing.launch_local_assignments(
            requests, working_root=tmp_path, units_per_worker=2
        )


def test_observed_and_prepared_activation_cannot_expand_gpu_visibility(
    hardware: dict[str, str],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    oci: PreparedOCIEnvironment,
) -> None:
    allocation = native_gpu.capture_native_gpu(1)
    assert allocation is not None
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "all")
    target = SimpleNamespace(
        executable=Path(sys.executable), environment={"CUDA_VISIBLE_DEVICES": "all"}
    )
    observed = ObservedCommandEnvironment(target, tmp_path / "observed", gpu=allocation)
    assert observed.wrap_command(["python"]) == [sys.executable]
    observed_env = observed.prepare_env()
    assert observed_env["CUDA_VISIBLE_DEVICES"] == UUID_A
    monkeypatch.setattr(
        "artisan.execution.compute.prepared.native_executable",
        lambda *a: oci.native.prefix / "bin/python",
    )
    prepared = PreparedCommandEnvironment(
        oci.native,
        Path("/qualified/pixi"),
        Path("/usr/bin/env"),
        tmp_path / "prepared",
        gpu=allocation,
    )
    argv = prepared.wrap_command(["python", "-c", "pass"])
    assert f"CUDA_VISIBLE_DEVICES={UUID_A}" in argv
    assert "CUDA_VISIBLE_DEVICES=all" not in argv
    prepared_env = prepared.prepare_env()
    assert prepared_env["CUDA_VISIBLE_DEVICES"] == UUID_A
    for factory in (
        lambda: ObservedCommandEnvironment(
            target, tmp_path, {"CUDA_VISIBLE_DEVICES": "all"}, gpu=allocation
        ),
        lambda: PreparedCommandEnvironment(
            oci.native,
            Path("/pixi"),
            Path("/env"),
            tmp_path,
            {"CUDA_VISIBLE_DEVICES": "all"},
            gpu=allocation,
        ),
    ):
        with pytest.raises(ValueError, match="cannot replace"):
            factory()


def test_closed_software_profile_preserves_existing_descriptor_bytes(
    hardware: dict[str, str],
) -> None:
    from artisan.schemas.execution.gpu import NativeGPUSoftware

    allocation = native_gpu.capture_native_gpu(1)
    assert allocation is not None
    expected = {
        "device_count": len(allocation.devices),
        "driver": allocation.driver.model_dump(mode="json"),
    }
    assert allocation.software_descriptor() == expected
    profile = allocation.software_profile()
    assert NativeGPUSoftware.model_validate_json(profile.model_dump_json()) == profile
    assert UUID_A not in profile.model_dump_json()
    for update in (
        {"device_count": True},
        {"device_count": 0},
        {"devices": [UUID_A]},
    ):
        with pytest.raises(ValueError):
            NativeGPUSoftware.model_validate({**profile.model_dump(), **update})


@pytest.mark.parametrize("observed", [False, True])
def test_shared_native_router_keeps_gpu(
    hardware: dict[str, str],
    tmp_path: Path,
    oci: PreparedOCIEnvironment,
    observed: bool,
) -> None:
    from artisan.execution.compute.native_routing import native_router
    from artisan.execution.environments.observed_worker import observe_current_worker
    from artisan.schemas.execution.worker_transport import TRANSPORT_PACKAGES

    allocation = native_gpu.capture_native_gpu(1)
    assert allocation is not None
    target = observe_current_worker(TRANSPORT_PACKAGES) if observed else oci.native
    router = native_router(
        target,
        pixi=Path("/qualified/pixi"),
        system_env=Path("/usr/bin/env"),
        runtime_env={},
        gpu=allocation,
    )
    assert router.gpu is allocation
    if observed:
        assert router.command_environment is not None
        environment = router.command_environment(tmp_path)
        assert isinstance(environment, ObservedCommandEnvironment)
        assert environment.gpu is allocation
        assert environment.prepare_env()["CUDA_VISIBLE_DEVICES"] == UUID_A


@pytest.mark.parametrize(
    ("raw_name", "expected_class"),
    [
        ("NVIDIA A100 80GB PCIe", "NVIDIA A100-80GB"),
        ("NVIDIA A100-SXM4-80GB", "NVIDIA A100-80GB"),
        ("NVIDIA A100-PCIE-80GB", "NVIDIA A100-80GB"),
        ("NVIDIA A100-PCIE-40GB", "NVIDIA A100-40GB"),
        ("NVIDIA A100-SXM4-40GB", "NVIDIA A100-40GB"),
        ("NVIDIA H100 80GB HBM3", "NVIDIA H100-80GB"),
        ("NVIDIA H100 PCIe", "NVIDIA H100-80GB"),
        ("NVIDIA H100-SXM5-80GB", "NVIDIA H100-80GB"),
        ("NVIDIA H100 SXM5 80GB", "NVIDIA H100-80GB"),
        ("NVIDIA H100 NVL", "NVIDIA H100-NVL"),
        ("NVIDIA H200", "NVIDIA H200-141GB"),
        ("NVIDIA H200 141GB HBM3", "NVIDIA H200-141GB"),
        ("NVIDIA H200 141GB HBM3e", "NVIDIA H200-141GB"),
        ("NVIDIA H200 NVL", "NVIDIA H200-NVL"),
        ("NVIDIA B200", "NVIDIA B200-180GB"),
        ("NVIDIA B200 180GB HBM3e", "NVIDIA B200-180GB"),
        ("Tesla T4", "NVIDIA T4"),
        ("NVIDIA Tesla T4", "NVIDIA T4"),
        ("NVIDIA T4", "NVIDIA T4"),
        ("NVIDIA L4", "NVIDIA L4"),
        ("NVIDIA L40S", "NVIDIA L40S"),
        ("NVIDIA A10G", "NVIDIA A10G"),
        ("Tesla V100-PCIE-16GB", "NVIDIA V100-16GB"),
        ("Tesla V100-SXM2-32GB", "NVIDIA V100-32GB"),
        ("NVIDIA RTX 4090", "NVIDIA RTX-4090"),
        ("  test-model  ", "test-model"),
        ("test-model", "test-model"),
        ("synthetic-gpu", "synthetic-gpu"),
        ("AMD Instinct MI300X OAM", "AMD Instinct MI300X OAM"),
        ("custom-pcie-gpu", "custom-pcie-gpu"),
        ("NVIDIA", "NVIDIA"),
        ("NVIDIA PCIe", "NVIDIA PCIe"),
    ],
)
def test_normalize_gpu_model_canonicalizes_and_is_idempotent(
    raw_name: str, expected_class: str
) -> None:
    from artisan.schemas.execution.gpu import normalize_gpu_model

    normalized = normalize_gpu_model(raw_name)
    assert normalized == expected_class
    assert normalize_gpu_model(normalized) == normalized


def test_normalize_gpu_model_distinguishes_tiers_and_rejects_empty() -> None:
    from artisan.schemas.execution.gpu import normalize_gpu_model, normalize_gpu_models

    assert normalize_gpu_model("NVIDIA A100-PCIE-40GB") != normalize_gpu_model(
        "NVIDIA A100 80GB PCIe"
    )
    assert normalize_gpu_model("NVIDIA H100 PCIe") != normalize_gpu_model(
        "NVIDIA H100 NVL"
    )
    assert normalize_gpu_model("NVIDIA H200") != normalize_gpu_model("NVIDIA H200 NVL")
    assert normalize_gpu_model("Tesla V100-PCIE-16GB") != normalize_gpu_model(
        "Tesla V100-SXM2-32GB"
    )
    assert (
        len(
            {
                normalize_gpu_model("NVIDIA L4"),
                normalize_gpu_model("NVIDIA T4"),
                normalize_gpu_model("NVIDIA A10G"),
                normalize_gpu_model("NVIDIA L40S"),
            }
        )
        == 4
    )
    assert normalize_gpu_models(
        ("NVIDIA A100-SXM4-80GB", "NVIDIA A100 80GB PCIe", "NVIDIA L4")
    ) == ("NVIDIA A100-80GB", "NVIDIA L4")

    for empty in ("", "   ", "\t\n"):
        with pytest.raises(ValueError, match="empty"):
            normalize_gpu_model(empty)


def test_gpu_compatibility_and_observed_host_round_trip_and_strict_validation(
    hardware: dict[str, str],
) -> None:
    from artisan.schemas.execution.gpu import (
        GPUCompatibilityProfile,
        NativeGPUSoftware,
        ObservedGPUHost,
    )

    compat = GPUCompatibilityProfile(
        device_count=2, device_classes=("NVIDIA A100-80GB", "NVIDIA L4")
    )
    assert (
        GPUCompatibilityProfile.model_validate(compat.model_dump(mode="json")) == compat
    )
    assert (
        GPUCompatibilityProfile.model_validate_json(compat.model_dump_json()) == compat
    )

    for bad_compat in (
        {"device_count": True, "device_classes": ("NVIDIA L4",)},
        {"device_count": "1", "device_classes": ("NVIDIA L4",)},
        {"device_count": 0, "device_classes": ("NVIDIA L4",)},
        {"device_count": 1, "device_classes": ()},
        {"device_count": 1, "device_classes": ("   ",)},
        {"device_count": 1, "device_classes": (123,)},
        {"device_count": 2, "device_classes": ("NVIDIA L4", "NVIDIA A100-80GB")},
        {"device_count": 2, "device_classes": ("NVIDIA L4", "NVIDIA L4")},
        {"device_count": 1, "device_classes": ("NVIDIA A100-80GB", "NVIDIA L4")},
        {"device_count": 1, "device_classes": ("NVIDIA L4",), "extra": 1},
    ):
        with pytest.raises(ValueError):
            GPUCompatibilityProfile.model_validate(bad_compat)

    host = ObservedGPUHost(
        device_count=2,
        driver_version="570.133.20",
        device_models=("NVIDIA A100-SXM4-80GB", "NVIDIA L4"),
    )
    assert ObservedGPUHost.model_validate(host.model_dump(mode="json")) == host
    assert ObservedGPUHost.model_validate_json(host.model_dump_json()) == host

    for bad_host in (
        {**host.model_dump(), "device_count": True},
        {**host.model_dump(), "device_count": "2"},
        {**host.model_dump(), "driver_version": "   "},
        {**host.model_dump(), "device_models": ()},
        {**host.model_dump(), "device_models": ("NVIDIA L4", "NVIDIA A100-SXM4-80GB")},
        {**host.model_dump(), "device_models": ("NVIDIA L4", "NVIDIA L4")},
        {**host.model_dump(), "device_count": 1},
        {**host.model_dump(), "devices": [UUID_A]},
    ):
        with pytest.raises(ValueError):
            ObservedGPUHost.model_validate(bad_host)

    allocation = native_gpu.capture_native_gpu(2)
    assert allocation is not None
    mixed = allocation.model_copy(
        update={
            "driver": allocation.driver.model_copy(
                update={
                    "device_models": ("NVIDIA A100-SXM4-80GB", "NVIDIA A100 80GB PCIe")
                }
            )
        }
    )
    software = mixed.software_profile()
    assert isinstance(software, NativeGPUSoftware)
    assert mixed.compatibility_profile() == software.compatibility_profile()
    assert mixed.compatibility_profile() == GPUCompatibilityProfile(
        device_count=2, device_classes=("NVIDIA A100-80GB",)
    )
    assert mixed.observed_host() == software.observed_host()
    assert mixed.observed_host().device_models == (
        "NVIDIA A100 80GB PCIe",
        "NVIDIA A100-SXM4-80GB",
    )
    assert UUID_A not in mixed.compatibility_profile().model_dump_json()
    assert UUID_A not in mixed.observed_host().model_dump_json()
