"""Prepared workers check SDK metadata without scanning installed SDK files."""

from __future__ import annotations

import sys
from pathlib import Path
from types import ModuleType

import pytest

from artisan.modal import runtime


def test_runtime_verification_uses_metadata_without_reading_installed_bytes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "pkg"
    origin = root / "modal/__init__.py"
    origin.parent.mkdir(parents=True)
    origin.write_text("qualified sdk")
    module = ModuleType("modal")
    module.__dict__.update(__version__="1.4.1", __file__=str(origin))
    monkeypatch.setitem(sys.modules, "modal", module)
    monkeypatch.setattr(runtime, "RUNTIME_ROOT", root)

    def forbidden(*_args: object, **_kwargs: object) -> None:
        pytest.fail("runtime verification read installed SDK bytes")

    monkeypatch.setattr(Path, "open", forbidden)
    expected = runtime.capture_modal_runtime()
    runtime.verify_modal_runtime(expected)
    module.__dict__["__version__"] = "different"
    with pytest.raises(ValueError, match="qualified SDK version and runtime mount"):
        runtime.capture_modal_runtime()
    module.__dict__["__version__"] = "1.4.1"
    module.__dict__["__file__"] = str(tmp_path / "shadow/modal/__init__.py")
    with pytest.raises(ValueError, match="qualified SDK version and runtime mount"):
        runtime.capture_modal_runtime()


def test_function_identity_requires_active_exact_image_resources_and_one_input(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace

    from modal._runtime.container_io_manager import _ContainerIOManager
    from pydantic import ValidationError

    monkeypatch.setattr(_ContainerIOManager, "_singleton", None)
    with pytest.raises(ValueError, match="active SDK worker"):
        runtime.capture_modal_function()
    definition = SimpleNamespace(
        image_id="im-qualified",
        resources=SimpleNamespace(
            milli_cpu=1000,
            memory_mb=1024,
            gpu_config=SimpleNamespace(count=0, gpu_type=""),
        ),
        max_concurrent_inputs=0,
        timeout_secs=60,
        volume_mounts=(),
    )
    monkeypatch.setattr(
        _ContainerIOManager, "_singleton", SimpleNamespace(function_def=definition)
    )
    expected = runtime.capture_modal_function()
    runtime.verify_modal_function(expected)
    definition.image_id = "im-different"
    with pytest.raises(ValueError, match="admitted image/resources") as caught_image:
        runtime.verify_modal_function(expected)
    assert "image_id('im-qualified'->'im-different')" in str(caught_image.value)
    definition.image_id = expected.image_id
    definition.resources.milli_cpu = 2000
    with pytest.raises(ValueError, match="admitted image/resources") as caught_cpu:
        runtime.verify_modal_function(expected)
    assert "milli_cpu(1000->2000)" in str(caught_cpu.value)
    definition.resources.milli_cpu = expected.milli_cpu
    definition.max_concurrent_inputs = 2
    with pytest.raises(ValidationError, match="max_inputs"):
        runtime.capture_modal_function()


def test_verify_modal_function_accepts_unknown_server_gpu_type_and_reports_bounded_diff(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace

    from modal._runtime.container_io_manager import _ContainerIOManager

    from artisan.modal.bindings import (
        ModalFunctionRuntime,
        ModalFunctionRuntimeWithVolumes,
    )
    from artisan.modal.volumes import ModalVolumeMount

    definition = SimpleNamespace(
        image_id="im-qualified",
        resources=SimpleNamespace(
            milli_cpu=1000,
            memory_mb=1024,
            gpu_config=SimpleNamespace(count=1, gpu_type="A100-40GB"),
        ),
        max_concurrent_inputs=1,
        timeout_secs=60,
        volume_mounts=(),
    )
    monkeypatch.setattr(
        _ContainerIOManager, "_singleton", SimpleNamespace(function_def=definition)
    )
    captured = runtime.capture_modal_function()
    assert captured.gpu_type == "A100-40GB"

    # Server-reported unknown/future GPU strings still capture cleanly and surface
    # as diagnostic verification mismatches instead of Pydantic validation errors.
    definition.resources.gpu_config.gpu_type = "FUTURE-GPU"
    assert runtime.capture_modal_function().gpu_type == "FUTURE-GPU"

    definition.resources.gpu_config.gpu_type = "A100-40GB"
    expected_alias = ModalFunctionRuntime(
        image_id="im-qualified",
        milli_cpu=1000,
        memory_mb=1024,
        gpu_count=1,
        gpu_type="A100",
        max_inputs=1,
        timeout_seconds=60,
    )
    with pytest.raises(ValueError, match="admitted image/resources") as caught_gpu:
        runtime.verify_modal_function(expected_alias)
    gpu_message = str(caught_gpu.value)
    assert "gpu_type('A100'->'A100-40GB')" in gpu_message
    assert "milli_cpu" not in gpu_message

    # Multiple scalar differences plus volume count mismatch preserve scalar order
    # before volumes(...) across ModalFunctionRuntimeWithVolumes vs base runtime.
    mount = ModalVolumeMount(
        volume_id="vo-selected",
        mount_path=Path("/mnt/artisan-external/references"),
    )
    expected_mounted = ModalFunctionRuntimeWithVolumes(
        image_id="im-expected",
        milli_cpu=2000,
        memory_mb=2048,
        gpu_count=2,
        gpu_type="A100-80GB",
        max_inputs=1,
        timeout_seconds=120,
        volumes=(mount,),
    )
    with pytest.raises(ValueError, match="volume mounts") as caught_multi:
        runtime.verify_modal_function(expected_mounted)
    multi_message = str(caught_multi.value)
    tokens = [
        "image_id('im-expected'->'im-qualified')",
        "milli_cpu(2000->1000)",
        "memory_mb(2048->1024)",
        "gpu_count(2->1)",
        "gpu_type('A100-80GB'->'A100-40GB')",
        "timeout_seconds(120->60)",
        "volumes(1->0)",
    ]
    positions = [multi_message.index(token) for token in tokens]
    assert positions == sorted(positions)
    assert len(multi_message) <= 512

    # Same volume count with different volume IDs reports volume summaries.
    definition.image_id = "im-expected"
    definition.resources.milli_cpu = 2000
    definition.resources.memory_mb = 2048
    definition.resources.gpu_config = SimpleNamespace(count=2, gpu_type="A100-80GB")
    definition.timeout_secs = 120
    definition.volume_mounts = (
        SimpleNamespace(
            volume_id="vo-substitute",
            mount_path="/mnt/artisan-external/references",
            read_only=True,
            allow_background_commits=True,
        ),
    )
    with pytest.raises(ValueError, match="volume mounts") as caught_vol:
        runtime.verify_modal_function(expected_mounted)
    assert "vo-selected" in str(caught_vol.value)
    assert "vo-substitute" in str(caught_vol.value)

    # Very long diffs are truncated to 512 characters with an ellipsis suffix.
    definition.volume_mounts = ()
    definition.resources.gpu_config = SimpleNamespace(count=1, gpu_type="X" * 600)
    with pytest.raises(ValueError, match="admitted image/resources") as caught_long:
        runtime.verify_modal_function(expected_alias)
    long_message = str(caught_long.value)
    assert len(long_message) == 512
    assert long_message.endswith("...")


def test_try_capture_modal_task_id_requires_verified_runtime_and_valid_pattern(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace

    from modal._runtime.container_io_manager import _ContainerIOManager

    from artisan.modal.bindings import ModalRuntimePayload

    expected = ModalRuntimePayload(sdk_version="1.4.1")

    # Outside an active Modal worker singleton returns None without verifying runtime
    monkeypatch.setattr(_ContainerIOManager, "_singleton", None)
    assert runtime.try_capture_modal_task_id(expected) is None

    # Active singleton with unverified runtime returns None
    monkeypatch.setattr(
        _ContainerIOManager,
        "_singleton",
        SimpleNamespace(task_id="ta-01ABC123XYZ"),
    )
    monkeypatch.setattr(
        runtime,
        "verify_modal_runtime",
        lambda _exp: (_ for _ in ()).throw(ValueError("unverified")),
    )
    assert runtime.try_capture_modal_task_id(expected) is None

    # Active singleton with verified runtime returns valid task_id
    monkeypatch.setattr(runtime, "verify_modal_runtime", lambda _exp: None)
    assert runtime.try_capture_modal_task_id(expected) == "ta-01ABC123XYZ"

    # Missing, empty, non-string, malformed, or overly long task_id returns None
    for invalid in (None, "", 12345, "fc-01ABC123", "ta-bad_id!", "ta-" + "a" * 126):
        monkeypatch.setattr(
            _ContainerIOManager,
            "_singleton",
            SimpleNamespace(task_id=invalid),
        )
        assert runtime.try_capture_modal_task_id(expected) is None
