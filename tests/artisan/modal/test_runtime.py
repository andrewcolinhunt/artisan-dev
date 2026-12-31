"""Modal SDK version range, container image ID, and task ID runtime checks."""

from __future__ import annotations

import os
import sys
from pathlib import Path
from types import ModuleType

import pytest

from artisan.modal import preparation, runtime
from artisan.modal.bindings import ModalRuntimePayload


def test_runtime_verification_accepts_supported_sdk_range_without_pkg_path_check(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    origin = tmp_path / "custom-site-packages/modal/__init__.py"
    origin.parent.mkdir(parents=True)
    origin.write_text("modal sdk")
    module = ModuleType("modal")
    module.__dict__.update(__version__="1.4.1", __file__=str(origin))
    monkeypatch.setitem(sys.modules, "modal", module)

    def forbidden(*_args: object, **_kwargs: object) -> None:
        pytest.fail("runtime verification read installed SDK bytes")

    monkeypatch.setattr(Path, "open", forbidden)
    expected = runtime.capture_modal_runtime()
    assert expected == ModalRuntimePayload(sdk_version="1.4.1")
    runtime.verify_modal_runtime(expected)

    # Newer 1.x and floor 1.3.0 versions are both accepted against a 1.4.1 binding.
    for supported in ("1.3.0", "1.4.1", "1.6.3"):
        module.__dict__["__version__"] = supported
        assert runtime.capture_modal_runtime() == ModalRuntimePayload(
            sdk_version=supported
        )
        runtime.verify_modal_runtime(expected)
        preparation._require_sdk()

    # Unsupported or malformed SDK versions are rejected.
    for unsupported in ("1.2.9", "2.0.0", "2.0.0a1", "different", ""):
        module.__dict__["__version__"] = unsupported
        with pytest.raises(ValueError, match=">=1.3,<2"):
            runtime.capture_modal_runtime()
        with pytest.raises(ValueError, match=">=1.3,<2"):
            runtime.verify_modal_runtime(expected)


def test_prepare_require_sdk_does_not_pin_or_mutate_image_builder_version(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module = ModuleType("modal")
    module.__dict__["__version__"] = "1.6.3"
    monkeypatch.setitem(sys.modules, "modal", module)
    monkeypatch.delenv("MODAL_IMAGE_BUILDER_VERSION", raising=False)
    preparation._require_sdk()
    assert "MODAL_IMAGE_BUILDER_VERSION" not in os.environ

    monkeypatch.setenv("MODAL_IMAGE_BUILDER_VERSION", "2026.01")
    preparation._require_sdk()
    assert os.environ["MODAL_IMAGE_BUILDER_VERSION"] == "2026.01"


def test_verify_modal_image_id_checks_container_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("MODAL_IMAGE_ID", raising=False)
    with pytest.raises(ValueError, match="admitted image"):
        runtime.verify_modal_image_id("im-expected123")

    monkeypatch.setenv("MODAL_IMAGE_ID", "im-other456")
    with pytest.raises(ValueError, match="im-other456"):
        runtime.verify_modal_image_id("im-expected123")

    monkeypatch.setenv("MODAL_IMAGE_ID", "im-expected123")
    runtime.verify_modal_image_id("im-expected123")


def test_try_capture_modal_task_id_reads_env_and_validates_pattern(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("MODAL_TASK_ID", raising=False)
    assert runtime.try_capture_modal_task_id() is None

    monkeypatch.setenv("MODAL_TASK_ID", "ta-01ABC123XYZ")
    assert runtime.try_capture_modal_task_id() == "ta-01ABC123XYZ"

    for invalid in ("", "fc-01ABC123", "ta-bad_id!", "ta-" + "a" * 126):
        monkeypatch.setenv("MODAL_TASK_ID", invalid)
        assert runtime.try_capture_modal_task_id() is None


def test_private_sdk_function_introspection_is_removed() -> None:
    assert not hasattr(runtime, "capture_modal_function")
    assert not hasattr(runtime, "verify_modal_function")
    assert not hasattr(runtime, "RUNTIME_ROOT")
