"""Modal SDK compatibility, container image, and task identity checks."""

from __future__ import annotations

import os
import re

from packaging.specifiers import SpecifierSet
from packaging.version import InvalidVersion, Version

from artisan.modal.bindings import ModalRuntimePayload

MODAL_SDK_SPEC = ">=1.3,<2"
MODAL_SDK_SPECIFIER = SpecifierSet(MODAL_SDK_SPEC)
_TASK_ID_PATTERN = re.compile(r"^ta-[A-Za-z0-9]+$")


def validate_modal_sdk_version(raw_version: object) -> str:
    """Validate that a Modal SDK version string satisfies ``>=1.3,<2``."""
    if not isinstance(raw_version, str) or not raw_version:
        message = f"Modal SDK version must satisfy {MODAL_SDK_SPEC}"
        raise ValueError(message)
    try:
        parsed = Version(raw_version)
    except InvalidVersion as error:
        message = (
            f"Invalid Modal SDK version {raw_version!r}; requires {MODAL_SDK_SPEC}"
        )
        raise ValueError(message) from error
    if not MODAL_SDK_SPECIFIER.contains(parsed):
        message = (
            f"Modal SDK version {raw_version!r} is unsupported; "
            f"requires {MODAL_SDK_SPEC}"
        )
        raise ValueError(message)
    return raw_version


def capture_modal_runtime() -> ModalRuntimePayload:
    """Read the installed Modal SDK version and check it satisfies ``>=1.3,<2``."""
    import modal

    return ModalRuntimePayload(
        sdk_version=validate_modal_sdk_version(getattr(modal, "__version__", None))
    )


def verify_modal_runtime(expected: ModalRuntimePayload) -> None:
    """Require both prepared metadata and active SDK to satisfy ``>=1.3,<2``."""
    validate_modal_sdk_version(expected.sdk_version)
    capture_modal_runtime()


def verify_modal_image_id(expected_image_id: str) -> None:
    """Verify the container's ``MODAL_IMAGE_ID`` matches the admitted image ID."""
    actual = os.environ.get("MODAL_IMAGE_ID")
    if actual != expected_image_id:
        message = (
            f"Modal container image {actual!r} differs from admitted image "
            f"{expected_image_id!r}"
        )
        raise ValueError(message)


def try_capture_modal_task_id() -> str | None:
    """Read the active worker task ID from ``MODAL_TASK_ID``, or return None.

    Returns None outside an active Modal container or when the reported task ID
    is missing or malformed so diagnostic capture never disrupts a unit.
    """
    raw = os.environ.get("MODAL_TASK_ID")
    if (
        isinstance(raw, str)
        and len(raw) <= 128
        and _TASK_ID_PATTERN.fullmatch(raw) is not None
    ):
        return raw
    return None


def is_modal_input_cancellation(error: BaseException) -> bool:
    """Return True only for Modal's cooperative ``InputCancellation`` signal.

    Never matches ``KeyboardInterrupt`` (which Modal uses for preemption so the
    server restarts the input on a fresh container) or arbitrary ``BaseException``
    subclasses.
    """
    if isinstance(error, Exception):
        return False
    try:
        from modal.exception import InputCancellation
    except ImportError:
        return False
    return isinstance(error, InputCancellation)
