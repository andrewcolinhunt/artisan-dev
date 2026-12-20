"""Atomic persistence and best-effort reading of diagnostic dispatch receipts."""

from __future__ import annotations

import logging
import os
import posixpath
import re
import uuid
from contextlib import suppress

from fsspec import AbstractFileSystem
from fsspec.implementations.local import LocalFileSystem

from artisan.schemas.execution.dispatch_receipt import (
    MAX_DISPATCH_RECEIPT_BYTES,
    DispatchReceipt,
)
from artisan.utils.hashing import canonical_json_bytes
from artisan.utils.path import uri_join

_LOGGER = logging.getLogger(__name__)
_UNIT_FILE_PATTERN = re.compile(r"^unit-(\d+)\.json$")


def dispatch_directory(delta_root: str, step_run_id: str) -> str:
    """Return the diagnostic dispatch receipt directory for one step attempt."""
    return uri_join(delta_root, "_artisan", "diagnostics", "dispatch", step_run_id)


def dispatch_receipt_path(delta_root: str, step_run_id: str, unit_index: int) -> str:
    """Return the diagnostic dispatch receipt path for one unit."""
    return uri_join(
        dispatch_directory(delta_root, step_run_id), f"unit-{unit_index}.json"
    )


def write_dispatch_receipt(
    receipt: DispatchReceipt,
    *,
    delta_root: str,
    fs: AbstractFileSystem,
) -> None:
    """Atomically write one bounded dispatch receipt under ``_artisan/diagnostics/dispatch/``."""
    validated = DispatchReceipt.model_validate(receipt)
    encoded = canonical_json_bytes(validated.model_dump(mode="json"))
    if len(encoded) > MAX_DISPATCH_RECEIPT_BYTES:
        msg = "Dispatch receipt exceeds the 16 KiB diagnostic byte limit"
        raise ValueError(msg)
    target = dispatch_receipt_path(
        delta_root, validated.step_run_id, validated.unit_index
    )
    _atomic_write_fs(fs, target, encoded)


def read_step_dispatch_receipts(
    delta_root: str,
    step_run_id: str,
    *,
    fs: AbstractFileSystem,
) -> list[DispatchReceipt]:
    """Read all valid dispatch receipts for one step attempt, sorted by unit_index."""
    directory = dispatch_directory(delta_root, step_run_id)
    try:
        if not fs.exists(directory):
            return []
        paths = sorted(fs.glob(uri_join(directory, "unit-*.json")))
    except Exception:
        _LOGGER.debug(
            "Dispatch receipt directory unreadable for %s",
            step_run_id,
            exc_info=True,
        )
        return []
    receipts: list[DispatchReceipt] = []
    for path in paths:
        match = _UNIT_FILE_PATTERN.fullmatch(posixpath.basename(path))
        if match is None:
            continue
        receipt = _read_receipt_file(fs, path)
        if (
            receipt is not None
            and receipt.step_run_id == step_run_id
            and receipt.unit_index == int(match.group(1))
        ):
            receipts.append(receipt)
    receipts.sort(key=lambda item: item.unit_index)
    return receipts


def read_all_dispatch_receipts(
    delta_root: str,
    *,
    fs: AbstractFileSystem,
    pipeline_run_id: str | None = None,
    step_run_id: str | None = None,
) -> list[DispatchReceipt]:
    """Read valid dispatch receipts matching optional run/step filters."""
    if step_run_id is not None:
        receipts = read_step_dispatch_receipts(delta_root, step_run_id, fs=fs)
        if pipeline_run_id is not None:
            receipts = [r for r in receipts if r.pipeline_run_id == pipeline_run_id]
        return receipts
    root = uri_join(delta_root, "_artisan", "diagnostics", "dispatch")
    try:
        if not fs.exists(root):
            return []
        paths = sorted(fs.glob(uri_join(root, "*", "unit-*.json")))
    except Exception:
        _LOGGER.debug("Dispatch diagnostics root unreadable at %s", root, exc_info=True)
        return []
    receipts = []
    for path in paths:
        match = _UNIT_FILE_PATTERN.fullmatch(posixpath.basename(path))
        if match is None:
            continue
        parent_step = posixpath.basename(posixpath.dirname(path))
        receipt = _read_receipt_file(fs, path)
        if (
            receipt is None
            or receipt.step_run_id != parent_step
            or receipt.unit_index != int(match.group(1))
        ):
            continue
        if pipeline_run_id is not None and receipt.pipeline_run_id != pipeline_run_id:
            continue
        receipts.append(receipt)
    receipts.sort(
        key=lambda item: (item.step_number, item.step_run_id, item.unit_index)
    )
    return receipts


def _read_receipt_file(fs: AbstractFileSystem, path: str) -> DispatchReceipt | None:
    try:
        if not fs.exists(path):
            return None
        with fs.open(path, "rb", cache_type="none") as stream:
            raw = stream.read(MAX_DISPATCH_RECEIPT_BYTES + 1)
    except Exception:
        _LOGGER.debug("Failed to read dispatch receipt %s", path, exc_info=True)
        return None
    if not raw or len(raw) > MAX_DISPATCH_RECEIPT_BYTES:
        return None
    try:
        return DispatchReceipt.model_validate_json(raw)
    except ValueError:
        _LOGGER.debug("Ignoring malformed dispatch receipt %s", path, exc_info=True)
        return None


def _atomic_write_fs(fs: AbstractFileSystem, path: str, data: bytes) -> None:
    parent = posixpath.dirname(path)
    fs.makedirs(parent, exist_ok=True)
    if isinstance(fs, LocalFileSystem):
        local = str(fs._strip_protocol(path))
        tmp = f"{local}.tmp-{uuid.uuid4().hex}"
        try:
            with open(tmp, "wb") as stream:
                stream.write(data)
                stream.flush()
            os.replace(tmp, local)
        except BaseException:
            with suppress(OSError):
                os.unlink(tmp)
            raise
        return
    with fs.open(path, "wb") as stream:
        stream.write(data)
