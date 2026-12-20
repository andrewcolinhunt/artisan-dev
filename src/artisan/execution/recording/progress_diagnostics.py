"""Controller-side diagnostic progress mirror under ``_artisan/diagnostics/progress/``."""

from __future__ import annotations

import logging
import os
import posixpath
import re
import uuid
from collections.abc import Collection
from contextlib import suppress
from datetime import UTC, datetime

from fsspec import AbstractFileSystem
from fsspec.implementations.local import LocalFileSystem

from artisan.execution.progress import MAX_PROGRESS_BYTES, validate_progress_payload
from artisan.schemas.execution.progress import ActiveUnitProgress, UnitProgress
from artisan.utils.hashing import canonical_json_bytes
from artisan.utils.path import uri_join

_LOGGER = logging.getLogger(__name__)
_UNIT_FILE_PATTERN = re.compile(r"^unit-(\d+)\.json$")
MAX_ACTIVE_PROGRESS_PER_STEP = 5


def progress_directory(delta_root: str, step_run_id: str) -> str:
    """Return the controller diagnostic directory for one step attempt's progress."""
    return uri_join(delta_root, "_artisan", "diagnostics", "progress", step_run_id)


def progress_path(delta_root: str, step_run_id: str, unit_index: int) -> str:
    """Return the controller diagnostic file path for one unit's progress."""
    return uri_join(
        progress_directory(delta_root, step_run_id), f"unit-{unit_index}.json"
    )


def parse_progress_bytes(
    raw: bytes, *, sensitive_values: tuple[str, ...] = ()
) -> UnitProgress | None:
    """Validate and redact raw worker progress bytes into a ``UnitProgress`` model."""
    normalized = validate_progress_payload(raw, sensitive_values=sensitive_values)
    if normalized is None:
        return None
    try:
        return UnitProgress.model_validate(normalized)
    except ValueError:
        return None


def write_unit_progress(
    delta_root: str,
    step_run_id: str,
    unit_index: int,
    payload: bytes | UnitProgress,
    *,
    fs: AbstractFileSystem,
    sensitive_values: tuple[str, ...] = (),
) -> UnitProgress | None:
    """Validate, redact, and atomically mirror one unit's diagnostic progress.

    Malformed, oversized, or unwriteable payloads are ignored without raising,
    leaving any previously written valid snapshot intact.
    """
    if isinstance(payload, UnitProgress):
        raw = canonical_json_bytes(payload.model_dump(mode="json"))
        snapshot = parse_progress_bytes(raw, sensitive_values=sensitive_values)
    else:
        snapshot = parse_progress_bytes(payload, sensitive_values=sensitive_values)
    if snapshot is None:
        _LOGGER.debug(
            "Ignoring malformed or oversized progress payload for %s unit %d",
            step_run_id,
            unit_index,
        )
        return None
    encoded = canonical_json_bytes(snapshot.model_dump(mode="json"))
    if len(encoded) > MAX_PROGRESS_BYTES:
        return None
    target = progress_path(delta_root, step_run_id, unit_index)
    try:
        _atomic_write_fs(fs, target, encoded)
    except Exception:
        _LOGGER.debug(
            "Failed to mirror diagnostic progress for %s unit %d",
            step_run_id,
            unit_index,
            exc_info=True,
        )
    return snapshot


def read_unit_progress(
    delta_root: str,
    step_run_id: str,
    unit_index: int,
    *,
    fs: AbstractFileSystem,
    now: datetime | None = None,
) -> ActiveUnitProgress | None:
    """Read one unit's diagnostic progress snapshot if valid and present."""
    path = progress_path(delta_root, step_run_id, unit_index)
    return _read_progress_file(fs, path, unit_index, now=now)


def read_step_progress(
    delta_root: str,
    step_run_id: str,
    *,
    fs: AbstractFileSystem,
    now: datetime | None = None,
    unsettled_unit_indices: Collection[int] | None = None,
    limit: int = MAX_ACTIVE_PROGRESS_PER_STEP,
) -> tuple[list[ActiveUnitProgress], int]:
    """Read bounded active-unit diagnostic snapshots for one step attempt.

    Never fails on missing or corrupt diagnostic files.
    """
    directory = progress_directory(delta_root, step_run_id)
    try:
        if not fs.exists(directory):
            return [], 0
        pattern = uri_join(directory, "unit-*.json")
        paths = sorted(fs.glob(pattern))
    except Exception:
        _LOGGER.debug(
            "Diagnostic progress directory unreadable for %s",
            step_run_id,
            exc_info=True,
        )
        return [], 0

    reference = datetime.now(UTC) if now is None else now
    allowed = (
        frozenset(unsettled_unit_indices)
        if unsettled_unit_indices is not None
        else None
    )
    entries: list[ActiveUnitProgress] = []
    for path in paths:
        match = _UNIT_FILE_PATTERN.fullmatch(posixpath.basename(path))
        if match is None:
            continue
        unit_index = int(match.group(1))
        if allowed is not None and unit_index not in allowed:
            continue
        item = _read_progress_file(fs, path, unit_index, now=reference)
        if item is not None:
            entries.append(item)
    entries.sort(key=lambda item: item.unit_index)
    if limit >= 0 and len(entries) > limit:
        return entries[:limit], len(entries) - limit
    return entries, 0


def _read_progress_file(
    fs: AbstractFileSystem,
    path: str,
    unit_index: int,
    *,
    now: datetime | None = None,
) -> ActiveUnitProgress | None:
    try:
        if not fs.exists(path):
            return None
        with fs.open(path, "rb", cache_type="none") as stream:
            raw = stream.read(MAX_PROGRESS_BYTES + 1)
    except Exception:
        _LOGGER.debug("Diagnostic progress read error at %s", path, exc_info=True)
        return None
    snapshot = parse_progress_bytes(raw)
    if snapshot is None:
        return None
    return snapshot.to_active(unit_index, now=now)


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
