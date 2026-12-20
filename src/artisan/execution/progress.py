"""Stdlib-only in-unit diagnostic progress contract and atomic writer.

This module intentionally uses only the Python standard library so worker
subprocesses, Python operations, and isolated adapters can emit bounded
diagnostic progress without pulling in framework or storage dependencies.
"""

from __future__ import annotations

import json
import logging
import math
import os
import re
import threading
import uuid
from collections.abc import Iterator, Mapping
from contextlib import contextmanager, suppress
from contextvars import ContextVar
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

_LOGGER = logging.getLogger(__name__)

PROGRESS_FILE_ENV = "ARTISAN_PROGRESS_FILE"
MAX_PROGRESS_BYTES = 4096
MAX_PHASE_CHARS = 64
MAX_MESSAGE_CHARS = 256
MAX_UNIT_CHARS = 32
MAX_METRICS_ENTRIES = 16
MAX_METRIC_KEY_CHARS = 64
MAX_METRIC_VALUE_CHARS = 256

_ALLOWED_KEYS = frozenset(
    {
        "schema_version",
        "sequence",
        "updated_at",
        "phase",
        "message",
        "current",
        "total",
        "unit",
        "metrics",
    }
)

_active_progress_path: ContextVar[Path | None] = ContextVar(
    "artisan_progress_file", default=None
)
_sequence_lock = threading.Lock()
_sequence_state = [0]


def active_progress_file() -> Path | None:
    """Return the active unit progress file path, or None when unset."""
    scoped = _active_progress_path.get()
    if scoped is not None:
        return scoped
    raw = os.environ.get(PROGRESS_FILE_ENV)
    if raw and "\0" not in raw:
        return Path(raw)
    return None


@contextmanager
def progress_file_scope(path: Path | str | None) -> Iterator[Path | None]:
    """Bind ``ARTISAN_PROGRESS_FILE`` for one unit execution scope."""
    if path is None:
        yield active_progress_file()
        return
    resolved = Path(path)
    previous_env = os.environ.get(PROGRESS_FILE_ENV)
    token = _active_progress_path.set(resolved)
    os.environ[PROGRESS_FILE_ENV] = str(resolved)
    try:
        yield resolved
    finally:
        _active_progress_path.reset(token)
        if previous_env is None:
            os.environ.pop(PROGRESS_FILE_ENV, None)
        else:
            os.environ[PROGRESS_FILE_ENV] = previous_env


def report_progress(
    phase: str,
    *,
    message: str | None = None,
    current: int | None = None,
    total: int | None = None,
    unit: str | None = None,
    metrics: Mapping[str, int | float | str | bool] | None = None,
) -> bool:
    """Atomically emit one bounded diagnostic progress snapshot.

    No-op when ``ARTISAN_PROGRESS_FILE`` is unset. Never raises so progress
    reporting cannot interfere with scientific execution.

    Args:
        phase: Short non-empty phase identifier (at most 64 characters).
        message: Optional human-readable status message (at most 256 characters).
        current: Optional non-negative progress counter.
        total: Optional non-negative target count.
        unit: Optional counter unit label (at most 32 characters).
        metrics: Optional flat mapping of at most 16 scalar values
            (``bool``, ``int``, finite ``float``, or ``str``).

    Returns:
        ``True`` if a bounded snapshot was written, ``False`` otherwise.
    """
    target = active_progress_file()
    if target is None:
        return False
    try:
        if not phase.strip():
            return False
        clean_phase = phase.strip()[:MAX_PHASE_CHARS]
        clean_message = (
            message[:MAX_MESSAGE_CHARS] if isinstance(message, str) else None
        )
        clean_unit = unit[:MAX_UNIT_CHARS] if isinstance(unit, str) else None
        clean_current = current if type(current) is int and current >= 0 else None
        clean_total = total if type(total) is int and total >= 0 else None
        clean_metrics: dict[str, int | float | str | bool] = {}
        if metrics is not None:
            for key, value in metrics.items():
                if len(clean_metrics) >= MAX_METRICS_ENTRIES:
                    break
                if not key or len(key) > MAX_METRIC_KEY_CHARS:
                    continue
                if isinstance(value, (bool, int)):
                    clean_metrics[key] = value
                elif isinstance(value, float):
                    if math.isfinite(value):
                        clean_metrics[key] = value
                elif isinstance(value, str):
                    clean_metrics[key] = value[:MAX_METRIC_VALUE_CHARS]

        seq = _next_sequence(target)
        payload: dict[str, Any] = {
            "schema_version": 1,
            "sequence": seq,
            "updated_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
            "phase": clean_phase,
            "message": clean_message,
            "current": clean_current,
            "total": clean_total,
            "unit": clean_unit,
            "metrics": clean_metrics,
        }
        encoded = json.dumps(
            payload, sort_keys=True, separators=(",", ":"), allow_nan=False
        ).encode("utf-8")
        if len(encoded) > MAX_PROGRESS_BYTES:
            payload["metrics"] = {}
            encoded = json.dumps(
                payload, sort_keys=True, separators=(",", ":"), allow_nan=False
            ).encode("utf-8")
            if len(encoded) > MAX_PROGRESS_BYTES:
                return False
        _atomic_write_bytes(target, encoded)
        return True
    except Exception:
        _LOGGER.debug("Ignoring diagnostic progress write error", exc_info=True)
        return False


def validate_progress_payload(
    raw: bytes,
    *,
    sensitive_values: tuple[str, ...] = (),
) -> dict[str, Any] | None:
    """Validate and redact raw UTF-8 progress bytes under strict size/type bounds.

    Returns a normalized dictionary matching schema version 1, or ``None`` if
    the payload is malformed, oversized, or contains non-finite numbers.
    """
    if not raw or len(raw) > MAX_PROGRESS_BYTES:
        return None
    try:
        text = raw.decode("utf-8")
        decoded = json.loads(text, parse_constant=_reject_non_finite_constant)
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
        return None
    if not isinstance(decoded, dict):
        return None
    if not set(decoded).issubset(_ALLOWED_KEYS):
        return None
    if type(decoded.get("schema_version")) is not int or decoded["schema_version"] != 1:
        return None

    sequence = decoded.get("sequence", 0)
    if type(sequence) is not int or sequence < 0:
        return None

    updated_at_raw = decoded.get("updated_at")
    if not isinstance(updated_at_raw, str) or not updated_at_raw:
        return None
    try:
        parsed_dt = datetime.fromisoformat(updated_at_raw)
    except ValueError:
        return None
    if parsed_dt.tzinfo is None:
        return None
    updated_at = parsed_dt.astimezone(UTC).isoformat().replace("+00:00", "Z")

    phase = decoded.get("phase")
    if not isinstance(phase, str) or not phase.strip() or len(phase) > MAX_PHASE_CHARS:
        return None
    phase = _redact_text(phase, sensitive_values)[:MAX_PHASE_CHARS]

    message = decoded.get("message")
    if message is not None:
        if not isinstance(message, str) or len(message) > MAX_MESSAGE_CHARS:
            return None
        message = _redact_text(message, sensitive_values)[:MAX_MESSAGE_CHARS]

    current = decoded.get("current")
    if current is not None and (type(current) is not int or current < 0):
        return None

    total = decoded.get("total")
    if total is not None and (type(total) is not int or total < 0):
        return None

    unit = decoded.get("unit")
    if unit is not None:
        if not isinstance(unit, str) or len(unit) > MAX_UNIT_CHARS:
            return None
        unit = _redact_text(unit, sensitive_values)[:MAX_UNIT_CHARS]

    raw_metrics = decoded.get("metrics")
    metrics: dict[str, int | float | str | bool] = {}
    if raw_metrics is not None:
        if not isinstance(raw_metrics, dict) or len(raw_metrics) > MAX_METRICS_ENTRIES:
            return None
        for key, value in raw_metrics.items():
            if not isinstance(key, str) or not key or len(key) > MAX_METRIC_KEY_CHARS:
                return None
            clean_key = _redact_text(key, sensitive_values)[:MAX_METRIC_KEY_CHARS]
            if isinstance(value, (bool, int)):
                metrics[clean_key] = value
            elif isinstance(value, float):
                if not math.isfinite(value):
                    return None
                metrics[clean_key] = value
            elif isinstance(value, str):
                if len(value) > MAX_METRIC_VALUE_CHARS:
                    return None
                metrics[clean_key] = _redact_text(value, sensitive_values)[
                    :MAX_METRIC_VALUE_CHARS
                ]
            else:
                return None

    normalized: dict[str, Any] = {
        "schema_version": 1,
        "sequence": sequence,
        "updated_at": updated_at,
        "phase": phase,
        "message": message,
        "current": current,
        "total": total,
        "unit": unit,
        "metrics": metrics,
    }
    try:
        encoded = json.dumps(
            normalized, sort_keys=True, separators=(",", ":"), allow_nan=False
        ).encode("utf-8")
    except (TypeError, ValueError):
        return None
    if len(encoded) > MAX_PROGRESS_BYTES:
        return None
    return normalized


def _reject_non_finite_constant(token: str) -> Any:
    msg = f"Non-finite JSON constant not allowed: {token}"
    raise ValueError(msg)


def _redact_text(text: str, sensitive_values: tuple[str, ...]) -> str:
    values = sorted(set(sensitive_values) - {""}, key=len, reverse=True)
    if not values:
        return text
    values = sorted({*values, "<redacted>"}, key=len, reverse=True)
    pattern = re.compile("|".join(re.escape(value) for value in values))
    clean = pattern.sub("<redacted>", text)
    return "<redacted>" if pattern.sub("<redacted>", clean) != clean else clean


def _next_sequence(target: Path) -> int:
    existing = 0
    with suppress(OSError, ValueError):
        if target.is_file() and target.stat().st_size <= MAX_PROGRESS_BYTES:
            data = json.loads(target.read_bytes().decode("utf-8"))
            if isinstance(data, dict) and type(data.get("sequence")) is int:
                existing = max(0, data["sequence"])
    with _sequence_lock:
        _sequence_state[0] = max(_sequence_state[0], existing) + 1
        return _sequence_state[0]


def _atomic_write_bytes(target: Path, data: bytes) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp_name = (
        f".progress-{os.getpid()}-{threading.get_ident()}-{uuid.uuid4().hex[:8]}.tmp"
    )
    tmp_path = target.parent / tmp_name
    try:
        with tmp_path.open("wb") as stream:
            stream.write(data)
            stream.flush()
        os.replace(tmp_path, target)
    except BaseException:
        with suppress(OSError):
            tmp_path.unlink()
        raise


__all__ = ["PROGRESS_FILE_ENV", "report_progress"]
