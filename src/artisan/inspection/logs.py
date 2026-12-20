"""Failure-log tail tool for failed step executions.

Only failed executions have discoverable log paths — ``inspect_failures``
emits a relative fragment under ``<runs_dir>/logs/failures/``. This tool
tails the newest source execution starts for a named step, with execution-ID
ties broken deterministically. It does not expose success-step logs.
Workers publish failure logs through the configured filesystem. This tool
reads only local files under the parent of ``delta_root``; it does not download
cloud logs.
"""

from __future__ import annotations

import logging
import os
from typing import Any

from pydantic import StrictInt

from artisan.inspection._boundary import validate_int_range
from artisan.inspection._evidence import MAX_PAYLOAD_BYTES, encode_json
from artisan.schemas.execution.storage_config import StorageConfig

MAX_TAIL_LINES = 1_000

MAX_LOG_BYTES = 256 * 1024

MAX_LOG_FILES = 100

logger = logging.getLogger(__name__)


def logs_payload(
    root: str,
    pipeline_run_id: str,
    step_name: str | None = None,
    tail_lines: int = 200,
    *,
    step_number: int | None = None,
    step_run_id: str | None = None,
    files_root: str | None = None,
    storage: StorageConfig | None = None,
) -> dict[str, Any]:
    """Read bounded failure-log excerpts within the configured log root."""
    from artisan.storage.io.retained_store import open_configured_store
    from artisan.visualization.retained_inspect import retained_step_failures

    validate_int_range(
        tail_lines,
        field="tail_lines",
        minimum=1,
        maximum=MAX_TAIL_LINES,
    )
    attempt_info: dict[str, Any] = {}
    failures = retained_step_failures(
        open_configured_store(root, files_root=files_root, storage=storage),
        pipeline_run_id=pipeline_run_id,
        step_name=step_name,
        step_number=step_number,
        step_run_id=step_run_id,
        out_attempt=attempt_info,
    )
    logs_root = os.path.join(os.path.dirname(root.rstrip("/")), "logs", "failures")
    paths: list[str] = []
    for row in failures.iter_rows(named=True):
        if row["log"] is None:
            continue
        path = _contained_log_path(logs_root, row["log"])
        if os.path.exists(path):
            paths.append(path)

    header = {
        "step_name": attempt_info.get("step_name", step_name),
        "step_number": attempt_info.get("step_number", step_number),
        "step_run_id": attempt_info.get("step_run_id", step_run_id),
    }
    return _tail_logs(paths, tail_lines, header=header)


def _contained_log_path(logs_root: str, relative_path: str) -> str:
    """Resolve a persisted log reference without allowing path traversal."""
    resolved_root = os.path.realpath(logs_root)
    resolved_path = os.path.realpath(os.path.join(resolved_root, relative_path))
    if os.path.commonpath([resolved_root, resolved_path]) != resolved_root:
        logger.warning("Ignoring failure-log path outside the configured log root")
        return ""
    return resolved_path


def _excerpt(
    lines: list[str],
    reasons: set[str],
    partial: bool,
    *,
    header: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Build the complete excerpt envelope before measuring its encoded bytes."""
    return {
        "projection_version": "1",
        "follow_up": None,
        **(header or {}),
        "lines": lines,
        "truncated": bool(reasons),
        "truncation_reasons": sorted(reasons),
        "partial_first_line": partial,
    }


def _tail_logs(
    paths: list[str],
    tail_lines: StrictInt,
    *,
    header: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Tail newest files within source-read, line and serialized-response bounds."""
    selected = paths[-MAX_LOG_FILES:]
    chunks: list[bytes] = []
    remaining, line_breaks = MAX_LOG_BYTES, 0
    reasons = {"files"} if len(selected) < len(paths) else set()
    partial = False
    for path in reversed(selected):
        if remaining == 0 or line_breaks >= tail_lines:
            reasons.add("bytes" if remaining == 0 else "lines")
            break
        data, read_count, source_cut, partial = _tail_bytes(path, remaining)
        chunks.append(data)
        remaining -= read_count
        line_breaks += data.count(b"\n")
        if source_cut:
            reasons.add("bytes")
    combined = b"\n".join(reversed(chunks))
    if len(combined) > MAX_LOG_BYTES:
        start = len(combined) - MAX_LOG_BYTES
        partial = combined[start - 1 : start] != b"\n"
        combined = combined[start:]
        reasons.add("bytes")
    lines = combined.decode("utf-8", errors="replace").splitlines()
    if len(lines) > tail_lines:
        lines = lines[-tail_lines:]
        partial = False
        reasons.add("lines")
    return fit_text_excerpt(lines, reasons, partial, header=header)


def fit_text_excerpt(
    lines: list[str],
    reasons: set[str],
    partial: bool,
    *,
    header: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Drop oldest whole lines, then shorten only an indivisible final line."""
    while (
        len(lines) > 1
        and len(encode_json(_excerpt(lines, reasons, partial, header=header)))
        > MAX_PAYLOAD_BYTES
    ):
        lines = lines[1:]
        partial = False
        reasons.add("bytes")
    if (
        lines
        and len(encode_json(_excerpt(lines, reasons, partial, header=header)))
        > MAX_PAYLOAD_BYTES
    ):
        reasons.add("bytes")
        partial = True
        line = lines[0]
        low, high = 0, len(line)
        while low < high:
            middle = (low + high) // 2
            if (
                len(
                    encode_json(
                        _excerpt([line[middle:]], reasons, partial, header=header)
                    )
                )
                <= MAX_PAYLOAD_BYTES
            ):
                high = middle
            else:
                low = middle + 1
        lines = [line[low:]]
    return _excerpt(lines, reasons, partial, header=header)


def tail_text_string(
    text: str,
    tail_lines: int,
    *,
    header: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Tail an in-memory text string within byte, line, and payload limits."""
    raw = text.encode("utf-8")
    reasons: set[str] = set()
    partial = False
    if len(raw) > MAX_LOG_BYTES:
        start = len(raw) - MAX_LOG_BYTES
        partial = raw[start - 1 : start] != b"\n"
        raw = raw[start:]
        reasons.add("bytes")
    lines = raw.decode("utf-8", errors="replace").splitlines()
    if len(lines) > tail_lines:
        lines = lines[-tail_lines:]
        partial = False
        reasons.add("lines")
    return fit_text_excerpt(lines, reasons, partial, header=header)


def _tail_bytes(path: str, byte_limit: StrictInt) -> tuple[bytes, int, bool, bool]:
    """Read within the source budget, retaining one byte to prove a line boundary."""
    with open(path, "rb") as handle:
        handle.seek(0, os.SEEK_END)
        size = handle.tell()
        start = max(0, size - byte_limit)
        handle.seek(start)
        data = handle.read(byte_limit)
    if start == 0:
        return data, len(data), False, False
    # The first read byte is the predecessor of the returned excerpt; it is
    # included in the source-read budget instead of doing an uncounted peek.
    return data[1:], len(data), True, data[:1] != b"\n"
