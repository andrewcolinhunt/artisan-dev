"""Bounded per-execution diagnostics, recorded commands, tool output, and worker logs."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import StrictInt

from artisan.errors import StoreIntegrityError
from artisan.inspection._boundary import invalid_input, validate_int_range
from artisan.inspection._evidence import ensure_fits
from artisan.inspection._pagination import paginate, reject_cursor
from artisan.inspection.logs import MAX_TAIL_LINES, tail_text_string
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.storage.core.execution_source import (
    CuratorExecutionSource,
    read_execution_source,
)
from artisan.storage.io.retained_store import open_configured_store
from artisan.utils.log_paths import worker_log_path
from artisan.visualization.retained_inspect import (
    _execution_commands,
    _scientific_diagnostics,
)


def execution_diagnostics_payload(
    root: str,
    *,
    execution_run_id: str,
    view: str = "summary",
    invocation_id: str | None = None,
    tail_lines: StrictInt = 200,
    limit: StrictInt = 50,
    cursor: str | None = None,
    files_root: str | None = None,
    storage: StorageConfig | None = None,
) -> dict[str, Any]:
    """Read bounded DeliveryDiagnostics, commands, tool_output, or worker_log."""
    try:
        log_path = worker_log_path(root, execution_run_id)
    except ValueError as exc:
        invalid_input("execution_run_id", str(exc))

    committer = open_configured_store(root, files_root=files_root, storage=storage)
    source = read_execution_source(committer, execution_run_id)
    has_external_worker_log = committer.fs.exists(log_path)

    if view == "worker_log":
        reject_cursor(cursor)
        validate_int_range(
            tail_lines, field="tail_lines", minimum=1, maximum=MAX_TAIL_LINES
        )
        worker_text: str | None = None
        if has_external_worker_log:
            with committer.fs.open(log_path, "rb") as stream:
                worker_text = bytes(stream.read()).decode("utf-8", errors="replace")
        elif isinstance(source, CuratorExecutionSource):
            raw_log = source.execution_record["worker_log"]
            if raw_log is not None and not isinstance(raw_log, str):
                msg = "Worker log evidence is malformed"
                raise StoreIntegrityError(msg)
            worker_text = raw_log
        elif source is None:
            invalid_input(
                "execution_run_id",
                "Execution not found; discover IDs via get_run_timings(view='executions') or diagnose_run(view='failures').",
            )
        diag_status = "complete" if worker_text is not None else "unavailable"
        return tail_text_string(
            worker_text or "",
            tail_lines,
            header={
                "view": "worker_log",
                "execution_run_id": execution_run_id,
                "diagnostics_status": diag_status,
                "invocation_id": None,
                "available": worker_text is not None,
            },
        )

    if source is None:
        invalid_input(
            "execution_run_id",
            "Completed execution not found; discover IDs via get_run_timings(view='executions') or diagnose_run(view='failures').",
        )

    diagnostic = (
        None
        if isinstance(source, CuratorExecutionSource)
        else _scientific_diagnostics(committer, source)
    )

    if view == "summary":
        reject_cursor(cursor)
        if isinstance(source, CuratorExecutionSource):
            record = source.execution_record
            start, end = record["timestamp_start"], record["timestamp_end"]
            duration = (
                (end - start).total_seconds()
                if isinstance(start, datetime) and isinstance(end, datetime)
                else None
            )
            payload: dict[str, Any] = {
                "projection_version": "1",
                "follow_up": None,
                "view": "summary",
                "execution_run_id": execution_run_id,
                "execution_kind": "curator",
                "operation_name": source.admission.operation_name,
                "diagnostics_status": "complete"
                if duration is not None or record["command_recording"] is not None
                else "unavailable",
                "outcome": "success" if record["success"] else "failed",
                "cleanup": "closed",
                "timestamp_start": start,
                "duration_seconds": duration,
                "gpu_host": None,
                "execution_resources": None,
                "omitted_invocations": 0,
                "invocations": [],
                "worker_log_available": has_external_worker_log
                or record["worker_log"] is not None,
            }
        else:
            diag_status = (
                "unavailable"
                if diagnostic is None
                else "partial"
                if diagnostic.omitted_invocations
                else "complete"
            )
            invocations = (
                [
                    {
                        "invocation_id": inv.invocation_id,
                        "call_path": list(inv.call_path),
                        "operation_name": inv.operation_name,
                        "operation_version": inv.operation_version,
                        "succeeded": inv.succeeded,
                        "cleanup": inv.cleanup,
                        "duration_seconds": inv.duration_seconds,
                        "timings": dict(inv.timings),
                        "command_status": inv.command_recording.status,
                        "command_count": len(inv.command_recording.commands),
                        "has_tool_output": inv.tool_output is not None,
                        "phase": inv.phase,
                        "error": inv.error,
                    }
                    for inv in diagnostic.invocations
                ]
                if diagnostic is not None
                else []
            )
            payload = {
                "projection_version": "1",
                "follow_up": None,
                "view": "summary",
                "execution_run_id": execution_run_id,
                "execution_kind": "scientific",
                "operation_name": source.admission.recipe.definition.name,
                "diagnostics_status": diag_status,
                "outcome": diagnostic.outcome if diagnostic is not None else None,
                "cleanup": diagnostic.cleanup if diagnostic is not None else None,
                "timestamp_start": diagnostic.timestamp_start
                if diagnostic is not None
                else None,
                "duration_seconds": diagnostic.duration_seconds
                if diagnostic is not None
                else None,
                "gpu_host": diagnostic.gpu_host.model_dump(mode="json")
                if diagnostic is not None and diagnostic.gpu_host is not None
                else None,
                "execution_resources": diagnostic.execution_resources.model_dump(
                    mode="json"
                )
                if diagnostic is not None and diagnostic.execution_resources is not None
                else None,
                "omitted_invocations": diagnostic.omitted_invocations
                if diagnostic is not None
                else None,
                "invocations": invocations,
                "worker_log_available": has_external_worker_log,
            }
        return ensure_fits(
            payload,
            hint="Inspect DeliveryDiagnostics directly with Python inspect_delivery_diagnostics().",
        )

    if view == "commands":
        validate_int_range(limit, field="limit", minimum=1, maximum=100)
        commands = _execution_commands(execution_run_id, source, diagnostic)
        inv_items = [item.model_dump(mode="json") for item in commands.invocations]
        if invocation_id is not None:
            inv_items = [
                item for item in inv_items if item["invocation_id"] == invocation_id
            ]
            if not inv_items:
                invalid_input(
                    "invocation_id",
                    "Unknown invocation_id for this execution; inspect view='summary' first.",
                )
        header = {
            "view": "commands",
            "execution_run_id": execution_run_id,
            "status": commands.status,
            "recording": commands.recording.model_dump(mode="json")
            if commands.recording is not None
            else None,
            "omitted_invocations": commands.omitted_invocations,
        }
        return paginate(
            inv_items,
            limit,
            cursor,
            capability="get_execution_diagnostics",
            arguments={
                "execution_run_id": execution_run_id,
                "view": "commands",
                "invocation_id": invocation_id,
                "tail_lines": tail_lines,
            },
            scope=root,
            header=header,
            hint="Filter to one invocation_id or inspect commands in Python with inspect_commands().",
        )

    # view == "tool_output"
    reject_cursor(cursor)
    validate_int_range(
        tail_lines, field="tail_lines", minimum=1, maximum=MAX_TAIL_LINES
    )
    if diagnostic is None:
        return tail_text_string(
            "",
            tail_lines,
            header={
                "view": "tool_output",
                "execution_run_id": execution_run_id,
                "diagnostics_status": "unavailable",
                "invocation_id": invocation_id,
                "available": False,
            },
        )

    diag_status = "partial" if diagnostic.omitted_invocations else "complete"
    if invocation_id is not None:
        matched = next(
            (
                inv
                for inv in diagnostic.invocations
                if inv.invocation_id == invocation_id
            ),
            None,
        )
        if matched is None:
            invalid_input(
                "invocation_id",
                "Unknown invocation_id for this execution; inspect view='summary' first.",
            )
        tool_text = matched.tool_output
        resolved_inv_id: str | None = matched.invocation_id
    else:
        with_output = [
            inv for inv in diagnostic.invocations if inv.tool_output is not None
        ]
        if not with_output:
            tool_text = None
            resolved_inv_id = None
        elif len(with_output) == 1:
            tool_text = with_output[0].tool_output
            resolved_inv_id = with_output[0].invocation_id
        else:
            blocks = [
                f"--- invocation {inv.invocation_id} ({inv.operation_name}) ---\n{inv.tool_output}"
                for inv in with_output
            ]
            tool_text = "\n".join(blocks)
            resolved_inv_id = None

    return tail_text_string(
        tool_text or "",
        tail_lines,
        header={
            "view": "tool_output",
            "execution_run_id": execution_run_id,
            "diagnostics_status": diag_status,
            "invocation_id": resolved_inv_id,
            "available": tool_text is not None,
        },
    )
