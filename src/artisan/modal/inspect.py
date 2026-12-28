"""Read-only Modal call-graph inspection and explicit orphaned-call cancellation."""

from __future__ import annotations

import os
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from concurrent.futures import TimeoutError as FutureTimeoutError
from dataclasses import dataclass, field
from datetime import UTC, datetime
from functools import partial
from typing import TYPE_CHECKING, Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from artisan.execution.recording.dispatch_receipts import read_all_dispatch_receipts
from artisan.execution.recording.progress_diagnostics import read_unit_progress
from artisan.orchestration.engine.retained_step_tracker import read_step_admission_for
from artisan.schemas.execution.dispatch_receipt import DispatchReceipt
from artisan.schemas.execution.progress import ActiveUnitProgress
from artisan.schemas.execution.step_admission import ADMISSION_DIGEST
from artisan.schemas.orchestration.step_lifecycle import (
    CancellationStatus,
    StepStatus,
)
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage.core.step_history import read_step_history
from artisan.storage.io.ownership_resolution import (
    is_valid_ownership_resolution,
    read_all_ownership_resolutions,
)
from artisan.storage.io.retained_store import bind_configured_store
from artisan.storage.io.step_result_plan import read_step_result_plan

if TYPE_CHECKING:
    from artisan.schemas.execution.storage_config import StorageConfig

RemoteCallStatus = Literal[
    "PENDING",
    "RUNNING",
    "SUCCESS",
    "FAILURE",
    "TERMINATED",
    "TIMEOUT",
    "EXPIRED_OR_NOT_FOUND",
    "UNAVAILABLE",
    "NO_REMOTE_HANDLE",
]

_ACTIVE_REMOTE_STATUSES = frozenset({"PENDING", "RUNNING"})
_TERMINAL_REMOTE_STATUSES = frozenset({"SUCCESS", "FAILURE", "TERMINATED", "TIMEOUT"})
_MAX_CALLBACK_NODES = 500
_MAX_CALLBACK_LIST_ENTRIES = 20
_CALL_GRAPH_NOTE = (
    "Modal get_call_graph() is best-effort and may truncate large graphs or "
    "expire after Modal's retention window."
)


class LocalDriverState(BaseModel):
    """State 1: same-host local driver process hint (not distributed liveness proof)."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    driver_pid: int | None = None
    process_alive_on_this_host: bool | None = None
    hint_note: str = (
        "Same-host PID check only; does not prove liveness across hosts or PID reuse."
    )


class ModalCallbackSummary(BaseModel):
    """State 3: child CallbackWorker calls observed via Modal get_call_graph()."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    total: int = 0
    pending: int = 0
    running: int = 0
    success: int = 0
    failure: int = 0
    terminated: int = 0
    timeout: int = 0
    active_call_ids: list[str] = Field(default_factory=list)
    failed_calls: list[dict[str, str | None]] = Field(default_factory=list)
    truncated: bool = False
    note: str = _CALL_GRAPH_NOTE


class ModalUnitInspection(BaseModel):
    """Joined local-driver, remote-parent, remote-callback, and progress state for one unit."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    step_run_id: str
    step_number: int
    unit_index: int
    assignment_id: str
    local_driver: LocalDriverState
    call_id: str | None = None
    task_id: str | None = None
    app_name: str | None = None
    environment_name: str | None = None
    callback_apps: dict[str, str] = Field(default_factory=dict)
    remote_status: RemoteCallStatus
    remote_error: str | None = None
    active_progress: ActiveUnitProgress | None = None
    callbacks: ModalCallbackSummary = Field(default_factory=ModalCallbackSummary)
    receipt_ownership_state: Literal["pending", "closed", "unknown"] | None = None
    submitted_at: str
    ended_at: str | None = None


class ModalStepInspection(BaseModel):
    """State 4 (committed store state) joined with per-unit Modal call states."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    pipeline_run_id: str
    step_run_id: str
    step_number: int
    step_name: str
    store_status: StepStatus
    cancellation_status: CancellationStatus | None = None
    ownership_resolved: bool = False
    has_terminal_plan: bool = False
    total_units: int | None = None
    accepted_units: int | None = None
    reused_units: int | None = None
    failed_units: int | None = None
    running_units: int | None = None
    units: list[ModalUnitInspection] = Field(default_factory=list)
    has_active_remote_calls: bool = False


class ModalRunInspection(BaseModel):
    """Read-only comparison of local driver, remote Modal calls, callbacks, and store state."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    pipeline_run_id: str | None = None
    steps: list[ModalStepInspection] = Field(default_factory=list)
    has_active_remote_calls: bool = False


class ModalCancelResult(BaseModel):
    """Outcome of explicit operator cancellation of recorded Modal call handles."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    pipeline_run_id: str | None = None
    step_run_id: str | None = None
    terminate_containers: bool
    cancelled_call_ids: list[str] = Field(default_factory=list)
    skipped_call_ids: list[str] = Field(default_factory=list)
    errors: dict[str, str] = Field(default_factory=dict)


@dataclass(frozen=True)
class _CallGraphObservation:
    status: RemoteCallStatus
    task_id: str | None = None
    error: str | None = None
    callbacks: ModalCallbackSummary = field(default_factory=ModalCallbackSummary)


def _check_local_pid(pid: int | None) -> bool | None:
    if pid is None or pid <= 0:
        return None
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return None
    return True


def _classify_input_status(raw_status: Any, task_id: str | None) -> RemoteCallStatus:
    name = getattr(raw_status, "name", None)
    if name is None:
        code = int(raw_status) if isinstance(raw_status, int) else 0
        code_map = {
            0: "PENDING",
            1: "SUCCESS",
            2: "FAILURE",
            3: "TERMINATED",
            4: "TIMEOUT",
            5: "INIT_FAILURE",
        }
        name = code_map.get(code, "PENDING")
    if name == "PENDING":
        return "RUNNING" if (isinstance(task_id, str) and bool(task_id)) else "PENDING"
    if name == "SUCCESS":
        return "SUCCESS"
    if name in {"FAILURE", "INIT_FAILURE"}:
        return "FAILURE"
    if name == "TERMINATED":
        return "TERMINATED"
    if name == "TIMEOUT":
        return "TIMEOUT"
    return "PENDING"


def _run_with_timeout[T](fn: Callable[[], T], timeout_seconds: float) -> T:
    executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="artisan-modal-rpc")
    future = executor.submit(fn)
    try:
        return future.result(timeout=timeout_seconds)
    finally:
        executor.shutdown(wait=False, cancel_futures=True)


def _fetch_call_graph(call_id: str) -> list[Any]:
    import modal

    call = modal.FunctionCall.from_id(call_id)
    return list(call.get_call_graph())


def _cancel_single_call(call_id: str, *, terminate_containers: bool) -> None:
    import modal

    call = modal.FunctionCall.from_id(call_id)
    call.cancel(terminate_containers=terminate_containers)


def _is_not_found_error(error: BaseException) -> bool:
    name = type(error).__name__
    if name in {"NotFoundError", "InvalidError"}:
        return True
    try:
        import modal.exception

        return isinstance(
            error, (modal.exception.NotFoundError, modal.exception.InvalidError)
        )
    except ImportError:
        return False


def _summarize_children(root: Any) -> ModalCallbackSummary:
    counts = {
        "pending": 0,
        "running": 0,
        "success": 0,
        "failure": 0,
        "terminated": 0,
        "timeout": 0,
    }
    active_ids: list[str] = []
    failed_calls: list[dict[str, str | None]] = []
    visited: set[str] = set()
    truncated = False
    total = 0

    stack = list(reversed(getattr(root, "children", ()) or ()))
    while stack:
        node = stack.pop()
        input_id = getattr(node, "input_id", None)
        if isinstance(input_id, str) and input_id:
            if input_id in visited:
                continue
            visited.add(input_id)
        total += 1
        if total > _MAX_CALLBACK_NODES:
            truncated = True
            total = _MAX_CALLBACK_NODES
            break
        node_task_id = getattr(node, "task_id", None) or None
        node_call_id = getattr(node, "function_call_id", None) or None
        status = _classify_input_status(getattr(node, "status", 0), node_task_id)
        key = status.lower()
        if key in counts:
            counts[key] += 1
        if status in _ACTIVE_REMOTE_STATUSES and isinstance(node_call_id, str):
            if (
                node_call_id not in active_ids
                and len(active_ids) < _MAX_CALLBACK_LIST_ENTRIES
            ):
                active_ids.append(node_call_id)
        elif (
            status in {"FAILURE", "TERMINATED", "TIMEOUT"}
            and len(failed_calls) < _MAX_CALLBACK_LIST_ENTRIES
        ):
            failed_calls.append(
                {
                    "call_id": node_call_id,
                    "task_id": node_task_id,
                    "function_name": getattr(node, "function_name", None) or None,
                    "status": status,
                }
            )
        children = getattr(node, "children", ()) or ()
        if children:
            stack.extend(reversed(children))

    return ModalCallbackSummary(
        total=total,
        pending=counts["pending"],
        running=counts["running"],
        success=counts["success"],
        failure=counts["failure"],
        terminated=counts["terminated"],
        timeout=counts["timeout"],
        active_call_ids=active_ids,
        failed_calls=failed_calls,
        truncated=truncated,
    )


def _query_modal_call(
    call_id: str | None, *, timeout_seconds: float
) -> _CallGraphObservation:
    if not call_id:
        return _CallGraphObservation(status="NO_REMOTE_HANDLE")
    try:
        roots = _run_with_timeout(lambda: _fetch_call_graph(call_id), timeout_seconds)
    except FutureTimeoutError:
        return _CallGraphObservation(
            status="UNAVAILABLE",
            error=f"Modal get_call_graph() timed out after {timeout_seconds:.1f}s",
        )
    except Exception as error:
        if _is_not_found_error(error):
            return _CallGraphObservation(status="EXPIRED_OR_NOT_FOUND")
        return _CallGraphObservation(
            status="UNAVAILABLE",
            error=f"{type(error).__name__}: {error}",
        )
    if not roots:
        return _CallGraphObservation(status="EXPIRED_OR_NOT_FOUND")
    primary = next(
        (node for node in roots if getattr(node, "function_call_id", None) == call_id),
        roots[0],
    )
    task_id = getattr(primary, "task_id", None) or None
    status = _classify_input_status(getattr(primary, "status", 0), task_id)
    callbacks = _summarize_children(primary)
    return _CallGraphObservation(
        status=status,
        task_id=task_id,
        callbacks=callbacks,
    )


def _require_modal_installed() -> None:
    try:
        import modal  # noqa: F401
    except ImportError as exc:
        msg = "Modal inspection requires the optional 'modal' dependency (install with modal extra)"
        raise RuntimeError(msg) from exc


def inspect_modal_run(
    delta_root: str,
    *,
    pipeline_run_id: str | None = None,
    step_run_id: str | None = None,
    files_root: str | None = None,
    storage: StorageConfig | None = None,
    timeout_seconds: float = 10.0,
) -> ModalRunInspection:
    """Inspect live Modal call graphs alongside local driver hints and committed store state.

    Clearly separates four independent states:
      1. Local driver process (same-host PID hint only).
      2. Remote parent call (``AssignmentWorker``) + latest diagnostic heartbeat.
      3. Remote callback calls (``CallbackWorker``) via best-effort ``get_call_graph()``.
      4. Committed store state (step status, cancellation, ownership resolution, unit counts).

    Args:
        delta_root: Store root containing Delta tables and diagnostic receipts.
        pipeline_run_id: Optional pipeline run filter. Defaults to the latest run
            with Modal receipts when both ``pipeline_run_id`` and ``step_run_id`` are omitted.
        step_run_id: Optional exact step attempt filter.
        files_root: Managed carrier root (optional for local stores).
        storage: Optional storage configuration.
        timeout_seconds: Per-call Modal RPC timeout in seconds.

    Returns:
        Structured ``ModalRunInspection`` joining all four states.
    """
    _require_modal_installed()
    committer = bind_configured_store(
        delta_root, files_root=files_root, storage=storage
    )
    with committer._read_snapshot() as read:
        _, attempts = read_step_history(read)
    resolutions = read_all_ownership_resolutions(committer.delta_root, committer.fs)
    all_receipts = [
        receipt
        for receipt in read_all_dispatch_receipts(
            committer.delta_root,
            fs=committer.fs,
            pipeline_run_id=pipeline_run_id,
            step_run_id=step_run_id,
        )
        if receipt.provider == "modal"
    ]
    attempts_by_id = {state.step_run_id: state for state in attempts}
    selected_run_id = pipeline_run_id
    if step_run_id is not None:
        target_state = attempts_by_id.get(step_run_id)
        if target_state is not None:
            selected_run_id = target_state.pipeline_run_id
        selected_states = [target_state] if target_state is not None else []
    else:
        if selected_run_id is None:
            if all_receipts:
                latest_receipt = max(all_receipts, key=lambda r: r.submitted_at)
                selected_run_id = latest_receipt.pipeline_run_id
            elif attempts:
                selected_run_id = max(
                    attempts, key=lambda s: s.timestamp
                ).pipeline_run_id
        selected_states = sorted(
            [
                state
                for state in attempts
                if selected_run_id is not None
                and state.pipeline_run_id == selected_run_id
            ],
            key=lambda s: (s.step_number, s.timestamp, s.step_run_id),
        )

    receipts_by_step: dict[str, list[DispatchReceipt]] = {}
    for receipt in all_receipts:
        receipts_by_step.setdefault(receipt.step_run_id, []).append(receipt)

    now = datetime.now(UTC)
    steps: list[ModalStepInspection] = []
    any_active = False
    for state in selected_states:
        step_receipts = receipts_by_step.get(state.step_run_id, [])
        if (
            step_run_id is None
            and not step_receipts
            and state.compute_backend != "modal"
        ):
            continue
        counts = _durable_step_counts(committer, state)
        has_plan = (
            read_step_result_plan(committer.delta_root, state.step_run_id, committer.fs)
            is not None
        )
        resolved = is_valid_ownership_resolution(
            resolutions.get(state.step_run_id), state
        )
        unit_inspections: list[ModalUnitInspection] = []
        step_active = False
        for receipt in sorted(step_receipts, key=lambda r: r.unit_index):
            obs = _query_modal_call(
                receipt.remote_handle_id, timeout_seconds=timeout_seconds
            )
            progress = read_unit_progress(
                committer.delta_root,
                receipt.step_run_id,
                receipt.unit_index,
                fs=committer.fs,
                now=now,
            )
            unit_active = (
                obs.status in _ACTIVE_REMOTE_STATUSES
                or bool(obs.callbacks.active_call_ids)
                or obs.callbacks.pending > 0
                or obs.callbacks.running > 0
            )
            step_active |= unit_active
            unit_inspections.append(
                ModalUnitInspection(
                    step_run_id=receipt.step_run_id,
                    step_number=receipt.step_number,
                    unit_index=receipt.unit_index,
                    assignment_id=receipt.assignment_id,
                    local_driver=LocalDriverState(
                        driver_pid=receipt.driver_pid,
                        process_alive_on_this_host=_check_local_pid(receipt.driver_pid),
                    ),
                    call_id=receipt.remote_handle_id,
                    task_id=obs.task_id or receipt.task_id,
                    app_name=receipt.app_name,
                    environment_name=receipt.environment_name,
                    callback_apps=dict(receipt.callback_apps),
                    remote_status=obs.status,
                    remote_error=obs.error,
                    active_progress=progress,
                    callbacks=obs.callbacks,
                    receipt_ownership_state=receipt.ownership_state,
                    submitted_at=receipt.submitted_at.isoformat(),
                    ended_at=(
                        receipt.ended_at.isoformat()
                        if receipt.ended_at is not None
                        else None
                    ),
                )
            )
        any_active |= step_active
        steps.append(
            ModalStepInspection(
                pipeline_run_id=state.pipeline_run_id,
                step_run_id=state.step_run_id,
                step_number=state.step_number,
                step_name=state.step_name,
                store_status=state.status,
                cancellation_status=state.cancellation_status,
                ownership_resolved=resolved,
                has_terminal_plan=has_plan,
                total_units=counts[0],
                accepted_units=counts[1],
                reused_units=counts[2],
                failed_units=counts[3],
                running_units=counts[4],
                units=unit_inspections,
                has_active_remote_calls=step_active,
            )
        )
    return ModalRunInspection(
        pipeline_run_id=selected_run_id,
        steps=steps,
        has_active_remote_calls=any_active,
    )


def cancel_modal_run(
    delta_root: str,
    *,
    step_run_id: str | None = None,
    pipeline_run_id: str | None = None,
    confirm_cancel: bool = False,
    terminate_containers: bool = True,
    files_root: str | None = None,
    storage: StorageConfig | None = None,
    timeout_seconds: float = 10.0,
) -> ModalCancelResult:
    """Explicitly cancel recorded remote Modal calls for a step or run.

    Args:
        delta_root: Store root containing diagnostic dispatch receipts.
        step_run_id: Target step attempt ID (recommended).
        pipeline_run_id: Target pipeline run ID.
        confirm_cancel: Must be ``True`` to authorize remote cancellation.
        terminate_containers: Forwarded to ``FunctionCall.cancel(terminate_containers=...)``.
        files_root: Managed carrier root (optional for local stores).
        storage: Optional storage configuration.
        timeout_seconds: Per-call Modal RPC timeout in seconds.

    Returns:
        ``ModalCancelResult`` detailing cancelled, skipped, and errored call IDs.

    Raises:
        ValueError: When ``confirm_cancel`` is not ``True`` or no target filter is supplied.
    """
    if confirm_cancel is not True:
        msg = "Refusing to cancel remote Modal calls without confirm_cancel=True"
        raise ValueError(msg)
    if not step_run_id and not pipeline_run_id:
        msg = (
            "Specify step_run_id or pipeline_run_id to scope remote Modal cancellation"
        )
        raise ValueError(msg)
    inspection = inspect_modal_run(
        delta_root,
        pipeline_run_id=pipeline_run_id,
        step_run_id=step_run_id,
        files_root=files_root,
        storage=storage,
        timeout_seconds=timeout_seconds,
    )
    cancelled: list[str] = []
    skipped: list[str] = []
    errors: dict[str, str] = {}
    seen: set[str] = set()
    for step in inspection.steps:
        for unit in step.units:
            targets: list[tuple[str, bool]] = []
            for cb_id in unit.callbacks.active_call_ids:
                targets.append((cb_id, True))
            if unit.call_id:
                already_terminal = unit.remote_status in (
                    _TERMINAL_REMOTE_STATUSES | {"EXPIRED_OR_NOT_FOUND"}
                )
                targets.append((unit.call_id, not already_terminal))
            for cid, should_cancel in targets:
                if cid in seen:
                    continue
                seen.add(cid)
                if not should_cancel:
                    skipped.append(cid)
                    continue
                try:
                    _run_with_timeout(
                        partial(
                            _cancel_single_call,
                            cid,
                            terminate_containers=terminate_containers,
                        ),
                        timeout_seconds,
                    )
                except Exception as error:
                    errors[cid] = f"{type(error).__name__}: {error}"
                else:
                    cancelled.append(cid)
    return ModalCancelResult(
        pipeline_run_id=inspection.pipeline_run_id,
        step_run_id=step_run_id,
        terminate_containers=terminate_containers,
        cancelled_call_ids=cancelled,
        skipped_call_ids=skipped,
        errors=errors,
    )


def verify_step_modal_calls_terminated(
    delta_root: str,
    step_run_id: str,
    *,
    fs: Any,
    timeout_seconds: float = 10.0,
) -> tuple[list[str], bool, list[dict[str, Any]]]:
    """Check whether all recorded Modal calls for one step are confirmed terminal.

    Returns:
        ``(active_call_ids, all_provider_verified, observed_records)`` where
        ``all_provider_verified`` is True only when every Modal receipt was
        queried without error, expiration, or call-graph truncation and every
        observed parent and callback call is confirmed terminal.
    """
    receipts = [
        receipt
        for receipt in read_all_dispatch_receipts(
            delta_root, fs=fs, step_run_id=step_run_id
        )
        if receipt.provider == "modal" and receipt.remote_handle_id is not None
    ]
    if not receipts:
        return [], False, []
    try:
        _require_modal_installed()
    except RuntimeError:
        return [], False, []

    active: list[str] = []
    all_verified = True
    observed: list[dict[str, Any]] = []
    for receipt in receipts:
        obs = _query_modal_call(
            receipt.remote_handle_id, timeout_seconds=timeout_seconds
        )
        record: dict[str, Any] = {
            "unit_index": receipt.unit_index,
            "call_id": receipt.remote_handle_id,
            "task_id": obs.task_id or receipt.task_id,
            "status": obs.status,
            "error": obs.error,
            "callbacks_total": obs.callbacks.total,
            "callbacks_active": list(obs.callbacks.active_call_ids),
            "callbacks_truncated": obs.callbacks.truncated,
        }
        observed.append(record)
        if obs.status in _ACTIVE_REMOTE_STATUSES and receipt.remote_handle_id:
            active.append(receipt.remote_handle_id)
        for cb_id in obs.callbacks.active_call_ids:
            if cb_id not in active:
                active.append(cb_id)
        if (
            obs.status not in _TERMINAL_REMOTE_STATUSES
            or obs.callbacks.truncated
            or obs.callbacks.pending > 0
            or obs.callbacks.running > 0
            or bool(obs.callbacks.active_call_ids)
        ):
            all_verified = False
    return active, all_verified and not active, observed


def _durable_step_counts(
    committer: Any, state: StepState
) -> tuple[int | None, int | None, int | None, int | None, int | None]:
    if state.status == StepStatus.RUNNING and ADMISSION_DIGEST in state.metadata:
        admission = read_step_admission_for(committer, state)
        assignments = tuple(item.attempt.assignment for item in admission.assignments)
        unit_states = committer.journal.states(assignments)
        total = len(assignments)
        accepted = sum(
            1 for s in unit_states.values() if s is not None and s.winner is not None
        )
        reused = sum(
            1 for s in unit_states.values() if s is not None and s.reuse is not None
        )
        failed = sum(
            1
            for s in unit_states.values()
            if s is not None and s.cancelled and s.winner is None and s.reuse is None
        )
        return total, accepted, reused, failed, total - accepted - reused - failed
    if state.status == StepStatus.RUNNING:
        return 1, 0, 0, 0, 1
    if state.total_count is not None:
        return (
            state.total_count,
            state.succeeded_count or 0,
            0,
            state.failed_count or 0,
            0,
        )
    return None, None, None, None, None
