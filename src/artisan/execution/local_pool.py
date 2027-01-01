"""Pipeline-scoped warm local worker pool over the JSON-lines socketpair."""

from __future__ import annotations

import contextlib
import hashlib
import os
import shutil
import socket
import tempfile
import threading
import time
from collections import deque
from collections.abc import Callable, Sequence
from concurrent.futures import CancelledError, Future
from concurrent.futures import TimeoutError as FutureTimeout
from dataclasses import dataclass
from datetime import timedelta
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, cast

from artisan.execution.environments.observed_worker import (
    ObservedWorker,
    write_observed_worker_config,
)
from artisan.execution.exceptions import WorkerExitError
from artisan.execution.local_call import (
    LocalCallHandle,
    LocalCallStartupError,
)
from artisan.execution.local_packing import (
    _OUTPUT_CHARACTERS,
    _OUTPUT_LINES,
    LocalPackStartupError,
    _CallFactory,
    _exit_cause,
    _iter_json_lines,
    _send_json_line,
)
from artisan.execution.local_profile import LocalLauncherIdentity, LocalWorkerProfile
from artisan.execution.local_worker import LocalAssignmentHandle, LocalAssignmentRequest
from artisan.schemas.execution.assignment import StagedDelivery
from artisan.schemas.execution.gpu import NativeGPUAllocation
from artisan.schemas.execution.worker_ownership import OwnershipState, WorkerOwner
from artisan.schemas.orchestration.step_lifecycle import CancellationStatus
from artisan.utils.command_supervisor import (
    CLEANUP_SECONDS,
    CommandOwnershipError,
    CommandScope,
    ManagedProcess,
    OwnershipOutcome,
    reject_nested_native_scope,
)
from artisan.utils.external_tools import redact_values
from artisan.utils.hashing import canonical_json_bytes

if TYPE_CHECKING:
    from artisan.execution.local_assignment import PreparedLocalBindings

_MAX_IDLE_WORKERS = 8
_GRACEFUL_SHUTDOWN_SECONDS = 3.0
_MAX_CAPTURE_BYTES = 65536


@dataclass(frozen=True)
class _WorkerPoolKey:
    """Strict isolation key for warm local worker reuse across steps."""

    worker_kind: Literal["prepared", "observed"]
    worker_identity: tuple[object, ...]
    python_identity: tuple[str, str, str]
    pixi: Path
    system_env: Path
    launcher: LocalLauncherIdentity | None
    native_gpu: NativeGPUAllocation | None
    application_modules: tuple[str, ...]
    working_root: Path

    @classmethod
    def from_bindings(
        cls,
        bindings: PreparedLocalBindings,
        *,
        working_root: Path,
    ) -> _WorkerPoolKey:
        """Build a pool key normalizing out per-step compatibility.packages."""
        worker = bindings.worker
        compat = bindings.compatibility
        python_identity = (
            compat.python_implementation,
            compat.python_version,
            compat.cache_tag,
        )
        if isinstance(worker, ObservedWorker):
            env_sha256 = hashlib.sha256(
                canonical_json_bytes(dict(worker.environment))
            ).hexdigest()
            worker_kind: Literal["prepared", "observed"] = "observed"
            worker_identity: tuple[object, ...] = (
                worker.executable,
                worker.prefix,
                worker.base_prefix,
                worker.extra_sys_path,
                env_sha256,
            )
        else:
            worker_kind = "prepared"
            worker_identity = (
                worker.digest,
                worker.workspace,
                worker.prefix,
                worker.code,
            )
        return cls(
            worker_kind=worker_kind,
            worker_identity=worker_identity,
            python_identity=python_identity,
            pixi=bindings.pixi,
            system_env=bindings.system_env,
            launcher=bindings.launcher,
            native_gpu=bindings.native_gpu,
            application_modules=bindings.application_modules,
            working_root=working_root,
        )


class _WorkerStartupExit(RuntimeError):
    """Raised when a freshly spawned pool worker exits before reporting ready."""

    def __init__(
        self,
        returncode: int,
        stderr: str,
        outcome: OwnershipOutcome,
    ) -> None:
        super().__init__(_exit_cause(returncode))
        self.returncode = returncode
        self.stderr = stderr
        self.outcome = outcome


class _PooledLocalWorker:
    """Own one persistent ``python -I -m artisan.execution.local_packing --pool`` process."""

    def __init__(
        self,
        key: _WorkerPoolKey,
        profile: LocalWorkerProfile,
        working_root: Path,
    ) -> None:
        self.key = key
        self.profile = profile
        self.directory = Path(
            tempfile.mkdtemp(prefix="artisan-worker-", dir=working_root)
        )
        self._scope = CommandScope()
        self._lock = threading.Lock()
        self._send_lock = threading.Lock()
        self._finish_lock = threading.Lock()
        self._events: deque[dict[str, Any]] = deque()
        self._stderr_tail: deque[str] = deque(maxlen=_OUTPUT_LINES * 4)
        self._ready_event = threading.Event()
        self._proc_done = threading.Event()
        self._wake: Callable[[], None] | None = None
        self._eof = False
        self._closing = False
        self._seq_counter = 0
        self._idle_since = 0.0
        self._worker_pid: int | None = None
        self._comm_error: BaseException | None = None
        self._final_outcome: OwnershipOutcome | None = None
        self._ctrl_sock: socket.socket | None = None
        self._process: ManagedProcess | None = None
        self._control_thread: threading.Thread | None = None
        self._proc_thread: threading.Thread | None = None

        ctrl_sock: socket.socket | None = None
        worker_sock: socket.socket | None = None
        try:
            environment = profile.environment(self.directory / "launcher", {})
            ctrl_sock, worker_sock = socket.socketpair()
            os.set_inheritable(worker_sock.fileno(), True)
            observed_config = write_observed_worker_config(
                self.directory, profile.worker
            )
            raw_command = [
                "python",
                "-I",
                "-m",
                "artisan.execution.local_packing",
                "--pool",
                str(self.directory),
                "--control-fd",
                str(worker_sock.fileno()),
            ]
            if observed_config is not None:
                raw_command.extend(["--observed-config", str(observed_config)])
            command = environment.wrap_command(raw_command)
            variables = environment.prepare_env()

            self._ctrl_sock = ctrl_sock
            self._control_thread = threading.Thread(
                target=self._read_control,
                args=(ctrl_sock,),
                name="artisan-pool-control",
                daemon=True,
            )
            self._control_thread.start()
            try:
                self._process = ManagedProcess(
                    command,
                    variables,
                    str(self.directory),
                    merged=False,
                    external=False,
                    scope=self._scope,
                    extra_fds=(worker_sock.fileno(),),
                )
            finally:
                worker_sock.close()
                worker_sock = None
            self._proc_thread = threading.Thread(
                target=self._drain_process,
                name="artisan-pool-proc",
                daemon=True,
            )
            self._proc_thread.start()
        except BaseException:
            if worker_sock is not None:
                with contextlib.suppress(OSError):
                    worker_sock.close()
            if ctrl_sock is not None:
                with contextlib.suppress(OSError):
                    ctrl_sock.close()
            self._scope.request_close(time.monotonic() + CLEANUP_SECONDS)
            self.finish_close(time.monotonic() + CLEANUP_SECONDS, cancelled=True)
            raise

    @property
    def worker_pid(self) -> int | None:
        with self._lock:
            return self._worker_pid

    @property
    def returncode(self) -> int | None:
        return self._process.returncode if self._process is not None else None

    @property
    def idle_since(self) -> float:
        with self._lock:
            return self._idle_since

    def mark_idle(self) -> None:
        with self._lock:
            self._idle_since = time.monotonic()

    def next_call_seq(self) -> int:
        with self._lock:
            self._seq_counter += 1
            return self._seq_counter

    def set_wake(self, wake: Callable[[], None] | None) -> None:
        with self._lock:
            self._wake = wake

    def reset_stderr_tail(self) -> None:
        with self._lock:
            self._stderr_tail.clear()

    def stderr_text(self) -> str:
        with self._lock:
            return "".join(self._stderr_tail)

    def _on_stderr_line(self, line: str) -> None:
        with self._lock:
            self._stderr_tail.append(line)

    def _drain_process(self) -> None:
        assert self._process is not None
        try:
            self._process.communicate(
                on_stderr_line=self._on_stderr_line,
                decode_errors="replace",
                max_capture_bytes=_MAX_CAPTURE_BYTES,
            )
        except CancelledError:
            pass
        except BaseException as error:
            with self._lock:
                self._comm_error = error
        finally:
            self._proc_done.set()

    def _read_control(self, sock: socket.socket) -> None:
        try:
            for msg in _iter_json_lines(sock):
                if msg.get("ready"):
                    pid = msg.get("pid")
                    with self._lock:
                        if isinstance(pid, int):
                            self._worker_pid = pid
                    self._ready_event.set()
                    continue
                with self._lock:
                    self._events.append(msg)
                    wake = self._wake
                if wake is not None:
                    wake()
        finally:
            with self._lock:
                self._eof = True
                wake = self._wake
            self._ready_event.set()
            if wake is not None:
                wake()

    def wait_ready(self, stop_event: threading.Event | None = None) -> None:
        """Wait until the worker sends ``ready``, exits, or is stopped."""
        while not self._ready_event.wait(timeout=0.05):
            if stop_event is not None and stop_event.is_set():
                deadline = time.monotonic() + CLEANUP_SECONDS
                self.request_kill(deadline)
                self.finish_close(deadline, cancelled=True)
                raise CancelledError()
        if self.is_eof():
            deadline = time.monotonic() + CLEANUP_SECONDS
            outcome = self.finish_close(deadline)
            raise _WorkerStartupExit(self.returncode or 0, self.stderr_text(), outcome)

    def is_eof(self) -> bool:
        with self._lock:
            return self._eof

    def is_alive(self) -> bool:
        with self._lock:
            if self._closing or self._eof:
                return False
        if self._proc_done.is_set():
            return False
        return not (
            self._process is not None
            and self._process.state in {"closed", "unknown", "launch_failed"}
        )

    def pop_events(self) -> list[dict[str, Any]]:
        with self._lock:
            if not self._events:
                return []
            items = list(self._events)
            self._events.clear()
            return items

    def send(self, message: dict[str, Any]) -> bool:
        sock = self._ctrl_sock
        if sock is None:
            return False
        return _send_json_line(sock, self._send_lock, message)

    def begin_shutdown(self) -> None:
        """Broadcast graceful shutdown without blocking on process exit."""
        with self._lock:
            self._closing = True
        sock = self._ctrl_sock
        if sock is not None:
            _send_json_line(sock, self._send_lock, {"shutdown": True})
            with contextlib.suppress(OSError):
                sock.shutdown(socket.SHUT_WR)

    def request_kill(self, deadline: float) -> None:
        """Escalate directly to process-group termination."""
        with self._lock:
            self._closing = True
        self._scope.request_close(deadline)

    def join_drainer(self, timeout: float) -> bool:
        """Join the stdio/exit drainer thread before reading returncode or stderr."""
        if self._proc_thread is None:
            return True
        self._proc_thread.join(timeout=max(0.0, timeout))
        return not self._proc_thread.is_alive()

    def finish_close(
        self, deadline: float, *, cancelled: bool = False
    ) -> OwnershipOutcome:
        """Confirm OS worker exit, drainer completion, and scratch removal."""
        with self._finish_lock:
            if self._final_outcome is not None:
                return self._final_outcome
            with self._lock:
                self._closing = True
            remaining = max(0.0, deadline - time.monotonic())
            if not self.join_drainer(remaining):
                self._scope.request_close(deadline)
                self.join_drainer(max(0.0, deadline - time.monotonic()))
            if self._ctrl_sock is not None:
                with contextlib.suppress(OSError):
                    self._ctrl_sock.close()
            if self._control_thread is not None and self._control_thread.is_alive():
                self._control_thread.join(timeout=1.0)
            failed = False
            try:
                if self._process is not None:
                    self._process.dispose()
            except BaseException:
                failed = True
            try:
                outcome = self._scope.finish(deadline, cancelled=cancelled)
            except BaseException:
                outcome = OwnershipOutcome(
                    "unknown", reason="Pooled worker cleanup failed"
                )
            with self._lock:
                comm_error = self._comm_error
            if isinstance(comm_error, CommandOwnershipError):
                outcome = OwnershipOutcome(
                    "unknown",
                    reason=str(comm_error)
                    or "Pooled worker ownership could not be confirmed",
                )
            if self._proc_thread is not None and self._proc_thread.is_alive():
                outcome = OwnershipOutcome(
                    "unknown",
                    reason="Pooled worker drainer did not finish before cleanup deadline",
                )
            if failed:
                outcome = OwnershipOutcome(
                    "unknown", reason="Pooled worker transport disposal failed"
                )
            if outcome.state == "closed" and self.directory.exists():
                try:
                    shutil.rmtree(self.directory)
                except OSError:
                    outcome = OwnershipOutcome(
                        "unknown", reason="Pooled worker scratch cleanup failed"
                    )
            self._final_outcome = outcome
            return outcome


def _close_workers_parallel(
    workers: Sequence[_PooledLocalWorker], deadline: float
) -> OwnershipOutcome:
    """Broadcast shutdown to all workers and wait in parallel against one deadline."""
    if not workers:
        return OwnershipOutcome("closed")
    for worker in workers:
        worker.begin_shutdown()
    grace_deadline = min(deadline, time.monotonic() + _GRACEFUL_SHUTDOWN_SECONDS)
    for worker in workers:
        remaining = max(0.0, grace_deadline - time.monotonic())
        worker._proc_done.wait(timeout=remaining)
    for worker in workers:
        if not worker._proc_done.is_set():
            worker.request_kill(deadline)
    result = OwnershipOutcome("closed")
    for worker in workers:
        outcome = worker.finish_close(deadline)
        if outcome.state != "closed" and result.state == "closed":
            result = outcome
    return result


class _PooledUnitOwner:
    """Per-unit lifecycle and cancellation state coordinated through a pool lease."""

    def __init__(self, lease: _PooledPackLease[Any], unit_index: int) -> None:
        self._lease = lease
        self.unit_index = unit_index
        self.started = False
        self.cancelled = False
        self.external = False
        self.deadline: float | None = None
        self.outcome: OwnershipOutcome | None = None
        self.done_event = threading.Event()

    def request_close(self, deadline: float) -> None:
        self._lease.cancel_unit(self.unit_index, deadline)

    def is_cancelled(self) -> bool:
        return self.cancelled

    def is_started(self) -> bool:
        return self.started

    def finish(self, deadline: float) -> OwnershipOutcome:
        effective = (
            min(self.deadline, deadline) if self.deadline is not None else deadline
        )
        self.done_event.wait(timeout=max(0.0, effective - time.monotonic()))
        if self.done_event.is_set() and self.outcome is not None:
            return self.outcome
        return OwnershipOutcome("unknown", reason="Pooled unit cleanup timed out")


class _PooledPackLease[ResultT]:
    """Per-pack WorkerOwner leasing a warm worker from ``_LocalWorkerPool``."""

    def __init__(
        self,
        pool: _LocalWorkerPool,
        key: _WorkerPoolKey,
        profile: LocalWorkerProfile,
        factories: Sequence[_CallFactory[ResultT]],
        working_root: Path,
        time_limit_seconds: int | None,
    ) -> None:
        self.pool = pool
        self.key = key
        self.profile = profile
        self.working_root = working_root
        self.time_limit_seconds = time_limit_seconds
        self.ready: dict[LocalCallHandle[ResultT], tuple[Path, Future[ResultT]]] = {}
        self.condition = threading.Condition()
        self.handles: list[LocalCallHandle[ResultT]] = []
        self._handles_by_index: dict[int, LocalCallHandle[ResultT]] = {}
        self.unit_owners: list[_PooledUnitOwner] = []
        self.failed: BaseException | None = None
        self.outcome: OwnershipOutcome | None = None
        self._active_worker: _PooledLocalWorker | None = None
        self._active_unit_index: int | None = None
        self._active_call_seq: int | None = None
        self._unit_timer: threading.Timer | None = None
        self._unit_timed_out = False
        self._thread: threading.Thread | None = None
        self._finished = threading.Event()
        self._stop = threading.Event()
        try:
            for unit_index, factory in enumerate(factories):
                owner = _PooledUnitOwner(self, unit_index)
                with self.condition:
                    self.unit_owners.append(owner)
                handle = factory(
                    dispatch=self.dispatch,
                    worker_owner=self,
                    unit_owner=owner,
                )
                with self.condition:
                    self._handles_by_index[unit_index] = handle
                    self.handles.append(handle)
            self._thread = threading.Thread(target=self.run, name="artisan-pooled-pack")
            self._thread.start()
        except BaseException as error:
            if isinstance(error, LocalCallStartupError):
                failed_handle = cast(LocalCallHandle[ResultT], error.handle)
                with self.condition:
                    if failed_handle not in self.handles:
                        self._handles_by_index[len(self.handles)] = failed_handle
                        self.handles.append(failed_handle)
            outcome = self.abort(error, time.monotonic() + CLEANUP_SECONDS)
            outcomes: tuple[OwnershipOutcome, ...] = (outcome,)
            if isinstance(error, CommandOwnershipError):
                outcomes += (error.cleanup_outcome,)
            raise LocalPackStartupError(
                tuple(self.handles), outcomes, (self,)
            ) from error

    def ownership_state(self) -> OwnershipState:
        """Report PENDING until the lease returns or evicts its worker(s)."""
        with self.condition:
            if self.outcome is not None and self.outcome.state == "unknown":
                return OwnershipState.UNKNOWN
            if not self._finished.is_set():
                return OwnershipState.PENDING
            return (
                OwnershipState(self.outcome.state)
                if self.outcome is not None
                else OwnershipState.PENDING
            )

    def record_outcome(self, outcome: OwnershipOutcome) -> OwnershipOutcome:
        with self.condition:
            if self.outcome is None or self.outcome.state != "unknown":
                self.outcome = outcome
            return self.outcome

    def _wake(self) -> None:
        with self.condition:
            self.condition.notify_all()

    def request_close(self, deadline: float) -> None:
        """Whole-pack cancellation: stop queued units and kill the active worker."""
        self._stop.set()
        worker: _PooledLocalWorker | None = None
        with self.condition:
            for idx, owner in enumerate(self.unit_owners):
                if owner.done_event.is_set():
                    continue
                if not owner.started and self._active_unit_index != idx:
                    owner.cancelled = True
                    owner.outcome = OwnershipOutcome("closed")
                    owner.done_event.set()
                    handle = self._handles_by_index.get(idx)
                    if handle is not None and handle in self.ready:
                        _dir, reply = self.ready[handle]
                        if not reply.done():
                            reply.set_exception(CancelledError())
            worker = self._active_worker
            self.condition.notify_all()
        if worker is not None:
            worker.request_kill(deadline)

    def cancel_unit(self, unit_index: int, deadline: float) -> None:
        """Cancel one unit without disturbing siblings unless it is actively running."""
        worker: _PooledLocalWorker | None = None
        call_seq: int | None = None
        with self.condition:
            owner = self.unit_owners[unit_index]
            owner.cancelled = True
            owner.deadline = (
                min(owner.deadline, deadline)
                if owner.deadline is not None
                else deadline
            )
            if owner.done_event.is_set():
                return
            if not owner.started and self._active_unit_index != unit_index:
                owner.outcome = OwnershipOutcome("closed")
                owner.done_event.set()
                handle = self._handles_by_index.get(unit_index)
                if handle is None and unit_index < len(self.handles):
                    handle = self.handles[unit_index]
                if handle is not None and handle in self.ready:
                    _dir, reply = self.ready[handle]
                    if not reply.done():
                        reply.set_exception(CancelledError())
                self.condition.notify_all()
                return
            worker = self._active_worker
            call_seq = (
                self._active_call_seq if self._active_unit_index == unit_index else None
            )
            self.condition.notify_all()
        if worker is not None and call_seq is not None:
            remaining = max(0.0, deadline - time.monotonic())
            worker.send({"cancel": call_seq, "timeout": remaining})

    def abort(self, error: BaseException, deadline: float) -> OwnershipOutcome:
        """Close owned work after startup failure, retaining affected handles."""
        self._stop.set()
        failed = False
        for handle in self.handles:
            try:
                failed |= handle.cancel().status == CancellationStatus.UNKNOWN
            except BaseException:
                failed = True
        self.fail_pending(error)
        outcome = OwnershipOutcome("closed")
        worker = self._detach_active_worker()
        if worker is not None:
            outcome = self.pool.evict_leased(
                worker, deadline, force_kill=True, cancelled=True
            )
        self._resolve_remaining_units(outcome)
        for handle in self.handles:
            try:
                handle.result(timeout=max(0.0, deadline - time.monotonic()))
            except FutureTimeout:
                break
            except BaseException:
                pass
        running = self._thread is not None and self._thread.ident is not None
        if running and not self._finished.wait(max(0.0, deadline - time.monotonic())):
            failed = True
        if failed:
            outcome = OwnershipOutcome(
                "unknown", reason="Pack startup cleanup unsettled"
            )
        recorded = self.record_outcome(outcome)
        if not running:
            self._finished.set()
        return recorded

    def dispatch(self, handle: LocalCallHandle[ResultT], directory: Path) -> ResultT:
        reply: Future[ResultT] = Future()
        with self.condition:
            if self.failed is not None:
                raise self.failed
            owner = handle._owner
            if isinstance(owner, _PooledUnitOwner):
                self._handles_by_index.setdefault(owner.unit_index, handle)
                if owner.cancelled:
                    raise CancelledError()
            self.ready[handle] = directory, reply
            self.condition.notify_all()
        return reply.result()

    def fail_pending(self, error: BaseException) -> None:
        with self.condition:
            self.failed = error
            for _directory, reply in self.ready.values():
                if not reply.done():
                    reply.set_exception(error)
            self.condition.notify_all()

    def _resolve_remaining_units(self, outcome: OwnershipOutcome) -> None:
        with self.condition:
            for owner in self.unit_owners:
                if not owner.done_event.is_set():
                    owner.outcome = outcome
                    owner.done_event.set()

    def _start_timer(self, unit_index: int, call_seq: int) -> None:
        self._stop_timer_unlocked()
        if self.time_limit_seconds is not None:
            self._unit_timer = threading.Timer(
                self.time_limit_seconds, self._on_unit_timeout, (unit_index, call_seq)
            )
            self._unit_timer.start()

    def _stop_timer_unlocked(self) -> None:
        if self._unit_timer is not None:
            self._unit_timer.cancel()
            self._unit_timer = None

    def _stop_timer(self) -> None:
        with self.condition:
            self._stop_timer_unlocked()

    def _on_unit_timeout(self, unit_index: int, call_seq: int) -> None:
        worker: _PooledLocalWorker | None = None
        with self.condition:
            if (
                self._active_unit_index != unit_index
                or self._active_call_seq != call_seq
            ):
                return
            self._unit_timed_out = True
            worker = self._active_worker
            self.condition.notify_all()
        if worker is not None:
            worker.request_kill(time.monotonic() + CLEANUP_SECONDS)

    def _detach_active_worker(self) -> _PooledLocalWorker | None:
        with self.condition:
            worker = self._active_worker
            self._active_worker = None
            self._active_unit_index = None
            self._active_call_seq = None
        if worker is not None:
            worker.set_wake(None)
        return worker

    def _evict_active_worker(
        self,
        deadline: float,
        *,
        force_kill: bool = False,
        cancelled: bool = False,
    ) -> OwnershipOutcome:
        worker = self._detach_active_worker()
        if worker is None:
            return OwnershipOutcome("closed")
        return self.pool.evict_leased(
            worker, deadline, force_kill=force_kill, cancelled=cancelled
        )

    def _format_error_output(self, raw_stderr: str) -> str:
        sensitive_values = tuple(
            value for handle in self.handles for value in handle.sensitive_values
        )
        lines = redact_values(raw_stderr, sensitive_values).splitlines()
        return "\n".join(lines[-_OUTPUT_LINES:])[-_OUTPUT_CHARACTERS:]

    def _fail_lost_units(self, returncode: int, raw_stderr: str) -> None:
        cause = (
            f"time_limit exceeded ({timedelta(seconds=self.time_limit_seconds)})"
            if self._unit_timed_out and self.time_limit_seconds is not None
            else _exit_cause(returncode)
        )
        output = self._format_error_output(raw_stderr)
        with self.condition:
            for idx, handle in enumerate(self.handles):
                if handle not in self.ready:
                    continue
                _directory, reply = self.ready[handle]
                if not reply.done():
                    reply.set_exception(
                        WorkerExitError(
                            cause, output=output, started=self.unit_owners[idx].started
                        )
                    )

    def _execute_unit(
        self,
        idx: int,
        handle: LocalCallHandle[ResultT],
        directory: Path,
        reply: Future[ResultT],
    ) -> Literal["continue", "abort_pack"]:
        owner = self.unit_owners[idx]
        retry_count = 0
        while True:
            with self.condition:
                if self._stop.is_set() or self._unit_timed_out:
                    return "abort_pack"
                if owner.is_cancelled():
                    if not owner.done_event.is_set():
                        owner.outcome = OwnershipOutcome("closed")
                        owner.done_event.set()
                    if not reply.done():
                        reply.set_exception(CancelledError())
                    return "continue"
                worker = self._active_worker

            was_reused = False
            if worker is None:
                try:
                    worker, was_reused = self.pool.acquire(
                        self.key,
                        self.profile,
                        self.working_root,
                        stop_event=self._stop,
                    )
                except _WorkerStartupExit as startup_err:
                    self.record_outcome(startup_err.outcome)
                    owner.outcome = startup_err.outcome
                    owner.done_event.set()
                    self._fail_lost_units(startup_err.returncode, startup_err.stderr)
                    return "abort_pack"
                with self.condition:
                    self._active_worker = worker
                worker.set_wake(self._wake)

            worker.reset_stderr_tail()
            call_seq = worker.next_call_seq()
            with self.condition:
                if self._stop.is_set():
                    return "abort_pack"
                if owner.is_cancelled():
                    if not owner.done_event.is_set():
                        owner.outcome = OwnershipOutcome("closed")
                        owner.done_event.set()
                    if not reply.done():
                        reply.set_exception(CancelledError())
                    return "continue"
                self._active_unit_index = idx
                self._active_call_seq = call_seq

            if not worker.send({"run": call_seq, "directory": str(directory)}):
                evict_outcome = self._evict_active_worker(
                    time.monotonic() + CLEANUP_SECONDS, force_kill=True
                )
                if (
                    was_reused
                    and retry_count == 0
                    and evict_outcome.state == "closed"
                    and not self._stop.is_set()
                    and not owner.is_cancelled()
                ):
                    retry_count += 1
                    continue
                self.record_outcome(evict_outcome)
                owner.outcome = evict_outcome
                owner.done_event.set()
                self._fail_lost_units(worker.returncode or 0, worker.stderr_text())
                return "abort_pack"

            done_msg, eof_hit = self._wait_unit(worker, idx, call_seq, owner)
            self._stop_timer()
            with self.condition:
                self._active_unit_index = None
                self._active_call_seq = None

            if eof_hit and done_msg is None:
                if (
                    not owner.is_started()
                    and was_reused
                    and retry_count == 0
                    and not owner.is_cancelled()
                    and not self._stop.is_set()
                    and not self._unit_timed_out
                ):
                    evict_outcome = self._evict_active_worker(
                        time.monotonic() + CLEANUP_SECONDS, force_kill=True
                    )
                    if evict_outcome.state == "closed":
                        retry_count += 1
                        continue
                    self.record_outcome(evict_outcome)
                    owner.outcome = evict_outcome
                    owner.done_event.set()
                    self._fail_lost_units(worker.returncode or 0, worker.stderr_text())
                    return "abort_pack"
                return self._handle_worker_eof(worker, idx, owner, reply)

            assert done_msg is not None
            return self._handle_unit_done(
                worker, handle, directory, reply, owner, done_msg
            )

    def _wait_unit(
        self,
        worker: _PooledLocalWorker,
        idx: int,
        call_seq: int,
        owner: _PooledUnitOwner,
    ) -> tuple[dict[str, Any] | None, bool]:
        done_msg: dict[str, Any] | None = None
        cancel_sent = False
        cancel_escalate_at: float | None = None
        escalated = False
        while True:
            for msg in worker.pop_events():
                if msg.get("started") == call_seq:
                    with self.condition:
                        owner.started = True
                        self._start_timer(idx, call_seq)
                elif msg.get("external") == call_seq:
                    with self.condition:
                        owner.external = True
                elif msg.get("done") == call_seq:
                    done_msg = msg
                    break
            if done_msg is not None:
                return done_msg, False
            if worker.is_eof():
                return None, True

            with self.condition:
                stop_pack = self._stop.is_set()
                timed_out = self._unit_timed_out
                unit_cancelled = owner.cancelled
                unit_deadline = owner.deadline

            if stop_pack or timed_out:
                if not escalated:
                    escalated = True
                    worker.request_kill(time.monotonic() + CLEANUP_SECONDS)
            elif unit_cancelled:
                now = time.monotonic()
                effective_deadline = (
                    unit_deadline
                    if unit_deadline is not None
                    else now + CLEANUP_SECONDS
                )
                if not cancel_sent:
                    cancel_sent = True
                    grace = min(2.0, max(0.2, (effective_deadline - now) * 0.4))
                    cancel_escalate_at = now + grace
                    worker.send({"cancel": call_seq, "timeout": grace})
                elif (
                    not escalated
                    and cancel_escalate_at is not None
                    and now >= cancel_escalate_at
                ):
                    escalated = True
                    worker.request_kill(effective_deadline)

            wait_timeout = 0.05
            if (
                not escalated
                and cancel_escalate_at is not None
                and not (stop_pack or timed_out)
            ):
                wait_timeout = min(
                    wait_timeout, max(0.0, cancel_escalate_at - time.monotonic())
                )
            with self.condition:
                if (
                    not worker._events
                    and not worker.is_eof()
                    and not (self._stop.is_set() and not escalated)
                    and not (self._unit_timed_out and not escalated)
                    and not (owner.cancelled and not cancel_sent)
                ):
                    self.condition.wait(timeout=wait_timeout)

    def _handle_worker_eof(
        self,
        worker: _PooledLocalWorker,
        idx: int,
        owner: _PooledUnitOwner,
        reply: Future[ResultT],
    ) -> Literal["continue", "abort_pack"]:
        deadline = (
            owner.deadline
            if owner.cancelled and owner.deadline is not None
            else time.monotonic() + CLEANUP_SECONDS
        )
        was_cancelled = owner.cancelled or self._stop.is_set() or self._unit_timed_out
        evict_outcome = self._evict_active_worker(
            deadline, force_kill=was_cancelled, cancelled=was_cancelled
        )
        if owner.external:
            evict_outcome = OwnershipOutcome(
                "unknown",
                external=True,
                reason="External command cleanup could not be confirmed after worker exit",
            )
        if owner.cancelled and not self._stop.is_set() and not self._unit_timed_out:
            owner.outcome = evict_outcome
            if not reply.done():
                if evict_outcome.state != "closed":
                    reply.set_exception(
                        CommandOwnershipError(
                            evict_outcome.reason
                            or "Cancelled unit cleanup could not be confirmed"
                        )
                    )
                else:
                    reply.set_exception(CancelledError())
            owner.done_event.set()
            if evict_outcome.state != "closed":
                self.record_outcome(evict_outcome)
                return "abort_pack"
            return "continue"

        if self._stop.is_set() and not self._unit_timed_out:
            owner.outcome = evict_outcome
            if not reply.done():
                if evict_outcome.state != "closed":
                    reply.set_exception(
                        CommandOwnershipError(
                            evict_outcome.reason
                            or "Pack cancellation cleanup could not be confirmed"
                        )
                    )
                else:
                    reply.set_exception(CancelledError())
            owner.done_event.set()
            self.record_outcome(evict_outcome)
            return "abort_pack"

        self.record_outcome(evict_outcome)
        owner.outcome = evict_outcome
        self._fail_lost_units(worker.returncode or 0, worker.stderr_text())
        owner.done_event.set()
        return "abort_pack"

    def _handle_unit_done(
        self,
        worker: _PooledLocalWorker,
        handle: LocalCallHandle[ResultT],
        directory: Path,
        reply: Future[ResultT],
        owner: _PooledUnitOwner,
        done_msg: dict[str, Any],
    ) -> Literal["continue", "abort_pack"]:
        if self._unit_timed_out:
            return self._handle_worker_eof(worker, owner.unit_index, owner, reply)

        unit_state = "closed" if done_msg.get("state") == "closed" else "unknown"
        worker_cancelled = bool(done_msg.get("cancelled"))
        reply_kind = str(done_msg.get("kind") or "error")
        path = directory / "reply.json"
        if (
            not reply.done()
            and not owner.cancelled
            and not worker_cancelled
            and path.exists()
        ):
            try:
                reply.set_result(handle._decode_reply(path.read_bytes()))
            except Exception as error:
                reply.set_exception(error)
        if not reply.done():
            if unit_state != "closed":
                reply.set_exception(CommandOwnershipError())
            elif owner.cancelled or worker_cancelled:
                reply.set_exception(CancelledError())
            else:
                reply.set_exception(
                    CommandOwnershipError(
                        "Pooled worker completed unit without a reply"
                    )
                )

        clean = (
            unit_state == "closed"
            and reply_kind == "success"
            and not owner.cancelled
            and not worker_cancelled
            and not self._stop.is_set()
            and not self._unit_timed_out
        )
        if clean:
            owner.outcome = OwnershipOutcome("closed", external=owner.external)
            owner.done_event.set()
            return "continue"

        deadline = (
            owner.deadline
            if owner.cancelled and owner.deadline is not None
            else time.monotonic() + CLEANUP_SECONDS
        )
        if unit_state != "closed" or reply_kind == "ownership":
            self._evict_active_worker(
                deadline, force_kill=True, cancelled=owner.cancelled
            )
            unknown_outcome = OwnershipOutcome(
                "unknown",
                external=owner.external,
                reason="Pooled unit cleanup could not be confirmed",
            )
            self.record_outcome(unknown_outcome)
            owner.outcome = unknown_outcome
            owner.done_event.set()
            return "abort_pack"

        evict_outcome = self._evict_active_worker(
            deadline, force_kill=False, cancelled=owner.cancelled or worker_cancelled
        )
        effective_outcome = OwnershipOutcome(
            evict_outcome.state,
            external=owner.external or evict_outcome.external,
            reason=evict_outcome.reason,
        )
        owner.outcome = effective_outcome
        owner.done_event.set()
        if effective_outcome.state != "closed":
            self.record_outcome(effective_outcome)
            return "abort_pack"
        if self._stop.is_set():
            return "abort_pack"
        return "continue"

    def run(self) -> None:
        try:
            with self.condition:
                while any(
                    handle not in self.ready and not handle.done()
                    for handle in self.handles
                ):
                    self.condition.wait(0.05)

            pending_units: list[
                tuple[int, LocalCallHandle[ResultT], Path, Future[ResultT]]
            ] = []
            for idx, handle in enumerate(self.handles):
                if handle not in self.ready:
                    continue
                directory, reply = self.ready[handle]
                try:
                    handle._check_cancelled()
                except CancelledError as error:
                    if not reply.done():
                        reply.set_exception(error)
                    self.unit_owners[idx].outcome = OwnershipOutcome("closed")
                    self.unit_owners[idx].done_event.set()
                    continue
                pending_units.append((idx, handle, directory, reply))

            if not pending_units:
                self.record_outcome(OwnershipOutcome("closed"))
                return

            for idx, handle, directory, reply in pending_units:
                status = self._execute_unit(idx, handle, directory, reply)
                if status == "abort_pack":
                    break

            worker = self._detach_active_worker()
            if worker is not None:
                if (
                    self._stop.is_set()
                    or self._unit_timed_out
                    or (self.outcome is not None and self.outcome.state != "closed")
                ):
                    outcome = self.pool.evict_leased(
                        worker,
                        time.monotonic() + CLEANUP_SECONDS,
                        force_kill=True,
                        cancelled=self._stop.is_set() or self._unit_timed_out,
                    )
                    self.record_outcome(outcome)
                else:
                    self.pool.release(worker)
                    self.record_outcome(OwnershipOutcome("closed"))
            elif self.outcome is None:
                self.record_outcome(OwnershipOutcome("closed"))
        except BaseException as error:
            worker = self._detach_active_worker()
            if worker is not None:
                evict_outcome = self.pool.evict_leased(
                    worker,
                    time.monotonic() + CLEANUP_SECONDS,
                    force_kill=True,
                    cancelled=True,
                )
                self.record_outcome(evict_outcome)
            self.fail_pending(error)
        finally:
            self._stop_timer()
            worker = self._detach_active_worker()
            if worker is not None:
                evict_outcome = self.pool.evict_leased(
                    worker,
                    time.monotonic() + CLEANUP_SECONDS,
                    force_kill=True,
                    cancelled=True,
                )
                self.record_outcome(evict_outcome)
            recorded = self.record_outcome(OwnershipOutcome("closed"))
            if self._stop.is_set():
                self.fail_pending(CancelledError())
            else:
                self.fail_pending(
                    CommandOwnershipError("Pooled worker did not complete this unit")
                )
            self._resolve_remaining_units(recorded)
            self._finished.set()


class _LocalWorkerPool:
    """Pipeline-scoped pool of warm local worker processes keyed by isolation profile."""

    def __init__(self, *, max_idle_workers: int = _MAX_IDLE_WORKERS) -> None:
        self._max_idle_workers = max(1, max_idle_workers)
        self._lock = threading.Lock()
        self._idle: dict[_WorkerPoolKey, list[_PooledLocalWorker]] = {}
        self._leased: set[_PooledLocalWorker] = set()
        self._closing_workers: set[_PooledLocalWorker] = set()
        self._closed = threading.Event()
        self._unknown = False

    def _total_idle_unlocked(self) -> int:
        return sum(len(bucket) for bucket in self._idle.values())

    def _pop_oldest_idle_unlocked(self) -> _PooledLocalWorker | None:
        oldest_key: _WorkerPoolKey | None = None
        oldest_idx = -1
        oldest_time = float("inf")
        for key, bucket in self._idle.items():
            for idx, worker in enumerate(bucket):
                if worker.idle_since < oldest_time:
                    oldest_time = worker.idle_since
                    oldest_key = key
                    oldest_idx = idx
        if oldest_key is None:
            return None
        bucket = self._idle[oldest_key]
        worker = bucket.pop(oldest_idx)
        if not bucket:
            del self._idle[oldest_key]
        return worker

    def ownership_state(self) -> OwnershipState:
        """Report UNKNOWN on cleanup failure, PENDING while active/closing, else CLOSED."""
        with self._lock:
            if self._unknown:
                return OwnershipState.UNKNOWN
            if self._leased or self._closing_workers:
                return OwnershipState.PENDING
            return OwnershipState.CLOSED

    def acquire(
        self,
        key: _WorkerPoolKey,
        profile: LocalWorkerProfile,
        working_root: Path,
        *,
        stop_event: threading.Event | None = None,
    ) -> tuple[_PooledLocalWorker, bool]:
        """Check out a matching live idle worker (LIFO) or spawn a fresh one."""
        to_evict: list[_PooledLocalWorker] = []
        with self._lock:
            if self._closed.is_set():
                msg = "Local worker pool is closed"
                raise RuntimeError(msg)
            bucket = self._idle.get(key)
            while bucket:
                candidate = bucket.pop()
                if not bucket:
                    del self._idle[key]
                if candidate.is_alive():
                    self._leased.add(candidate)
                    return candidate, True
                to_evict.append(candidate)
                self._closing_workers.add(candidate)

            if key.native_gpu is not None:
                wanted = set(key.native_gpu.devices)
                for other_key in list(self._idle):
                    if other_key.native_gpu is not None and wanted.intersection(
                        other_key.native_gpu.devices
                    ):
                        detached = self._idle.pop(other_key)
                        to_evict.extend(detached)
                        self._closing_workers.update(detached)

            cap = max(self._max_idle_workers, len(self._leased))
            while self._total_idle_unlocked() > cap:
                oldest = self._pop_oldest_idle_unlocked()
                if oldest is None:
                    break
                to_evict.append(oldest)
                self._closing_workers.add(oldest)

        if to_evict:
            evict_outcome = _close_workers_parallel(
                to_evict, time.monotonic() + CLEANUP_SECONDS
            )
            with self._lock:
                self._closing_workers.difference_update(to_evict)
                if evict_outcome.state != "closed":
                    self._unknown = True
                if self._closed.is_set():
                    msg = "Local worker pool is closed"
                    raise RuntimeError(msg)

        if stop_event is not None and stop_event.is_set():
            raise CancelledError()

        worker = _PooledLocalWorker(key, profile, working_root)
        worker.wait_ready(stop_event=stop_event)

        with self._lock:
            if self._closed.is_set():
                self._closing_workers.add(worker)
            else:
                self._leased.add(worker)
                return worker, False

        outcome = _close_workers_parallel([worker], time.monotonic() + CLEANUP_SECONDS)
        with self._lock:
            self._closing_workers.discard(worker)
            if outcome.state != "closed":
                self._unknown = True
        msg = "Local worker pool is closed"
        raise RuntimeError(msg)

    def release(self, worker: _PooledLocalWorker) -> None:
        """Return a clean worker to the idle pool, enforcing the idle cap."""
        to_close: list[_PooledLocalWorker] = []
        with self._lock:
            self._leased.discard(worker)
            if self._closed.is_set() or not worker.is_alive():
                to_close.append(worker)
                self._closing_workers.add(worker)
            else:
                worker.mark_idle()
                self._idle.setdefault(worker.key, []).append(worker)
                cap = max(self._max_idle_workers, len(self._leased))
                while self._total_idle_unlocked() > cap:
                    oldest = self._pop_oldest_idle_unlocked()
                    if oldest is None:
                        break
                    to_close.append(oldest)
                    self._closing_workers.add(oldest)
        if to_close:
            outcome = _close_workers_parallel(
                to_close, time.monotonic() + CLEANUP_SECONDS
            )
            with self._lock:
                self._closing_workers.difference_update(to_close)
                if outcome.state != "closed":
                    self._unknown = True

    def evict_leased(
        self,
        worker: _PooledLocalWorker,
        deadline: float,
        *,
        force_kill: bool = False,
        cancelled: bool = False,
    ) -> OwnershipOutcome:
        """Evict a leased worker and wait for confirmed OS exit before returning."""
        with self._lock:
            self._leased.discard(worker)
            self._closing_workers.add(worker)
        try:
            if force_kill:
                worker.request_kill(deadline)
            else:
                worker.begin_shutdown()
                grace_deadline = min(
                    deadline, time.monotonic() + _GRACEFUL_SHUTDOWN_SECONDS
                )
                worker._proc_done.wait(
                    timeout=max(0.0, grace_deadline - time.monotonic())
                )
                if not worker._proc_done.is_set():
                    worker.request_kill(deadline)
            outcome = worker.finish_close(deadline, cancelled=cancelled)
        finally:
            with self._lock:
                self._closing_workers.discard(worker)
        if outcome.state != "closed":
            with self._lock:
                self._unknown = True
        return outcome

    def close_idle(self) -> OwnershipState:
        """Close all currently idle workers in parallel without disturbing active leases."""
        with self._lock:
            to_close = [worker for bucket in self._idle.values() for worker in bucket]
            self._idle.clear()
            self._closing_workers.update(to_close)
        if to_close:
            outcome = _close_workers_parallel(
                to_close, time.monotonic() + CLEANUP_SECONDS
            )
            with self._lock:
                self._closing_workers.difference_update(to_close)
                if outcome.state != "closed":
                    self._unknown = True
        return self.ownership_state()

    def close(self) -> OwnershipState:
        """Idempotently close the pool and all remaining workers in parallel."""
        with self._lock:
            self._closed.set()
            idle_workers = [
                worker for bucket in self._idle.values() for worker in bucket
            ]
            self._idle.clear()
            leased_workers = list(self._leased)
            self._leased.clear()
            self._closing_workers.update(idle_workers)
            self._closing_workers.update(leased_workers)
        deadline = time.monotonic() + CLEANUP_SECONDS
        if idle_workers:
            idle_outcome = _close_workers_parallel(idle_workers, deadline)
            with self._lock:
                self._closing_workers.difference_update(idle_workers)
                if idle_outcome.state != "closed":
                    self._unknown = True
        if leased_workers:
            for worker in leased_workers:
                worker.request_kill(deadline)
            for worker in leased_workers:
                outcome = worker.finish_close(deadline, cancelled=True)
                with self._lock:
                    self._closing_workers.discard(worker)
                    if outcome.state != "closed":
                        self._unknown = True
        return self.ownership_state()

    def launch_local_assignments(
        self,
        requests: Sequence[LocalAssignmentRequest],
        *,
        working_root: Path,
        units_per_worker: int,
    ) -> tuple[LocalAssignmentHandle, ...]:
        """Launch pooled sequential process packs with per-unit handles."""
        reject_nested_native_scope()
        if units_per_worker < 1 or not working_root.is_absolute():
            msg = "Packing requires a positive size and absolute owned working root"
            raise ValueError(msg)
        if not requests:
            return ()
        groups = [
            requests[index : index + units_per_worker]
            for index in range(0, len(requests), units_per_worker)
        ]
        for group in groups:
            first = group[0].bindings
            if any(
                item.bindings.worker.digest != first.worker.digest
                or item.bindings.compatibility != first.compatibility
                or item.bindings.launcher != first.launcher
                or item.bindings.native_gpu != first.native_gpu
                for item in group
            ):
                msg = "A process pack requires one worker, transport profile and GPU allocation"
                raise ValueError(msg)
        working_root.mkdir(parents=True, exist_ok=True)
        leases: list[_PooledPackLease[StagedDelivery]] = []
        try:
            for group in groups:
                bindings = group[0].bindings
                key = _WorkerPoolKey.from_bindings(bindings, working_root=working_root)
                factories: tuple[_CallFactory[StagedDelivery], ...] = tuple(
                    partial(
                        LocalAssignmentHandle,
                        request,
                        working_root=working_root,
                    )
                    for request in group
                )
                leases.append(
                    _PooledPackLease(
                        self,
                        key,
                        bindings.worker_profile,
                        factories,
                        working_root,
                        bindings.time_limit_seconds,
                    )
                )
        except BaseException as error:
            deadline = time.monotonic() + CLEANUP_SECONDS
            outcomes = tuple(lease.abort(error, deadline) for lease in leases)
            handles = tuple(handle for lease in leases for handle in lease.handles)
            owners: tuple[WorkerOwner, ...] = tuple(leases)
            if isinstance(error, LocalPackStartupError):
                outcomes += error.transport_outcomes
                handles += error.handles
                owners += error.worker_owners
            elif isinstance(error, CommandOwnershipError):
                outcomes += (error.cleanup_outcome,)
            raise LocalPackStartupError(handles, outcomes, owners) from error
        return cast(
            tuple[LocalAssignmentHandle, ...],
            tuple(handle for lease in leases for handle in lease.handles),
        )
