"""Pack sequential calls into one qualified interpreter with a JSON-lines socketpair."""

from __future__ import annotations

import argparse
import contextlib
import contextvars
import gc
import json
import os
import queue
import shutil
import signal
import socket
import sys
import tempfile
import threading
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from concurrent.futures import CancelledError, Future
from concurrent.futures import TimeoutError as FutureTimeout
from datetime import timedelta
from functools import partial
from pathlib import Path
from typing import Any, Literal, Protocol, cast

from pydantic import BaseModel, ConfigDict

from artisan.execution.assignment_reply import AssignmentReply
from artisan.execution.compute.prepared import freeze_runtime_injections
from artisan.execution.environments.observed_worker import (
    apply_observed_worker_config,
    write_observed_worker_config,
)
from artisan.execution.exceptions import WorkerExitError
from artisan.execution.local_call import (
    CallCommandOwner,
    InertLocalCallHandle,
    InertWorkerCall,
    LocalCallHandle,
    LocalCallStartupError,
    _write_private,
)
from artisan.execution.local_profile import LocalWorkerProfile
from artisan.execution.local_worker import LocalAssignmentHandle, LocalAssignmentRequest
from artisan.execution.worker_reply import execute_call_directory
from artisan.schemas.execution.assignment import StagedDelivery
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
from artisan.utils.configuration_secrets import validate_public_env
from artisan.utils.external_tools import redact_values

_OUTPUT_LINES = 20
_OUTPUT_CHARACTERS = 2000


class _UnitEntry(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    unit_index: int
    directory: Path


class LocalPackStartupError[ResultT](RuntimeError):
    """Keep unit handles and transport evidence after partially started submission."""

    def __init__(
        self,
        handles: tuple[LocalCallHandle[ResultT], ...],
        transport_outcomes: tuple[OwnershipOutcome, ...],
        worker_owners: tuple[WorkerOwner, ...] = (),
    ) -> None:
        super().__init__(
            "Local pack startup failed; affected unit handles are retained"
        )
        self.handles = handles
        self.transport_outcomes = transport_outcomes
        self.worker_owners = worker_owners


class _CallFactory[ResultT](Protocol):
    def __call__(
        self,
        *,
        dispatch: Callable[[LocalCallHandle[ResultT], Path], ResultT],
        worker_owner: WorkerOwner,
        unit_owner: CallCommandOwner,
    ) -> LocalCallHandle[ResultT]: ...


class _PackedUnitOwner:
    """Per-unit lifecycle and cancellation state coordinated over the pack socketpair."""

    def __init__(self, pack: _LocalPack[Any], unit_index: int) -> None:
        self._pack = pack
        self.unit_index = unit_index
        self.started = False
        self.cancelled = False
        self.external = False
        self.deadline: float | None = None
        self.outcome: OwnershipOutcome | None = None
        self.done_event = threading.Event()

    def request_close(self, deadline: float) -> None:
        self._pack.cancel_unit(self.unit_index, deadline)

    def finish(self, deadline: float) -> OwnershipOutcome:
        effective = (
            min(self.deadline, deadline) if self.deadline is not None else deadline
        )
        self.done_event.wait(timeout=max(0.0, effective - time.monotonic()))
        if self.done_event.is_set() and self.outcome is not None:
            return self.outcome
        return OwnershipOutcome("unknown", reason="Packed unit cleanup timed out")


def _send_json_line(
    sock: socket.socket, lock: threading.Lock, message: dict[str, Any]
) -> bool:
    payload = (json.dumps(message) + "\n").encode("utf-8")
    with lock:
        try:
            sock.sendall(payload)
        except OSError:
            return False
        return True


def _iter_json_lines(sock: socket.socket) -> Iterator[dict[str, Any]]:
    buf = bytearray()
    while True:
        try:
            chunk = sock.recv(65536)
        except OSError:
            break
        if not chunk:
            break
        buf.extend(chunk)
        while (idx := buf.find(b"\n")) != -1:
            raw = bytes(buf[:idx])
            del buf[: idx + 1]
            if not raw:
                continue
            with contextlib.suppress(UnicodeDecodeError, json.JSONDecodeError):
                msg = json.loads(raw.decode("utf-8"))
                if isinstance(msg, dict):
                    yield msg


class _LocalPack[ResultT]:
    """Own the shared packed worker transport; each handle owns one unit's lifecycle."""

    def __init__(
        self,
        profile: LocalWorkerProfile,
        factories: Sequence[_CallFactory[ResultT]],
        working_root: Path,
        runtime_env: Mapping[str, str],
        time_limit_seconds: int | None,
    ) -> None:
        self.profile = profile
        self.runtime_env = runtime_env
        self.time_limit_seconds = time_limit_seconds
        self.directory = Path(
            tempfile.mkdtemp(prefix="artisan-pack-", dir=working_root)
        )
        self._scope = CommandScope()
        self.ready: dict[LocalCallHandle[ResultT], tuple[Path, Future[ResultT]]] = {}
        self.condition = threading.Condition()
        self.cleanup_lock = threading.Lock()
        self._send_lock = threading.Lock()
        self._control_sock: socket.socket | None = None
        self.handles: list[LocalCallHandle[ResultT]] = []
        self._handles_by_index: dict[int, LocalCallHandle[ResultT]] = {}
        self.unit_owners: list[_PackedUnitOwner] = []
        self.failed: BaseException | None = None
        self.outcome: OwnershipOutcome | None = None
        self.current_unit: LocalCallHandle[ResultT] | None = None
        self.unit_timer: threading.Timer | None = None
        self.timed_out = False
        self._thread: threading.Thread | None = None
        self._finished = threading.Event()
        self._stop = threading.Event()
        try:
            for unit_index, factory in enumerate(factories):
                owner = _PackedUnitOwner(self, unit_index)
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
            self._thread = threading.Thread(target=self.run, name="artisan-local-pack")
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
        """Keep the transport pending after individual unit replies arrive."""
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

    def request_close(self, deadline: float) -> None:
        """Close the whole worker only when its controller cancels the pack."""
        self._stop.set()
        if self.ownership_state() != OwnershipState.CLOSED:
            self._scope.request_close(deadline)

    def cancel_unit(self, unit_index: int, deadline: float) -> None:
        """Cancel one unit: skip queued units immediately, or notify active worker."""
        sock: socket.socket | None = None
        with self.condition:
            unit_owner = self.unit_owners[unit_index]
            unit_owner.cancelled = True
            unit_owner.deadline = (
                min(unit_owner.deadline, deadline)
                if unit_owner.deadline is not None
                else deadline
            )
            if unit_owner.done_event.is_set():
                return
            if not unit_owner.started:
                unit_owner.outcome = OwnershipOutcome("closed")
                unit_owner.done_event.set()
                handle = self._handles_by_index.get(unit_index)
                if handle is None and unit_index < len(self.handles):
                    handle = self.handles[unit_index]
                if handle is not None and handle in self.ready:
                    _dir, reply = self.ready[handle]
                    if not reply.done():
                        reply.set_exception(CancelledError())
                return
            sock = self._control_sock
        if sock is not None:
            _send_json_line(
                sock,
                self._send_lock,
                {
                    "cancel": unit_index,
                    "timeout": max(0.0, deadline - time.monotonic()),
                },
            )

    def abort(self, error: BaseException, deadline: float) -> OwnershipOutcome:
        """Close owned work within one deadline, retaining unsettled unit handles."""
        self._stop.set()
        failed = False
        for handle in self.handles:
            try:
                failed |= handle.cancel().status == CancellationStatus.UNKNOWN
            except BaseException:
                failed = True
        self.fail_pending(error)
        try:
            self._scope.request_close(deadline)
            outcome = self._scope.finish(deadline, cancelled=True)
        except BaseException:
            outcome = OwnershipOutcome("unknown", reason="Pack startup cleanup failed")
        self._resolve_remaining_units(outcome)
        for handle in self.handles:
            try:
                handle.result(timeout=max(0, deadline - time.monotonic()))
            except FutureTimeout:
                break
            except BaseException:
                pass
        running = self._thread is not None and self._thread.ident is not None
        if running and not self._finished.wait(max(0, deadline - time.monotonic())):
            failed = True
        if failed:
            outcome = OwnershipOutcome(
                "unknown", reason="Pack startup cleanup unsettled"
            )
        if outcome.state == "closed" and not running:
            try:
                self.remove_directory()
            except OSError:
                outcome = OwnershipOutcome(
                    "unknown", reason="Pack scratch cleanup failed"
                )
        outcome = self.record_outcome(outcome)
        if not running:
            self._finished.set()
        return outcome

    def _resolve_remaining_units(self, outcome: OwnershipOutcome) -> None:
        with self.condition:
            for owner in self.unit_owners:
                if not owner.done_event.is_set():
                    owner.outcome = outcome
                    owner.done_event.set()

    def remove_directory(self) -> None:
        with self.cleanup_lock:
            if self.directory.exists():
                shutil.rmtree(self.directory)

    def dispatch(self, handle: LocalCallHandle[ResultT], directory: Path) -> ResultT:
        reply: Future[ResultT] = Future()
        with self.condition:
            if self.failed is not None:
                raise self.failed
            owner = handle._owner
            if isinstance(owner, _PackedUnitOwner):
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

    def start_unit(self, unit_index: int) -> Literal["allow", "skip_cancelled", "stop"]:
        """Admit a unit before the worker loads it, starting its per-unit timer."""
        with self.condition:
            owner = self.unit_owners[unit_index]
            if self.timed_out or self._stop.is_set():
                return "stop"
            if owner.cancelled:
                if not owner.done_event.is_set():
                    owner.outcome = OwnershipOutcome("closed")
                    owner.done_event.set()
                return "skip_cancelled"
            owner.started = True
            self.current_unit = self.handles[unit_index]
            self.start_timer(self.current_unit)
            return "allow"

    def start_timer(self, handle: LocalCallHandle[ResultT]) -> None:
        self.stop_timer()
        if self.time_limit_seconds is not None:
            self.unit_timer = threading.Timer(
                self.time_limit_seconds, self.time_out, (handle,)
            )
            self.unit_timer.start()

    def stop_timer(self) -> None:
        with self.condition:
            if self.unit_timer is not None:
                self.unit_timer.cancel()

    def time_out(self, handle: LocalCallHandle[ResultT]) -> None:
        """Close a worker whose unit is over the limit, or that outlives its last unit."""
        with self.condition:
            if handle is not self.current_unit:
                return
            self.collect()
            waiting = [
                item
                for item, (_directory, reply) in self.ready.items()
                if not reply.done()
            ]
            if waiting and handle not in waiting:
                self.start_timer(handle)
                return
            self.timed_out = bool(waiting)
        self._scope.request_close(time.monotonic() + CLEANUP_SECONDS)

    def _serve_control(self, sock: socket.socket) -> None:
        for msg in _iter_json_lines(sock):
            if "start" in msg:
                unit = int(msg["start"])
                decision = self.start_unit(unit)
                if decision == "allow":
                    reply_msg: dict[str, Any] = {"allow": True, "unit": unit}
                elif decision == "skip_cancelled":
                    reply_msg = {"skip_cancelled": True, "unit": unit}
                else:
                    reply_msg = {"stop": True, "unit": unit}
                _send_json_line(sock, self._send_lock, reply_msg)
            elif "external" in msg:
                unit = int(msg["external"])
                with self.condition:
                    self.unit_owners[unit].external = True
            elif "done" in msg:
                unit = int(msg["done"])
                state = "closed" if msg.get("state") == "closed" else "unknown"
                self._complete_unit(unit, state, cancelled=bool(msg.get("cancelled")))

    def _complete_unit(self, unit_index: int, state: str, *, cancelled: bool) -> None:
        with self.condition:
            handle = self.handles[unit_index]
            owner = self.unit_owners[unit_index]
            if not self.timed_out:
                self.collect()
            if handle in self.ready:
                _dir, reply = self.ready[handle]
                if not reply.done():
                    if state != "closed":
                        reply.set_exception(CommandOwnershipError())
                    elif owner.cancelled:
                        reply.set_exception(CancelledError())
            owner.outcome = OwnershipOutcome(
                "closed" if state == "closed" else "unknown",
                external=owner.external,
            )
            owner.done_event.set()

    def _has_lost_external_unit(self) -> bool:
        with self.condition:
            return any(
                owner.external and not owner.done_event.is_set()
                for owner in self.unit_owners
            )

    def fail_lost_units(self, returncode: int, error_output: str) -> None:
        """Tell each unit without a reply why, and whether its work had begun."""
        cause = (
            f"time_limit exceeded ({timedelta(seconds=self.time_limit_seconds)})"
            if self.timed_out and self.time_limit_seconds is not None
            else _exit_cause(returncode)
        )
        sensitive_values = tuple(
            value for handle in self.handles for value in handle.sensitive_values
        )
        lines = redact_values(error_output, sensitive_values).splitlines()
        output = "\n".join(lines[-_OUTPUT_LINES:])[-_OUTPUT_CHARACTERS:]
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

    def collect(self, _line: str = "") -> None:
        """Read finished replies. After a time-out, a late reply no longer counts."""
        with self.condition:
            if self.timed_out:
                return
            for handle, (directory, reply) in self.ready.items():
                path = directory / "reply.json"
                if reply.done() or not path.exists():
                    continue
                try:
                    reply.set_result(handle._decode_reply(path.read_bytes()))
                except Exception as error:
                    reply.set_exception(error)

    def run(self) -> None:
        process: ManagedProcess | None = None
        ctrl_sock: socket.socket | None = None
        worker_sock: socket.socket | None = None
        control_thread: threading.Thread | None = None
        stderr = ""
        try:
            with self.condition:
                while any(
                    handle not in self.ready and not handle.done()
                    for handle in self.handles
                ):
                    self.condition.wait(0.05)
            entries: list[_UnitEntry] = []
            for idx, handle in enumerate(self.handles):
                if handle not in self.ready:
                    continue
                directory, reply = self.ready[handle]
                try:
                    handle._check_cancelled()
                except CancelledError as error:
                    reply.set_exception(error)
                    self.unit_owners[idx].outcome = OwnershipOutcome("closed")
                    self.unit_owners[idx].done_event.set()
                    continue
                entries.append(_UnitEntry(unit_index=idx, directory=directory))
            if not entries:
                return
            index = self.directory / "units.json"
            _write_private(
                index,
                json.dumps(
                    [entry.model_dump(mode="json") for entry in entries]
                ).encode(),
            )
            environment = self.profile.environment(
                self.directory / "launcher", self.runtime_env
            )
            if self._stop.is_set():
                raise CancelledError()
            ctrl_sock, worker_sock = socket.socketpair()
            os.set_inheritable(worker_sock.fileno(), True)
            observed_config = write_observed_worker_config(
                self.directory, self.profile.worker
            )
            raw_command = [
                "python",
                "-I",
                "-m",
                __name__,
                str(index),
                "--control-fd",
                str(worker_sock.fileno()),
            ]
            if observed_config is not None:
                raw_command.extend(["--observed-config", str(observed_config)])
            command = environment.wrap_command(raw_command)
            variables = environment.prepare_env()
            if self._stop.is_set():
                raise CancelledError()
            with self.condition:
                self._control_sock = ctrl_sock
            control_thread = threading.Thread(
                target=self._serve_control,
                args=(ctrl_sock,),
                name="artisan-pack-control",
                daemon=True,
            )
            control_thread.start()
            try:
                process = ManagedProcess(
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
            try:
                _stdout, stderr = process.communicate(decode_errors="replace")
            except CancelledError:
                if not self.timed_out and not all(
                    reply.done() for _dir, reply in self.ready.values()
                ):
                    raise
            if control_thread is not None:
                control_thread.join(timeout=CLEANUP_SECONDS)
            self.collect()
            if not all(reply.done() for _directory, reply in self.ready.values()):
                self._scope.request_close(time.monotonic() + CLEANUP_SECONDS)
                self.fail_lost_units(process.returncode or 0, stderr)
        except BaseException as error:
            self._scope.request_close(time.monotonic() + CLEANUP_SECONDS)
            if process is not None:
                process.interrupt(error)
            self.fail_pending(error)
        finally:
            try:
                with self.condition:
                    self._control_sock = None
                if worker_sock is not None:
                    with contextlib.suppress(OSError):
                        worker_sock.close()
                if ctrl_sock is not None:
                    with contextlib.suppress(OSError):
                        ctrl_sock.close()
                if control_thread is not None and control_thread.is_alive():
                    control_thread.join(timeout=1.0)
                self.stop_timer()
                self.finish_transport(process)
            finally:
                self.fail_pending(
                    CommandOwnershipError("Packed worker did not complete this unit")
                )
                self._finished.set()

    def finish_transport(self, process: ManagedProcess | None) -> None:
        """Publish closure only after transport collection and scratch removal."""
        lost_external = self._has_lost_external_unit()
        failed = False
        try:
            if process is not None:
                process.dispose()
        except BaseException:
            failed = True
        try:
            outcome = self._scope.finish(time.monotonic() + CLEANUP_SECONDS)
            if lost_external:
                outcome = OwnershipOutcome(
                    "unknown",
                    external=True,
                    reason="External command cleanup could not be confirmed after worker exit",
                )
            with self.condition:
                if outcome.state == "closed" and (
                    self.outcome is None or self.outcome.state != "unknown"
                ):
                    self.remove_directory()
        except BaseException:
            failed = True
        if failed:
            outcome = OwnershipOutcome(
                "unknown", reason="Pack transport cleanup failed"
            )
        recorded = self.record_outcome(outcome)
        self._resolve_remaining_units(recorded)


def _exit_cause(returncode: int) -> str:
    """Name how a worker ended, including a signal that a launcher reports as a code."""
    number = -returncode if returncode < 0 else returncode - 128
    name = signal.Signals(number).name if number in set(signal.Signals) else None
    if returncode < 0:
        return f"worker killed by {name or f'signal {number}'}"
    return f"worker exited with code {returncode}" + (f" ({name})" if name else "")


def launch_local_assignments(
    requests: Sequence[LocalAssignmentRequest],
    *,
    working_root: Path,
    units_per_worker: int,
) -> tuple[LocalAssignmentHandle, ...]:
    """Launch real sequential process packs while retaining separate unit handles.

    Each pack requires identical worker and transport profiles; tool targets may
    differ. A running native Python phase cannot be forcibly cancelled alone in
    a shared interpreter. Its cancellation remains unresolved until it returns.
    A unit that runs past its bindings' time limit closes its whole worker.
    """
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
    factories: list[
        tuple[LocalWorkerProfile, tuple[_CallFactory[StagedDelivery], ...]]
    ] = []
    for group in groups:
        factories.append(
            (
                group[0].bindings.worker_profile,
                tuple(
                    partial(
                        LocalAssignmentHandle,
                        request,
                        working_root=working_root,
                    )
                    for request in group
                ),
            )
        )
    return cast(
        tuple[LocalAssignmentHandle, ...],
        _launch_packs(
            factories,
            working_root,
            time_limit_seconds=requests[0].bindings.time_limit_seconds,
        ),
    )


def launch_inert_calls(
    calls: Sequence[InertWorkerCall],
    profile: LocalWorkerProfile,
    *,
    working_root: Path,
    runtime_env: Mapping[str, str] | None = None,
    public_runtime_env: tuple[str, ...] = (),
    preserve_working: bool = False,
) -> tuple[InertLocalCallHandle, ...]:
    """Run one ordered pack of inert calls under independent unit owners.

    The profile selects node-local activation. Each trusted call must separately
    verify its admitted provider/scientific software. No installation or live
    payload decoding happens in this launcher. Native Python cannot be forcibly
    cancelled per unit while sharing an interpreter; whole-worker closure is
    available through each handle's retained worker owner.
    """
    reject_nested_native_scope()
    injections = freeze_runtime_injections(runtime_env or {})
    validate_public_env(injections, public_runtime_env)
    if not working_root.is_absolute():
        msg = "Inert packing requires an absolute owned working root"
        raise ValueError(msg)
    if any(call.header.compatibility != profile.worker.compatibility for call in calls):
        msg = "An inert process pack requires the exact qualified worker compatibility"
        raise ValueError(msg)
    if not calls:
        return ()
    factories: tuple[_CallFactory[bytes], ...] = tuple(
        partial(
            InertLocalCallHandle,
            call,
            profile,
            working_root=working_root,
            runtime_env=injections,
            public_runtime_env=public_runtime_env,
            preserve_working=preserve_working,
        )
        for call in calls
    )
    return cast(
        tuple[InertLocalCallHandle, ...],
        _launch_packs(((profile, factories),), working_root, runtime_env=injections),
    )


def _launch_packs[ResultT](
    groups: Sequence[tuple[LocalWorkerProfile, Sequence[_CallFactory[ResultT]]]],
    working_root: Path,
    *,
    runtime_env: Mapping[str, str] | None = None,
    time_limit_seconds: int | None = None,
) -> tuple[LocalCallHandle[ResultT], ...]:
    working_root.mkdir(parents=True, exist_ok=True)
    packs: list[_LocalPack[ResultT]] = []
    try:
        for profile, factories in groups:
            packs.append(
                _LocalPack(
                    profile,
                    factories,
                    working_root,
                    runtime_env or {},
                    time_limit_seconds,
                )
            )
    except BaseException as error:
        deadline = time.monotonic() + CLEANUP_SECONDS
        outcomes = tuple(pack.abort(error, deadline) for pack in packs)
        handles = tuple(handle for pack in packs for handle in pack.handles)
        owners: tuple[WorkerOwner, ...] = tuple(packs)
        if isinstance(error, LocalPackStartupError):
            outcomes += error.transport_outcomes
            handles += error.handles
            owners += error.worker_owners
        elif isinstance(error, CommandOwnershipError):
            outcomes += (error.cleanup_outcome,)
        raise LocalPackStartupError(handles, outcomes, owners) from error
    return tuple(handle for pack in packs for handle in pack.handles)


def _reply_kind(encoded: bytes) -> str:
    try:
        return AssignmentReply.model_validate_json(encoded).kind
    except ValueError:
        return "error"


def _reply_is_ownership_error(encoded: bytes) -> bool:
    return _reply_kind(encoded) == "ownership"


def _restore_worker_state(
    base_cwd: str, base_environ: dict[str, str], base_sys_path: list[str]
) -> None:
    os.chdir(base_cwd)
    for key in list(os.environ):
        if key not in base_environ:
            del os.environ[key]
    for key, value in base_environ.items():
        if os.environ.get(key) != value:
            os.environ[key] = value
    sys.path[:] = base_sys_path
    tempfile.tempdir = None


def _release_worker_memory() -> None:
    gc.collect()
    torch = sys.modules.get("torch")
    if torch is None:
        return
    cuda = getattr(torch, "cuda", None)
    if cuda is None:
        return
    with contextlib.suppress(Exception):
        if cuda.is_available() and cuda.is_initialized():
            cuda.empty_cache()


def _run_pool_worker(control_fd: int, *, allow_unpackaged: bool) -> None:
    """Serve sequential pooled calls over a JSON-lines socketpair until shutdown."""
    sock = socket.socket(fileno=control_fd)
    os.set_inheritable(sock.fileno(), False)

    base_cwd = os.getcwd()
    base_environ = dict(os.environ)
    base_sys_path = list(sys.path)
    base_context = contextvars.copy_context()

    state_lock = threading.Lock()
    send_lock = threading.Lock()
    work_queue: queue.Queue[tuple[int, Path] | None] = queue.Queue()
    active_scopes: dict[int, CommandScope] = {}
    cancelled_seqs: set[int] = set()

    def _make_external_hook(call_seq: int) -> Callable[[], None]:
        def _notify() -> None:
            _send_json_line(sock, send_lock, {"external": call_seq})

        return _notify

    def _read_control() -> None:
        try:
            for msg in _iter_json_lines(sock):
                if "run" in msg and "directory" in msg:
                    work_queue.put((int(msg["run"]), Path(str(msg["directory"]))))
                elif "cancel" in msg:
                    call_seq = int(msg["cancel"])
                    timeout = float(msg.get("timeout", CLEANUP_SECONDS))
                    with state_lock:
                        cancelled_seqs.add(call_seq)
                        scope = active_scopes.get(call_seq)
                    if scope is not None:
                        scope.request_close(time.monotonic() + timeout)
                elif msg.get("shutdown"):
                    work_queue.put(None)
                    break
        finally:
            work_queue.put(None)
            deadline = time.monotonic() + CLEANUP_SECONDS
            with state_lock:
                scopes = list(active_scopes.values())
            for scope in scopes:
                scope.request_close(deadline)

    reader = threading.Thread(
        target=_read_control, name="artisan-pool-worker-control", daemon=True
    )
    reader.start()
    try:
        if not _send_json_line(sock, send_lock, {"ready": True, "pid": os.getpid()}):
            return
        while True:
            item = work_queue.get()
            if item is None:
                break
            call_seq, directory = item
            with state_lock:
                if call_seq in cancelled_seqs:
                    cancelled_seqs.discard(call_seq)
                    _send_json_line(
                        sock,
                        send_lock,
                        {
                            "done": call_seq,
                            "state": "closed",
                            "cancelled": True,
                            "kind": "cancelled",
                        },
                    )
                    break
                unit_scope = CommandScope()
                unit_scope._on_external = _make_external_hook(call_seq)
                active_scopes[call_seq] = unit_scope

            if not _send_json_line(sock, send_lock, {"started": call_seq}):
                with state_lock:
                    active_scopes.pop(call_seq, None)
                    cancelled_seqs.discard(call_seq)
                unit_scope.finish(time.monotonic() + CLEANUP_SECONDS, cancelled=True)
                break

            encoded: bytes | None = None
            unknown = False
            restore_failed = False
            reply_kind = "error"
            try:
                encoded = base_context.copy().run(
                    execute_call_directory,
                    directory,
                    scope=unit_scope,
                    allow_unpackaged_applications=allow_unpackaged,
                )
                reply_kind = _reply_kind(encoded)
                if reply_kind == "ownership":
                    unknown = True
            except CancelledError:
                reply_kind = "cancelled"
            except CommandOwnershipError:
                unknown = True
                reply_kind = "ownership"
            finally:
                outcome = unit_scope.finish(
                    unit_scope.deadline or time.monotonic() + CLEANUP_SECONDS,
                    cancelled=unit_scope.cancelled,
                )
                if outcome.state != "closed":
                    unknown = True
                try:
                    _restore_worker_state(base_cwd, base_environ, base_sys_path)
                except OSError:
                    restore_failed = True
                with state_lock:
                    active_scopes.pop(call_seq, None)
                    cancelled_seqs.discard(call_seq)

            if encoded is not None and not unit_scope.cancelled:
                temporary = directory / "reply.pending"
                _write_private(temporary, encoded)
                temporary.replace(directory / "reply.json")

            state = "unknown" if unknown else "closed"
            stay_warm = (
                state == "closed"
                and not unit_scope.cancelled
                and reply_kind == "success"
                and not restore_failed
            )
            if stay_warm:
                _release_worker_memory()
            _send_json_line(
                sock,
                send_lock,
                {
                    "done": call_seq,
                    "state": state,
                    "cancelled": unit_scope.cancelled,
                    "kind": reply_kind,
                },
            )
            if not stay_warm:
                break
    finally:
        with contextlib.suppress(OSError):
            sock.shutdown(socket.SHUT_RDWR)
        with contextlib.suppress(OSError):
            sock.close()
        reader.join(timeout=1.0)


def main() -> None:
    """Run sequential packed units coordinated over a bidirectional JSON-lines socketpair."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("index", type=Path, nargs="?", default=None)
    parser.add_argument("--pool", action="store_true")
    parser.add_argument("--control-fd", type=int, required=True)
    parser.add_argument("--observed-config", type=Path, default=None)
    args = parser.parse_args()
    allow_unpackaged = apply_observed_worker_config(args.observed_config)

    if args.pool:
        _run_pool_worker(args.control_fd, allow_unpackaged=allow_unpackaged)
        return
    if args.index is None:
        parser.error("index is required unless --pool is set")

    entries = [
        _UnitEntry.model_validate(value)
        for value in json.loads(args.index.read_bytes())
    ]
    sock = socket.socket(fileno=args.control_fd)
    os.set_inheritable(sock.fileno(), False)

    scopes = {entry.unit_index: CommandScope() for entry in entries}
    start_events = {entry.unit_index: threading.Event() for entry in entries}
    start_decisions: dict[int, Literal["allow", "skip", "stop"]] = {}
    send_lock = threading.Lock()
    closed = threading.Event()

    def _make_external_hook(idx: int) -> Callable[[], None]:
        def _notify() -> None:
            _send_json_line(sock, send_lock, {"external": idx})

        return _notify

    for unit_index, scope in scopes.items():
        scope._on_external = _make_external_hook(unit_index)

    def _read_control() -> None:
        try:
            for msg in _iter_json_lines(sock):
                if msg.get("allow") and "unit" in msg:
                    unit = int(msg["unit"])
                    start_decisions[unit] = "allow"
                    if unit in start_events:
                        start_events[unit].set()
                elif msg.get("skip_cancelled") and "unit" in msg:
                    unit = int(msg["unit"])
                    start_decisions[unit] = "skip"
                    if unit in start_events:
                        start_events[unit].set()
                elif msg.get("stop") and "unit" in msg:
                    unit = int(msg["unit"])
                    start_decisions[unit] = "stop"
                    if unit in start_events:
                        start_events[unit].set()
                elif "cancel" in msg:
                    unit = int(msg["cancel"])
                    timeout = float(msg.get("timeout", CLEANUP_SECONDS))
                    if unit in scopes:
                        scopes[unit].request_close(time.monotonic() + timeout)
        finally:
            closed.set()
            for unit, event in start_events.items():
                start_decisions.setdefault(unit, "stop")
                event.set()
            deadline = time.monotonic() + CLEANUP_SECONDS
            for scope in scopes.values():
                scope.request_close(deadline)

    reader = threading.Thread(
        target=_read_control, name="artisan-pack-worker-control", daemon=True
    )
    reader.start()
    try:
        for entry in entries:
            unit = entry.unit_index
            if not _send_json_line(sock, send_lock, {"start": unit}):
                break
            start_events[unit].wait()
            decision = start_decisions.get(unit, "stop")
            if closed.is_set() or decision == "stop":
                break
            if decision == "skip":
                scopes[unit].finish(time.monotonic() + CLEANUP_SECONDS, cancelled=True)
                _send_json_line(
                    sock,
                    send_lock,
                    {"done": unit, "state": "closed", "cancelled": True},
                )
                continue

            unit_scope = scopes[unit]
            encoded: bytes | None = None
            unknown = False
            try:
                encoded = execute_call_directory(
                    entry.directory,
                    scope=unit_scope,
                    allow_unpackaged_applications=allow_unpackaged,
                )
                if _reply_is_ownership_error(encoded):
                    unknown = True
            except CancelledError:
                pass
            except CommandOwnershipError:
                unknown = True
            finally:
                outcome = unit_scope.finish(
                    unit_scope.deadline or time.monotonic() + CLEANUP_SECONDS,
                    cancelled=unit_scope.cancelled,
                )
                if outcome.state != "closed":
                    unknown = True

            if encoded is not None and not unit_scope.cancelled:
                temporary = entry.directory / "reply.pending"
                _write_private(temporary, encoded)
                temporary.replace(entry.directory / "reply.json")
            _send_json_line(
                sock,
                send_lock,
                {
                    "done": unit,
                    "state": "unknown" if unknown else "closed",
                    "cancelled": unit_scope.cancelled,
                },
            )
    finally:
        with contextlib.suppress(OSError):
            sock.shutdown(socket.SHUT_RDWR)
        with contextlib.suppress(OSError):
            sock.close()
        reader.join(timeout=1.0)


if __name__ == "__main__":
    main()
