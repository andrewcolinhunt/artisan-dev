"""In-process command scopes and per-command process-tree supervision."""

from __future__ import annotations

import codecs
import contextlib
import io
import json
import locale
import os
import select
import selectors
import socket
import subprocess
import sys
import threading
import time
from collections import deque
from collections.abc import Callable, Iterator
from concurrent.futures import CancelledError
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any, Literal

from artisan.errors import ArtisanError, ErrorCode
from artisan.utils._command_tree import CLEANUP_SECONDS, POLL_SECONDS, TERM_SECONDS
from artisan.utils._docker_supervisor import DOCKER_TERM_SECONDS

__all__ = [
    "CLEANUP_SECONDS",
    "DOCKER_TERM_SECONDS",
    "POLL_SECONDS",
    "TERM_SECONDS",
    "CommandOwnershipError",
    "CommandScope",
    "ManagedProcess",
    "OwnershipOutcome",
]

_UNKNOWN = "Managed command cleanup could not be confirmed; workspace retained"
_TERMINAL = frozenset({"closed", "unknown", "launch_failed"})


def _append_bounded(
    chunks: deque[str], total: int, value: str, limit: int | None
) -> int:
    """Append decoded text, optionally retaining only the trailing ``limit`` characters."""
    if not value:
        return total
    if limit is None:
        chunks.append(value)
        return total + len(value)
    if len(value) >= limit:
        chunks.clear()
        chunks.append(value[-limit:])
        return limit
    chunks.append(value)
    total += len(value)
    while total > limit and chunks:
        excess = total - limit
        head = chunks[0]
        if len(head) <= excess:
            chunks.popleft()
            total -= len(head)
        else:
            chunks[0] = head[excess:]
            total = limit
    return total


class CommandOwnershipError(ArtisanError):
    """Managed work lacks sufficient ownership evidence for safe publication."""

    def __init__(self, message: str = _UNKNOWN) -> None:
        super().__init__(
            code=ErrorCode.OP_EXECUTE_FAILED,
            message=message,
            error_type="compute",
        )
        self.cleanup_outcome = OwnershipOutcome("unknown", reason=message)
        self.cleanup_deadline: float | None = None


@dataclass(frozen=True)
class OwnershipOutcome:
    """Transient host-cleanup outcome, independent of runner acknowledgements."""

    state: Literal["pending", "closed", "unknown"]
    external: bool = False
    reason: str | None = None


@dataclass
class _ObservedCleanup:
    uncertain: bool = False


_observed_cleanup: _ObservedCleanup | None = None
_current: CommandScope | None = None
_unit_scope: CommandScope | None = None
_scope_lock = threading.RLock()
_thread_scope: ContextVar[CommandScope | None] = ContextVar(
    "artisan_thread_command_scope", default=None
)
_diagnostic_invocation: ContextVar[int | None] = ContextVar(
    "command_invocation", default=None
)
_diagnostic_tool: ContextVar[Any] = ContextVar("command_tool", default=None)


@contextlib.contextmanager
def observe_command_cleanup() -> Iterator[None]:
    """Retain unresolved cleanup across a synchronous chain of direct calls."""
    global _observed_cleanup  # noqa: PLW0603
    if _observed_cleanup is not None:
        yield
        return
    observation = _ObservedCleanup()
    _observed_cleanup = observation
    try:
        yield
    except BaseException as error:
        if observation.uncertain and _UNKNOWN not in getattr(error, "__notes__", ()):
            error.add_note(_UNKNOWN)
        raise
    finally:
        _observed_cleanup = None


def _check_observed_cleanup() -> None:
    if _observed_cleanup is not None and _observed_cleanup.uncertain:
        raise CommandOwnershipError(_UNKNOWN)


def _active_scope() -> CommandScope | None:
    return _thread_scope.get() or _current or _unit_scope


def has_command_scope() -> bool:
    """Report whether an active in-process command scope exists."""
    return _active_scope() is not None


def reject_nested_native_scope() -> None:
    """Reject nested native worker startup while inside a managed command scope."""
    if has_command_scope():
        msg = "Nested native execution inside managed work is unsupported"
        raise CommandOwnershipError(msg)


def _retain_reaper(process: subprocess.Popen[bytes]) -> None:
    def _wait() -> None:
        with contextlib.suppress(OSError):
            process.wait()

    threading.Thread(target=_wait, name="artisan-command-reaper", daemon=True).start()


class CommandScope:
    """Thread-safe registry of active ManagedProcess handles for a unit or invocation."""

    def __init__(self, *, parent: CommandScope | None = None) -> None:
        self._lock = threading.RLock()
        self._parent = parent
        self._handles: set[ManagedProcess] = set()
        self._children: set[CommandScope] = set()
        self._cancelled = False
        self._closed = False
        self._uncertain = False
        self._external = False
        self._deadline: float | None = None
        self._reported = False
        self._on_external: Callable[[], None] | None = None
        self.observer: Any = None
        self.diagnostics: tuple[int | None, Any] = (None, None)
        if parent is not None:
            parent._attach_child(self)

    @property
    def uncertain(self) -> bool:
        with self._lock:
            return self._uncertain or (
                self._parent is not None and self._parent.uncertain
            )

    @uncertain.setter
    def uncertain(self, value: bool) -> None:
        if value:
            self.mark_uncertain()

    @property
    def closed(self) -> bool:
        with self._lock:
            return self._closed

    @property
    def cancelled(self) -> bool:
        with self._lock:
            return self._cancelled or (
                self._parent is not None and self._parent.cancelled
            )

    @property
    def deadline(self) -> float | None:
        with self._lock:
            return self._deadline

    def mark_uncertain(self) -> None:
        """Latch uncertain cleanup on this scope and all enclosing ancestors."""
        with self._lock:
            self._uncertain = True
            parent = self._parent
        if parent is not None:
            parent.mark_uncertain()

    def _mark_external(self) -> None:
        with self._lock:
            self._external = True
            callback, parent = self._on_external, self._parent
        if callback is not None:
            callback()
        if parent is not None:
            parent._mark_external()

    def _attach_child(self, child: CommandScope) -> None:
        with self._lock:
            self.check()
            self._children.add(child)

    def check(self) -> None:
        """Reject work if this scope or an ancestor is uncertain, cancelled, or closed."""
        if self.uncertain:
            raise CommandOwnershipError(_UNKNOWN)
        if self.cancelled:
            raise CancelledError()
        with self._lock:
            if self._closed:
                msg = "Managed invocation is closed"
                raise CommandOwnershipError(msg)

    def register(self, handle: ManagedProcess) -> None:
        """Register an active handle before launch, rejecting closed/cancelled scopes."""
        with self._lock:
            self.check()
            self._handles.add(handle)
        if handle._external_obligation:
            self._mark_external()

    def unregister(self, handle: ManagedProcess) -> None:
        """Remove a settled handle, latching uncertainty if it ended in UNKNOWN."""
        with self._lock:
            self._handles.discard(handle)
        if handle.state == "unknown":
            self.mark_uncertain()

    def request_close(
        self, deadline: float | None = None, *, immediate: bool = False
    ) -> None:
        """Mark cancelled and signal every active handle without waiting."""
        target = time.monotonic() + CLEANUP_SECONDS if deadline is None else deadline
        with self._lock:
            self._cancelled = True
            self._deadline = (
                min(self._deadline, target) if self._deadline is not None else target
            )
            effective = self._deadline
            children, handles = list(self._children), list(self._handles)
        for child in children:
            child.request_close(effective, immediate=immediate)
        for handle in handles:
            handle.request_cancel(effective, immediate=immediate)

    def cancel(
        self, deadline: float | None = None, *, immediate: bool = False
    ) -> OwnershipOutcome:
        """Cancel this scope, wait for confirmed cleanup, or raise CommandOwnershipError."""
        self.request_close(deadline, immediate=immediate)
        outcome = self.finish(deadline, cancelled=True)
        if outcome.state != "closed":
            raise CommandOwnershipError(outcome.reason or _UNKNOWN)
        return outcome

    def finish(
        self, deadline: float | None = None, *, cancelled: bool = False
    ) -> OwnershipOutcome:
        """Close admission, cancel remaining handles, and confirm cleanup."""
        with self._lock:
            already_closed = self._closed and not self._handles and not self._children
            if not already_closed:
                self._closed = True
                if cancelled:
                    self._cancelled = True
                if deadline is not None:
                    self._deadline = (
                        min(self._deadline, deadline)
                        if self._deadline is not None
                        else deadline
                    )
                effective = self._deadline or (time.monotonic() + CLEANUP_SECONDS)
                children, handles = list(self._children), list(self._handles)
            else:
                effective, children, handles = 0.0, [], []
        if not already_closed:
            for child in children:
                if child.finish(effective, cancelled=self.cancelled).state != "closed":
                    self.mark_uncertain()
            for handle in handles:
                handle.request_cancel(effective, immediate=not self.cancelled)
            for handle in handles:
                if handle.wait_closed(effective).state != "closed":
                    self.mark_uncertain()
        with self._lock:
            if not already_closed and self._external and self._cancelled:
                self._uncertain = True
            uncertain, external, parent = self.uncertain, self._external, self._parent
        if parent is not None:
            if uncertain:
                parent.mark_uncertain()
            with parent._lock:
                parent._children.discard(self)
        if uncertain:
            return OwnershipOutcome("unknown", external=external, reason=_UNKNOWN)
        return OwnershipOutcome("closed", external=external)

    def close(self, error: BaseException | None = None) -> bool:
        """Close this scope, reporting uncertain cleanup via note or exception."""
        if isinstance(error, CommandOwnershipError):
            self.mark_uncertain()
        outcome = self.finish(self.deadline, cancelled=error is not None)
        if outcome.state != "closed":
            self.mark_uncertain()
            self._reported = True
            if error is None:
                raise CommandOwnershipError(outcome.reason or _UNKNOWN)
            if _UNKNOWN not in getattr(error, "__notes__", ()):
                error.add_note(_UNKNOWN)
            return False
        return True


class ManagedProcess:
    """One OS-supervised command using a bidirectional JSON-lines socketpair."""

    def __init__(
        self,
        argv: list[str],
        env: dict[str, str],
        cwd: str | None = None,
        *,
        merged: bool = False,
        external: bool = False,
        docker_create: list[str] | None = None,
        scope: CommandScope | None = None,
        extra_fds: tuple[int, ...] = (),
        stdin: int | None = 0,
    ) -> None:
        self._lock = threading.RLock()
        self._scope = scope
        self._external_obligation = external and docker_create is None
        self.state: Literal[
            "starting", "running", "stopping", "closed", "unknown", "launch_failed"
        ] = "starting"
        self.returncode: int | None = None
        self.launch_seconds: float | None = None
        self.launch_error: str | None = None
        self.child_pid: int | None = None
        self.deadline: float | None = None
        self.cancelled = False
        self._cancel_immediate = False
        self.unknown_reason: str | None = None
        self.collection_complete = False
        self._recv_buf = bytearray()
        self._control: socket.socket | None = None
        self._process: subprocess.Popen[bytes] | None = None
        self._disposed = False

        if scope is not None:
            scope.register(self)

        parent_sock, child_sock = socket.socketpair()
        helper = (
            "artisan.utils._docker_supervisor"
            if docker_create is not None
            else "artisan.utils._command_tree"
        )
        try:
            self._process = subprocess.Popen(
                [sys.executable, "-m", helper, str(child_sock.fileno())],
                stdin=stdin,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT if merged else subprocess.PIPE,
                pass_fds=(child_sock.fileno(), *extra_fds),
                process_group=0,
                close_fds=True,
            )
        except BaseException:
            parent_sock.close()
            child_sock.close()
            if scope is not None:
                scope.unregister(self)
            raise
        finally:
            child_sock.close()

        payload: dict[str, Any] = (
            {"type": "launch", "docker_create": docker_create, "env": env, "cwd": cwd}
            if docker_create is not None
            else {
                "type": "launch",
                "argv": argv,
                "env": env,
                "cwd": cwd,
                "pass_fds": list(extra_fds),
            }
        )
        try:
            with self._lock:
                self._control = parent_sock
                parent_sock.settimeout(CLEANUP_SECONDS)
                parent_sock.sendall((json.dumps(payload) + "\n").encode("utf-8"))
                parent_sock.setblocking(False)
                self._send_deferred_cancel(parent_sock)
        except OSError:
            self.state = "unknown"
            self.unknown_reason = _UNKNOWN
            self.dispose()
            raise CommandOwnershipError(_UNKNOWN) from None

    def _send_deferred_cancel(self, sock: socket.socket) -> None:
        if not self.cancelled:
            return
        deadline = self.deadline or (time.monotonic() + CLEANUP_SECONDS)
        timeout = max(0.0, deadline - time.monotonic())
        grace = 0.0 if self._cancel_immediate else min(TERM_SECONDS, timeout)
        cancel_payload = (
            json.dumps({"type": "cancel", "grace": grace, "timeout": timeout}) + "\n"
        ).encode("utf-8")
        with contextlib.suppress(OSError):
            sock.sendall(cancel_payload)

    @property
    def helper_pid(self) -> int | None:
        return None if self._process is None else self._process.pid

    def _raise_launch_error(self) -> None:
        error_type = {"missing": FileNotFoundError, "invalid": ValueError}.get(
            self.launch_error or "os", OSError
        )
        msg = "Managed command could not be launched"
        raise error_type(msg)

    def _drain_control(self) -> None:
        with self._lock:
            sock = self._control
            if sock is None:
                return
            try:
                chunk = sock.recv(65536)
            except BlockingIOError:
                return
            except OSError:
                chunk = b""
            if not chunk:
                sock.close()
                self._control = None
                if self.state not in _TERMINAL:
                    self.state, self.unknown_reason = "unknown", _UNKNOWN
                return
            self._recv_buf.extend(chunk)
            while (idx := self._recv_buf.find(b"\n")) != -1:
                raw = bytes(self._recv_buf[:idx])
                del self._recv_buf[: idx + 1]
                if not raw:
                    continue
                try:
                    msg = json.loads(raw.decode("utf-8"))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    self.state, self.unknown_reason = "unknown", _UNKNOWN
                    return
                if not isinstance(msg, dict):
                    continue
                kind = msg.get("type")
                if kind == "launched":
                    self.child_pid = msg.get("pid")
                    self.launch_seconds = msg.get("launch_seconds")
                    if self.state == "starting":
                        self.state = "running"
                elif kind == "launch_failed":
                    self.state = "launch_failed"
                    self.launch_error = str(msg.get("error", "os"))
                elif kind == "exited":
                    self.returncode = msg.get("returncode")
                elif kind == "closed" and self.state != "unknown":
                    self.state = "closed"
                elif kind == "unknown":
                    self.state = "unknown"
                    self.unknown_reason = str(msg.get("reason") or _UNKNOWN)

    def _step_control(self, timeout: float) -> bool:
        with self._lock:
            sock = self._control
        if sock is None:
            return False
        if select.select([sock], [], [], max(0.0, timeout))[0]:
            self._drain_control()
        return True

    def wait_for_launch(self) -> None:
        """Wait until the helper reports launch success or launch failure."""
        while self.state == "starting" and self._step_control(POLL_SECONDS):
            pass
        if self.state == "launch_failed":
            self._finalize_helper(time.monotonic() + CLEANUP_SECONDS)
            self._raise_launch_error()
        if self.state == "unknown":
            self._mark_unknown()
            raise CommandOwnershipError(self.unknown_reason or _UNKNOWN)

    def request_cancel(
        self, deadline: float | None = None, *, immediate: bool = False
    ) -> None:
        """Send a non-blocking cancel request over the control socketpair."""
        target = time.monotonic() + CLEANUP_SECONDS if deadline is None else deadline
        with self._lock:
            if self.state in _TERMINAL:
                return
            self.cancelled = True
            self._cancel_immediate = self._cancel_immediate or immediate
            self.deadline = (
                min(self.deadline, target) if self.deadline is not None else target
            )
            sock = self._control
            if sock is None:
                return
            timeout = max(0.0, self.deadline - time.monotonic())
            grace = 0.0 if immediate else min(TERM_SECONDS, timeout)
            payload = (
                json.dumps({"type": "cancel", "grace": grace, "timeout": timeout})
                + "\n"
            ).encode("utf-8")
            with contextlib.suppress(OSError):
                sock.sendall(payload)

    def _finalize_helper(self, deadline: float) -> None:
        proc = self._process
        if proc is None:
            return
        with contextlib.suppress(subprocess.TimeoutExpired):
            proc.wait(timeout=max(0.0, deadline - time.monotonic()))
        if proc.returncode is None:
            self.state, self.unknown_reason = "unknown", _UNKNOWN
            _retain_reaper(proc)
        elif proc.returncode != 0 and self.state != "launch_failed":
            self.state, self.unknown_reason = "unknown", _UNKNOWN

    def _mark_unknown(self) -> None:
        self.state = "unknown"
        if self._scope is not None:
            self._scope.mark_uncertain()
        if _observed_cleanup is not None:
            _observed_cleanup.uncertain = True

    def wait_closed(self, deadline: float | None = None) -> OwnershipOutcome:
        """Wait until the helper confirms cleanup closure or the deadline expires."""
        target = (
            min(self.deadline, deadline)
            if self.deadline is not None and deadline is not None
            else (deadline or self.deadline or time.monotonic() + CLEANUP_SECONDS)
        )
        while self.state not in _TERMINAL:
            remaining = target - time.monotonic()
            if remaining <= 0 or not self._step_control(min(POLL_SECONDS, remaining)):
                if self.state not in _TERMINAL:
                    self.state, self.unknown_reason = "unknown", _UNKNOWN
                break
        self._finalize_helper(target)
        if self._external_obligation and self.cancelled:
            self.state, self.unknown_reason = "unknown", _UNKNOWN
        if self.state == "unknown":
            self._mark_unknown()
        if self._scope is not None:
            self._scope.unregister(self)
        closed = self.state in {"closed", "launch_failed"}
        return OwnershipOutcome(
            "closed" if closed else "unknown",
            external=self._external_obligation,
            reason=None if closed else (self.unknown_reason or _UNKNOWN),
        )

    def communicate(
        self,
        on_line: Callable[[str], None] | None = None,
        *,
        on_stderr_line: Callable[[str], None] | None = None,
        decode_errors: Literal["strict", "replace"] = "strict",
        max_capture_bytes: int | None = None,
    ) -> tuple[str, str]:
        """Drain stdout/stderr while monitoring the control socketpair to closure."""
        assert self._process is not None
        assert self._process.stdout is not None
        if max_capture_bytes is not None and max_capture_bytes < 1:
            msg = "max_capture_bytes must be a positive integer"
            raise ValueError(msg)
        streams = [self._process.stdout]
        if self._process.stderr is not None:
            streams.append(self._process.stderr)
        selector = selectors.DefaultSelector()
        encoding = locale.getpreferredencoding(False)
        decoders = [
            io.IncrementalNewlineDecoder(
                codecs.getincrementaldecoder(encoding)(errors=decode_errors),
                translate=True,
            )
            for _ in streams
        ]
        chunks: list[deque[str]] = [deque() for _ in streams]
        chunk_sizes = [0 for _ in streams]
        pending_lines = ["" for _ in streams]

        def _emit_line(stream_idx: int, line: str) -> None:
            if on_line is not None:
                on_line(line)
            if on_stderr_line is not None and stream_idx == 1:
                on_stderr_line(line)

        for index, stream in enumerate(streams):
            fd = stream.fileno()
            os.set_blocking(fd, False)
            selector.register(fd, selectors.EVENT_READ, ("pipe", index))

        control_registered: socket.socket | None = None
        with self._lock:
            if self._control is not None:
                control_registered = self._control
                selector.register(control_registered, selectors.EVENT_READ, ("ctrl", 0))

        pipe_fds = {stream.fileno() for stream in streams}
        closed_since: float | None = None
        try:
            while pipe_fds or self.state not in _TERMINAL:
                if (
                    self.deadline is not None
                    and time.monotonic() >= self.deadline
                    and self.state not in _TERMINAL
                ):
                    self.state, self.unknown_reason = "unknown", _UNKNOWN
                if self.state == "launch_failed":
                    self._finalize_helper(time.monotonic() + CLEANUP_SECONDS)
                    if self._scope is not None:
                        self._scope.unregister(self)
                    self._raise_launch_error()
                if self.state == "unknown":
                    self._mark_unknown()
                    raise CommandOwnershipError(self.unknown_reason or _UNKNOWN)

                if control_registered is not None and (
                    self._control is None or self.state in _TERMINAL
                ):
                    with contextlib.suppress(KeyError, ValueError):
                        selector.unregister(control_registered)
                    control_registered = None

                events = selector.select(0.05)
                if events:
                    closed_since = None
                for key, _mask in events:
                    kind, idx = key.data
                    if kind == "ctrl":
                        self._drain_control()
                        continue
                    try:
                        data = os.read(key.fd, 65536)
                    except BlockingIOError:
                        continue
                    value = decoders[idx].decode(data, final=not data)
                    chunk_sizes[idx] = _append_bounded(
                        chunks[idx], chunk_sizes[idx], value, max_capture_bytes
                    )
                    if on_line is not None or (on_stderr_line is not None and idx == 1):
                        pending = pending_lines[idx] + value
                        while "\n" in pending:
                            line, pending = pending.split("\n", 1)
                            full = line + "\n"
                            if (
                                max_capture_bytes is not None
                                and len(full) > max_capture_bytes
                            ):
                                for offset in range(0, len(full), max_capture_bytes):
                                    _emit_line(
                                        idx, full[offset : offset + max_capture_bytes]
                                    )
                            else:
                                _emit_line(idx, full)
                        if max_capture_bytes is not None:
                            while len(pending) > max_capture_bytes:
                                _emit_line(idx, pending[:max_capture_bytes])
                                pending = pending[max_capture_bytes:]
                        if not data and pending:
                            _emit_line(idx, pending)
                            pending = ""
                        pending_lines[idx] = pending
                    if not data:
                        selector.unregister(key.fd)
                        pipe_fds.discard(key.fd)

                if self.state == "closed" and pipe_fds and not events:
                    if closed_since is None:
                        closed_since = time.monotonic()
                    elif time.monotonic() - closed_since >= min(2.0, CLEANUP_SECONDS):
                        self._mark_unknown()
                        raise CommandOwnershipError(_UNKNOWN)

            for idx, pending in enumerate(pending_lines):
                if pending:
                    _emit_line(idx, pending)

            self._finalize_helper(self.deadline or time.monotonic() + CLEANUP_SECONDS)
            if self._external_obligation and self.cancelled:
                self._mark_unknown()
                raise CommandOwnershipError(_UNKNOWN)
            if self.state == "launch_failed":
                if self._scope is not None:
                    self._scope.unregister(self)
                self._raise_launch_error()
            if self.state != "closed":
                self._mark_unknown()
                raise CommandOwnershipError(self.unknown_reason or _UNKNOWN)
            if self.cancelled:
                self.collection_complete = True
                if self._scope is not None:
                    self._scope.unregister(self)
                raise CancelledError()
            if self.returncode is None:
                self._mark_unknown()
                raise CommandOwnershipError(self.unknown_reason or _UNKNOWN)
            self.collection_complete = True
            if self._scope is not None:
                self._scope.unregister(self)
            return "".join(chunks[0]), "".join(chunks[1]) if len(chunks) > 1 else ""
        except CommandOwnershipError:
            self._mark_unknown()
            if self._scope is not None:
                self._scope.unregister(self)
            raise
        finally:
            selector.close()

    def interrupt(self, error: BaseException) -> None:
        """Cancel this command and wait for confirmed cleanup after an error."""
        if self.collection_complete or self.state == "launch_failed":
            return
        deadline = (
            min(self.deadline, time.monotonic() + CLEANUP_SECONDS)
            if self.deadline is not None
            else time.monotonic() + CLEANUP_SECONDS
        )
        self.request_cancel(deadline)
        if self.wait_closed(deadline).state != "closed":
            self._mark_unknown()
            if _UNKNOWN not in getattr(error, "__notes__", ()):
                error.add_note(_UNKNOWN)

    def dispose(self) -> None:
        """Release pipes and socketpair; retain a background reaper if unsettled."""
        with self._lock:
            if self._disposed:
                return
            self._disposed = True
            sock = self._control
            self._control = None
        if sock is not None:
            with contextlib.suppress(OSError):
                sock.close()
        proc = self._process
        if proc is not None:
            for stream in (proc.stdout, proc.stderr):
                if stream is not None:
                    with contextlib.suppress(OSError):
                        stream.close()
            if proc.poll() is None:
                _retain_reaper(proc)
        if self._scope is not None:
            self._scope.unregister(self)


@contextlib.contextmanager
def attached_worker_unit(scope: CommandScope) -> Iterator[None]:
    """Attach one worker unit's CommandScope before loading its live payload."""
    global _unit_scope  # noqa: PLW0603
    with _scope_lock:
        if _current is not None or _unit_scope is not None:
            msg = "A packed worker unit is already active"
            raise CommandOwnershipError(msg)
        scope.check()
        previous = _unit_scope
        _unit_scope = scope
    try:
        yield
    except CommandOwnershipError:
        scope.mark_uncertain()
        raise
    finally:
        with _scope_lock:
            _unit_scope = previous


@contextlib.contextmanager
def _run_scope(
    scope: CommandScope, observation: _ObservedCleanup | None
) -> Iterator[CommandScope]:
    failure: BaseException | None = None
    try:
        try:
            yield scope
        except BaseException as error:
            if isinstance(error, CommandOwnershipError):
                scope.mark_uncertain()
            if not scope._reported and not scope.closed:
                scope.close(error)
            raise
        finally:
            if not scope._reported and not scope.closed:
                scope.close()
    except BaseException as error:
        failure = error
        raise
    finally:
        if scope.uncertain:
            if observation is not None:
                observation.uncertain = True
            if failure is None:
                raise CommandOwnershipError(_UNKNOWN)
            if _UNKNOWN not in getattr(failure, "__notes__", ()):
                failure.add_note(_UNKNOWN)


def _new_child_scope(parent: CommandScope | None) -> CommandScope:
    from artisan.utils.external_tools import command_observer

    scope = CommandScope(parent=parent)
    scope.observer = command_observer.get()
    scope.diagnostics = (_diagnostic_invocation.get(), _diagnostic_tool.get())
    return scope


@contextlib.contextmanager
def managed_invocation() -> Iterator[CommandScope]:
    """Open a process-global child CommandScope shared with joined threads."""
    if _thread_scope.get() is not None:
        with scoped_child_invocation() as child:
            yield child
        return
    _check_observed_cleanup()
    observation = _observed_cleanup
    global _current  # noqa: PLW0603
    with _scope_lock:
        previous = _current
        scope = _new_child_scope(previous or _unit_scope)
        _current = scope
    try:
        with _run_scope(scope, observation):
            yield scope
    finally:
        with _scope_lock:
            _current = previous


@contextlib.contextmanager
def scoped_child_invocation() -> Iterator[CommandScope]:
    """Open a thread-local child CommandScope without mutating the global scope."""
    _check_observed_cleanup()
    observation = _observed_cleanup
    with _scope_lock:
        scope = _new_child_scope(_active_scope())
    token = _thread_scope.set(scope)
    try:
        with _run_scope(scope, observation):
            yield scope
    finally:
        _thread_scope.reset(token)


@contextlib.contextmanager
def command_scope() -> Iterator[CommandScope]:
    """Yield the active CommandScope, or create an invocation-local standalone scope."""
    _check_observed_cleanup()
    active = _active_scope()
    if active is not None:
        active.check()
        yield active
        return
    with _run_scope(CommandScope(), _observed_cleanup) as standalone:
        yield standalone


def mark_active_invocation_uncertain() -> None:
    """Latch uncertainty on the active and enclosing scopes."""
    if _observed_cleanup is not None:
        _observed_cleanup.uncertain = True
    for scope in (_thread_scope.get(), _current, _unit_scope):
        if scope is not None:
            scope.mark_uncertain()


def bind_scope_observer(observer: Any) -> Any:
    """Bind command evidence to the active scope, including joined threads."""
    active = _active_scope()
    if active is None:
        return None
    previous, active.observer = active.observer, observer
    return previous


def scope_command_observer() -> Any:
    """Return the active scope's observer without changing thread contexts."""
    active = _active_scope()
    return None if active is None else active.observer


def bind_scope_diagnostics(invocation: int | None, tool: Any) -> tuple[int | None, Any]:
    """Bind dispatch attribution for joined threads inside this managed unit."""
    active = _active_scope()
    if active is None:
        return None, None
    previous, active.diagnostics = active.diagnostics, (invocation, tool)
    return previous


def scope_command_diagnostics() -> tuple[int | None, Any]:
    """Return dispatch attribution without changing thread-local contexts."""
    active = _active_scope()
    return (None, None) if active is None else active.diagnostics


def check_command_scope(*, expected: CommandScope | None = None) -> None:
    """Check active scope uncertainty/cancellation without closing it."""
    active = _active_scope()
    if expected is not None and active is not expected:
        msg = "Session invocation scope is not current"
        raise RuntimeError(msg)
    if active is not None:
        active.check()
    if _thread_scope.get() is not None and _current is not None and _current.uncertain:
        raise CommandOwnershipError(_UNKNOWN)
    _check_observed_cleanup()


def close_command_scope(error: BaseException | None = None) -> bool:
    """Close the active scope before output collection, publication, or deletion."""
    active = _active_scope()
    closed = active is None or active.close(error)
    if error is None:
        _check_observed_cleanup()
    return closed and (_observed_cleanup is None or not _observed_cleanup.uncertain)
