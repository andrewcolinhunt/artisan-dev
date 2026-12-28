"""Private clients and fixed invocation lifetimes for managed native commands.

Attachments are transient capabilities. They never belong in public operation,
runner or storage models. Independent standalone commands do not mutate the
process-wide invocation used by native workers and endpoint requests.
"""

from __future__ import annotations

import codecs
import contextlib
import io
import locale
import os
import select
import selectors
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from collections.abc import Callable, Iterator, Mapping
from contextvars import ContextVar
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal, Protocol

from artisan.errors import ArtisanError, ErrorCode
from artisan.utils._attachment_env import COMMAND_ATTACHMENT_ENV as ATTACHMENT_ENV
from artisan.utils._command_supervisor import (
    CLEANUP_SECONDS,
    POLL_SECONDS,
    Channel,
    receive,
    send,
)

_UNKNOWN = "Managed command cleanup could not be confirmed; workspace retained"
_INVALID = "Managed command attachment is invalid or unavailable"
_LATE_READS = 4


class CommandOwnershipError(ArtisanError):
    """Managed work lacks sufficient ownership evidence for safe publication."""

    def __init__(self, message: str = _UNKNOWN) -> None:
        super().__init__(
            code=ErrorCode.OP_EXECUTE_FAILED,
            message=message,
            error_type="compute",
            recovery_hint="REPORT_TO_USER",
        )
        self.cleanup_outcome = OwnershipOutcome("unknown", reason=message)
        self.cleanup_deadline: float | None = None
        self.scope_reported = False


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


def _observe_uncertain_cleanup(observation: _ObservedCleanup | None) -> None:
    if observation is not None:
        observation.uncertain = True


def _check_observed_cleanup() -> None:
    observation = _observed_cleanup
    if observation is not None and observation.uncertain:
        raise CommandOwnershipError(_UNKNOWN)


Attachment = dict[str, str]
_current: _Invocation | None = None
_bootstrap: _Invocation | None = None
_attached_unit: _Invocation | None = None
_invocation_lock = threading.RLock()
_thread_invocation: ContextVar[_Invocation | None] = ContextVar(
    "artisan_thread_invocation", default=None
)
_diagnostic_invocation: ContextVar[int | None] = ContextVar(
    "command_invocation", default=None
)
_diagnostic_tool: ContextVar[Any] = ContextVar("command_tool", default=None)


def _active_invocation() -> _Invocation | None:
    return _thread_invocation.get() or _current


def strip_internal_attachment(environment: Mapping[str, str]) -> dict[str, str]:
    """Copy an environment without ephemeral runtime attachment fields."""
    return {
        key: value for key, value in environment.items() if key not in ATTACHMENT_ENV
    }


def _validate_attachment(value: object) -> Attachment:
    if (
        not isinstance(value, dict)
        or set(value) != {"socket", "secret", "scope", "parent"}
        or any(not isinstance(item, str) for item in value.values())
        or any(not value[key] for key in ("socket", "secret", "scope"))
    ):
        raise CommandOwnershipError(_INVALID)
    return dict(value)


def _inherited_attachment() -> Attachment | None:
    present = [key in os.environ for key in ATTACHMENT_ENV]
    if not any(present):
        return None
    if not all(present):
        raise CommandOwnershipError(_INVALID)
    return _validate_attachment(
        dict(
            zip(
                ("socket", "secret", "scope", "parent"),
                (os.environ[key] for key in ATTACHMENT_ENV),
                strict=True,
            )
        )
    )


def _ambient_attachment() -> Attachment | None:
    active = _active_invocation()
    if active is not None:
        return dict(active.attachment)
    if _bootstrap is not None:
        return dict(_bootstrap.attachment)
    return _inherited_attachment()


def attachment_sensitive_values() -> tuple[str, ...]:
    """Return known scope secrets even when the remaining attachment is invalid."""
    values = {os.environ.get(ATTACHMENT_ENV[1], "")}
    for invocation in (_thread_invocation.get(), _current, _bootstrap):
        if invocation is not None and invocation._attachment is not None:
            values.add(invocation._attachment["secret"])
    return tuple(value for value in values if value)


def has_command_scope() -> bool:
    """Report an ambient or partial scope without attaching or claiming ownership."""
    return (
        _thread_invocation.get() is not None
        or _current is not None
        or _bootstrap is not None
        or any(key in os.environ for key in ATTACHMENT_ENV)
    )


def reject_nested_native_scope() -> None:
    """Reject ambient, partial or expected attachments before native startup."""
    if has_command_scope():
        msg = "Nested native execution inside managed work is unsupported"
        raise CommandOwnershipError(msg)


class _Connection:
    """One authenticated request stream with fixed, payload-free errors."""

    def __init__(
        self, attachment: Attachment, *, expires_at: float | None = None
    ) -> None:
        self.attachment = _validate_attachment(attachment)
        self.socket = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.socket.settimeout(
            1.0
            if expires_at is None
            else max(0, min(1.0, expires_at - time.monotonic()))
        )
        self.lock = threading.Lock()
        try:
            self.socket.connect(self.attachment["socket"])
        except OSError:
            self.socket.close()
            raise CommandOwnershipError(_INVALID) from None
        except BaseException:
            self.socket.close()
            raise

    def request(
        self,
        kind: str,
        *,
        fds: tuple[int, ...] = (),
        expires_at: float | None = None,
        **values: Any,
    ) -> dict[str, Any]:
        message = {
            "type": kind,
            "capability": self.attachment["secret"],
            "scope": self.attachment["scope"],
            **values,
        }
        limit = float("inf") if expires_at is None else expires_at
        if not self.lock.acquire(timeout=max(0, min(1.0, limit - time.monotonic()))):
            raise CommandOwnershipError(_INVALID)
        try:
            send(
                self.socket,
                message,
                fds,
                expires_at=min(limit, time.monotonic() + 1.0),
            )
            return receive(self.socket, expires_at=min(limit, time.monotonic() + 1.0))
        except (OSError, EOFError, ValueError, TypeError):
            self.socket.close()
            raise CommandOwnershipError(_INVALID) from None
        finally:
            self.lock.release()

    def notify(
        self, kind: str, *, expires_at: float | None = None, **values: Any
    ) -> None:
        """Send a final assertion without introducing an ambiguous reply."""
        expires_at = min(expires_at or float("inf"), time.monotonic() + 1.0)
        if not self.lock.acquire(timeout=max(0, expires_at - time.monotonic())):
            raise CommandOwnershipError(_INVALID)
        try:
            send(
                self.socket,
                {
                    "type": kind,
                    "capability": self.attachment["secret"],
                    "scope": self.attachment["scope"],
                    **values,
                },
                expires_at=expires_at,
            )
        except (OSError, ValueError, TypeError):
            self.socket.close()
            raise CommandOwnershipError(_INVALID) from None
        finally:
            self.lock.release()

    def close(self) -> None:
        self.socket.close()


def _record_uncertainty(
    attachment: Attachment,
    error: CommandOwnershipError,
    deadline: float | None = None,
) -> None:
    """Latch client evidence locally and report it without extending cleanup."""
    deadlines = [d for d in (deadline, error.cleanup_deadline) if d is not None]
    error.cleanup_deadline = min(deadlines, default=None)
    for invocation in (_thread_invocation.get(), _current, _bootstrap):
        if invocation is not None and invocation._attachment == attachment:
            invocation.uncertain = True
            if error.cleanup_deadline is not None:
                invocation.deadline = min(
                    invocation.deadline or error.cleanup_deadline,
                    error.cleanup_deadline,
                )
            if invocation._parent is not None:
                invocation._parent.uncertain = True
    if error.scope_reported:
        return
    error.scope_reported = True
    expires_at = min(error.cleanup_deadline or float("inf"), time.monotonic() + 1.0)
    if expires_at <= time.monotonic():
        return
    connection = None
    try:
        connection = _Connection(attachment, expires_at=expires_at)
        connection.request(
            "uncertain", parent=attachment["parent"] or None, expires_at=expires_at
        )
    except CommandOwnershipError:
        pass
    finally:
        if connection is not None:
            connection.close()


def _reap_owner(process: subprocess.Popen[bytes], root: str) -> None:
    """Retain the exact owner handle after a bounded caller deadline expires."""
    process.wait()
    shutil.rmtree(root, ignore_errors=True)


def _retain_owner(process: subprocess.Popen[bytes], root: str) -> None:
    threading.Thread(
        target=_reap_owner,
        args=(process, root),
        name="artisan-command-owner-reaper",
        daemon=True,
    ).start()


class CommandSupervisor:
    """Retain the exact dedicated owner and its separate parent control channel."""

    def __init__(
        self,
        process: subprocess.Popen[bytes],
        connection: socket.socket,
        root: str,
        secret: str,
    ) -> None:
        self.process = process
        self.connection = connection
        self.root = root
        self.attachment = {
            "socket": str(Path(root) / "owner.sock"),
            "secret": secret,
            "scope": "root",
            "parent": "",
        }
        self.channel = Channel(connection, parent=True)
        self.connection.setblocking(False)
        self.deadline: float | None = None
        self._snapshot: dict[str, Any] = {"state": "pending", "external": False}
        self._failed = False
        self._terminal_unknown = False
        self._closed = False
        self._cancelled = False
        self._finishing = False
        self._lock = threading.RLock()

    @classmethod
    def start(cls, *, secret: str | None = None) -> CommandSupervisor:
        """Start the owner before any worker or command can be submitted."""
        observation = _observed_cleanup
        root = tempfile.mkdtemp(prefix="artisan-owner-", dir="/tmp")
        parent, child = socket.socketpair()
        secret = secret or uuid.uuid4().hex + uuid.uuid4().hex
        process: subprocess.Popen[bytes] | None = None
        try:
            process = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "artisan.utils._command_supervisor",
                    str(child.fileno()),
                    root,
                ],
                stdin=subprocess.PIPE,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                pass_fds=(child.fileno(),),
                start_new_session=True,
                env=strip_internal_attachment(os.environ),
            )
            child.close()
            assert process.stdin is not None
            process.stdin.write((secret + "\n").encode())
            process.stdin.close()
            parent.settimeout(CLEANUP_SECONDS)
            if receive(parent, expires_at=time.monotonic() + CLEANUP_SECONDS) != {
                "ready": True
            }:
                raise ValueError
            return cls(process, parent, root, secret)
        except BaseException as error:
            parent.close()
            child.close()
            if process is not None:
                if process.stdin is not None:
                    with contextlib.suppress(OSError):
                        process.stdin.close()
                with contextlib.suppress(subprocess.TimeoutExpired):
                    process.wait(timeout=0.1)
            if process is not None and process.returncode is None:
                _retain_owner(process, root)
                _observe_uncertain_cleanup(observation)
            else:
                shutil.rmtree(root, ignore_errors=True)
            if isinstance(error, (OSError, EOFError, ValueError)):
                msg = "Managed command owner could not start"
                raise CommandOwnershipError(msg) from None
            raise

    def _send(self, kind: str, **values: Any) -> None:
        if self._failed or self._closed:
            return
        try:
            send(self.connection, {"type": kind, **values})
        except (OSError, ValueError):
            self._read_available()
            self._failed |= self._snapshot.get("state") not in {"closed", "unknown"}
            self.connection.close()

    def _observe_deadline(self, observed_at: float) -> None:
        if (
            self.deadline is not None
            and observed_at >= self.deadline
            and self._snapshot.get("state") != "closed"
        ):
            self._terminal_unknown = True

    def _report_state(self) -> Literal["pending", "closed", "unknown"]:
        state = self._snapshot.get("state")
        if state == "pending":
            return "pending"
        if state == "closed" and not (
            self._cancelled and self._snapshot.get("external")
        ):
            return "closed"
        return "unknown"

    def _consume_report(self, report: dict[str, Any]) -> None:
        """Judge a report by when the owner made it, not by when it was read."""
        self._observe_deadline(report["observed_at"])
        self._snapshot = report
        self._terminal_unknown |= self._report_state() == "unknown"

    def _read_available(self) -> None:
        """Drain bounded reports without discarding proof buffered before EOF."""
        try:
            for _ in range(64):
                if not select.select([self.connection], [], [], 0)[0]:
                    break
                response = self.channel.read()
                if response is not None:
                    self._consume_report(response)
        except (OSError, EOFError, ValueError):
            if self._snapshot.get("state") not in {"closed", "unknown"}:
                self._failed = True

    def request_close(self, deadline: float, *, immediate: bool = False) -> None:
        """Accept cancellation without waiting; repeated calls shorten its budget."""
        with self._lock:
            if (
                self._cancelled
                and self.deadline is not None
                and deadline >= self.deadline
            ):
                return
            self.deadline = min(self.deadline or deadline, deadline)
            self._cancelled = True
            self._send("cancel", deadline=self.deadline, immediate=immediate)

    def worker_lost(self, worker_pid: int, deadline: float) -> None:
        """Conservatively close the whole owner when independent worker evidence is lost."""
        del worker_pid
        self.request_close(deadline)

    def poll(self) -> OwnershipOutcome:
        """Read bounded current evidence without waiting for process termination."""
        with self._lock:
            asked_at = time.monotonic()
            if not self._finishing:
                self._send("status")
            self._read_available()
            self._observe_deadline(asked_at)
            state = self._report_state()
            self._terminal_unknown |= self._failed or state == "unknown"
            if self._terminal_unknown:
                state = "unknown"
            return OwnershipOutcome(
                state,
                bool(self._snapshot.get("external")),
                _UNKNOWN if state == "unknown" else None,
            )

    def request_finish(self, deadline: float) -> None:
        """Close ordinary admission promptly while worker evidence is collected."""
        with self._lock:
            self.deadline = min(self.deadline or deadline, deadline)
            self._finishing = True
            self._send("shutdown", deadline=self.deadline, cancelled=self._cancelled)

    def finish(self, deadline: float) -> OwnershipOutcome:
        """Close ordinary admission and collect evidence within one absolute deadline."""
        with self._lock:
            if self._closed:
                return self.poll()
            if not self._finishing:
                self.request_finish(deadline)
        assert self.deadline is not None
        outcome = self.poll()
        while outcome.state == "pending":
            time.sleep(POLL_SECONDS)
            outcome = self.poll()
        with self._lock:
            self._closed = True
            self.connection.close()
        with contextlib.suppress(subprocess.TimeoutExpired):
            self.process.wait(timeout=max(0, self.deadline - time.monotonic()))
        if self.process.returncode is not None:
            shutil.rmtree(self.root, ignore_errors=True)
        else:
            _retain_owner(self.process, self.root)
        return outcome


class CommandGate(Protocol):
    """Validate one unit before decode and acquire ownership on first tool use."""

    def check(self) -> None: ...

    def activate(self) -> Attachment: ...


class _Invocation:
    def __init__(
        self,
        attachment: Attachment | CommandGate,
        *,
        owner: CommandSupervisor | None = None,
        bootstrap: bool = False,
        parent: _Invocation | None = None,
    ) -> None:
        self.gate = None if isinstance(attachment, dict) else attachment
        self._parent = parent
        self._bootstrap_scope = bootstrap
        self._handoff = False
        self._attachment: Attachment | None = None
        self.owner = owner
        self.observer: Any = None
        self.diagnostics: tuple[int | None, Any] = (None, None)
        self.uncertain = False
        self.reported = False
        self.closed = False
        self.deadline: float | None = None
        if isinstance(attachment, dict):
            self._open(attachment)
        else:
            attachment.check()

    @property
    def attachment(self) -> Attachment:
        with _invocation_lock:
            if self._attachment is None:
                if self.closed or self.uncertain:
                    raise CommandOwnershipError(_INVALID)
                assert self.gate is not None
                source = (
                    self._parent.attachment if self._parent else self.gate.activate()
                )
                self._open(source)
                if self._handoff:
                    self.handoff()
            assert self._attachment is not None
            return self._attachment

    def _open(self, attachment: Attachment) -> None:
        self.connection = _Connection(attachment)
        identity = uuid.uuid4().hex
        try:
            response = self.connection.request(
                "open",
                id=identity,
                parent=attachment["parent"] or None,
                bootstrap=self._bootstrap_scope,
            )
            if response.get("state") != "open":
                raise CommandOwnershipError(_INVALID)
        except BaseException:
            self.connection.close()
            raise
        self._attachment = {**attachment, "scope": identity}
        self.connection.attachment = self._attachment

    def handoff(self) -> None:
        """Close bootstrap command admission before the first operation scope."""
        self._handoff = True
        if self._attachment is None:
            assert self.gate is not None
            self.gate.check()
            return
        if self.uncertain:
            raise CommandOwnershipError(_UNKNOWN)
        deadline = self.deadline or time.monotonic() + CLEANUP_SECONDS
        response = self.connection.request("bootstrap", expires_at=deadline)
        while (
            response.get("collecting")
            and not response.get("uncertain")
            and time.monotonic() < deadline
        ):
            time.sleep(min(POLL_SECONDS, max(0, deadline - time.monotonic())))
            response = self.connection.request("check", expires_at=deadline)
        if (
            response.get("uncertain")
            or response.get("state") == "unknown"
            or not response.get("active")
        ):
            raise CommandOwnershipError(_UNKNOWN)

    def check(self) -> None:
        if self.uncertain:
            raise CommandOwnershipError(_UNKNOWN)
        if self.closed:
            msg = "Managed invocation is closed"
            raise CommandOwnershipError(msg)
        if self._attachment is None:
            assert self.gate is not None
            self.gate.check()
            return
        try:
            response = self.connection.request("check")
        except CommandOwnershipError as error:
            self.uncertain = True
            _record_uncertainty(self.attachment, error, self.deadline)
            raise
        # Joined command threads can mark uncertainty while the request waits.
        if (
            self.uncertain  # type: ignore[redundant-expr]
            or response.get("uncertain")
            or response.get("state") == "unknown"
            or not response.get("admission")
        ):
            self.uncertain = response.get("state") != "closed" or self.uncertain
            raise CommandOwnershipError(
                _UNKNOWN if self.uncertain else "Managed invocation is closed"
            )

    def close(self, error: BaseException | None = None) -> bool:
        with _invocation_lock:
            if self._attachment is None:
                self.closed = True
                self.uncertain |= isinstance(error, CommandOwnershipError)
                return self._report_uncertain_cleanup(error) if self.uncertain else True
        if self.closed and not self.uncertain:
            self._finish_owner()
            if not self.uncertain:
                return True
        if isinstance(error, CommandOwnershipError):
            self.uncertain = True
            _record_uncertainty(self.attachment, error, self.deadline)
        if not self.closed:
            self.deadline = self.deadline or time.monotonic() + CLEANUP_SECONDS
            try:
                response = self.connection.request(
                    "close",
                    deadline=self.deadline,
                    expires_at=self.deadline,
                    cancelled=error is not None,
                    uncertain=self.uncertain,
                )
                while (
                    response.get("state") == "pending"
                    and time.monotonic() < self.deadline
                ):
                    time.sleep(
                        min(POLL_SECONDS, max(0, self.deadline - time.monotonic()))
                    )
                    response = self.connection.request(
                        "check", expires_at=self.deadline
                    )
                scope_closed = response.get("state") == "closed"
                self.uncertain |= not scope_closed
                if not self.uncertain:
                    self.closed = True
                    self.connection.notify("completed", expires_at=self.deadline)
            except CommandOwnershipError:
                self.uncertain = True
            self.closed = True
        if not self.uncertain:
            self._finish_owner()
        if self.uncertain:
            return self._report_uncertain_cleanup(error)
        return True

    def _report_uncertain_cleanup(self, error: BaseException | None) -> bool:
        self.reported = True
        if error is None:
            raise CommandOwnershipError(_UNKNOWN)
        if _UNKNOWN not in getattr(error, "__notes__", ()):
            error.add_note(_UNKNOWN)
        return False

    def dispose(self) -> None:
        if self._attachment is not None:
            self.connection.close()
        self._finish_owner()

    def _finish_owner(self) -> None:
        if self.owner is not None:
            outcome = self.owner.finish(
                self.deadline or time.monotonic() + CLEANUP_SECONDS
            )
            self.uncertain |= outcome.state != "closed"


def initialize_native_worker(attachment: Attachment) -> None:
    """Install process-wide bootstrap ownership before deserialization/imports."""
    global _bootstrap  # noqa: PLW0603
    if _bootstrap is not None or _current is not None:
        msg = "Native worker already has managed ownership"
        raise CommandOwnershipError(msg)
    _bootstrap = _Invocation(_validate_attachment(attachment), bootstrap=True)
    signal.signal(signal.SIGINT, signal.SIG_IGN)


@contextlib.contextmanager
def attached_worker_unit(attachment: Attachment | CommandGate) -> Iterator[None]:
    """Attach one sequential packed unit before loading its live payload.

    The process-wide attachment covers joined operation threads. Closing a unit
    never closes the transport owner, and does not prove Python execution stopped.
    """
    global _bootstrap, _attached_unit  # noqa: PLW0603
    with _invocation_lock:
        if _current is not None or _attached_unit is not None:
            msg = "A packed worker unit is already active"
            raise CommandOwnershipError(msg)
        previous = _bootstrap
        invocation = _Invocation(
            _validate_attachment(attachment)
            if isinstance(attachment, dict)
            else attachment,
            bootstrap=True,
        )
        _bootstrap = _attached_unit = invocation
    try:
        yield
    except BaseException as error:
        invocation.close(error)
        raise
    finally:
        try:
            if not invocation.reported:
                invocation.close()
        finally:
            with _invocation_lock:
                _bootstrap, _attached_unit = previous, None
            invocation.dispose()


def validate_worker_attachment() -> None:
    """Validate expected worker ownership before trusted cloudpickle executes."""
    if _bootstrap is not None:
        if _bootstrap.uncertain:
            raise CommandOwnershipError(_UNKNOWN)
        if _bootstrap.gate is not None:
            _bootstrap.check()
            return
        response = _bootstrap.connection.request("check")
        if response.get("uncertain") or response.get("state") in {"unknown", "closed"}:
            raise CommandOwnershipError(_INVALID)
    elif any(key in os.environ for key in ATTACHMENT_ENV):
        attachment = _inherited_attachment()
        assert attachment is not None
        connection = _Connection(attachment)
        try:
            result = connection.request("check")
            if not result.get("admission") or result.get("state") == "unknown":
                raise CommandOwnershipError(_INVALID)
        finally:
            connection.close()


@contextlib.contextmanager
def managed_invocation() -> Iterator[_Invocation]:
    """Attach one unit before bootstrap; share it with joined operation threads."""
    if _thread_invocation.get() is not None:
        with scoped_child_invocation() as child:
            yield child
        return
    _check_observed_cleanup()
    observation = _observed_cleanup
    global _current  # noqa: PLW0603
    with _invocation_lock:
        previous = _current
        parent = previous or _bootstrap
        source: Attachment | CommandGate | None = (
            parent.gate
            if parent is not None and parent.gate is not None
            else _ambient_attachment()
        )
        owner = None
        if source is None:
            owner = CommandSupervisor.start()
            source = owner.attachment
        if _bootstrap is not None and previous is None:
            _bootstrap.handoff()
        try:
            invocation = _Invocation(source, owner=owner, parent=parent)
        except BaseException as error:
            if owner is not None:
                deadline = time.monotonic() + CLEANUP_SECONDS
                owner.request_close(deadline, immediate=True)
                if owner.finish(deadline).state != "closed":
                    _observe_uncertain_cleanup(observation)
                    error.add_note(_UNKNOWN)
            raise
        _current = invocation
        from artisan.utils.external_tools import command_observer

        invocation.observer = command_observer.get()
        invocation.diagnostics = (
            _diagnostic_invocation.get(),
            _diagnostic_tool.get(),
        )
    failure: BaseException | None = None
    try:
        try:
            yield invocation
        except BaseException as error:
            invocation.close(error)
            raise
        finally:
            if not invocation.reported:
                invocation.close()
    except BaseException as error:
        failure = error
        raise
    finally:
        with _invocation_lock:
            _current = previous
        invocation.dispose()
        if invocation.uncertain:
            _observe_uncertain_cleanup(observation)
            if parent is not None:
                parent.uncertain = True
            if failure is None:
                raise CommandOwnershipError(_UNKNOWN)
            if _UNKNOWN not in getattr(failure, "__notes__", ()):
                failure.add_note(_UNKNOWN)


@contextlib.contextmanager
def scoped_child_invocation() -> Iterator[_Invocation]:
    """Open a thread-local child invocation without mutating the process-global scope.

    Background callback threads enter this scope so their child commands stay
    owned by the active supervisor while the main thread's global invocation
    remains untouched. Uncertain cleanup propagates back to the parent scope.
    """
    _check_observed_cleanup()
    observation = _observed_cleanup
    with _invocation_lock:
        parent = _active_invocation() or _bootstrap
        source: Attachment | CommandGate | None = (
            parent.gate
            if parent is not None and parent.gate is not None
            else _ambient_attachment()
        )
        owner = None
        if source is None:
            owner = CommandSupervisor.start()
            source = owner.attachment
        try:
            invocation = _Invocation(source, owner=owner, parent=parent)
        except BaseException as error:
            if owner is not None:
                deadline = time.monotonic() + CLEANUP_SECONDS
                owner.request_close(deadline, immediate=True)
                if owner.finish(deadline).state != "closed":
                    _observe_uncertain_cleanup(observation)
                    error.add_note(_UNKNOWN)
            raise
        from artisan.utils.external_tools import command_observer

        invocation.observer = command_observer.get()
        invocation.diagnostics = (
            _diagnostic_invocation.get(),
            _diagnostic_tool.get(),
        )
    token = _thread_invocation.set(invocation)
    failure: BaseException | None = None
    try:
        try:
            yield invocation
        except BaseException as error:
            invocation.close(error)
            raise
        finally:
            if not invocation.reported:
                invocation.close()
    except BaseException as error:
        failure = error
        raise
    finally:
        _thread_invocation.reset(token)
        invocation.dispose()
        if invocation.uncertain:
            _observe_uncertain_cleanup(observation)
            if parent is not None:
                parent.uncertain = True
            if failure is None:
                raise CommandOwnershipError(_UNKNOWN)
            if _UNKNOWN not in getattr(failure, "__notes__", ()):
                failure.add_note(_UNKNOWN)


def mark_active_invocation_uncertain() -> None:
    """Latch uncertainty on the active and enclosing invocations."""
    _observe_uncertain_cleanup(_observed_cleanup)
    for invocation in (_thread_invocation.get(), _current, _bootstrap):
        if invocation is not None:
            invocation.uncertain = True
            if invocation._parent is not None:
                invocation._parent.uncertain = True


def bind_scope_observer(observer: Any) -> Any:
    """Bind command evidence to this invocation, including its joined threads."""
    active = _active_invocation()
    if active is None:
        return None
    previous = active.observer
    active.observer = observer
    return previous


def scope_command_observer() -> Any:
    """Return the current invocation's observer without changing thread contexts."""
    active = _active_invocation()
    return None if active is None else active.observer


def bind_scope_diagnostics(invocation: int | None, tool: Any) -> tuple[int | None, Any]:
    """Bind dispatch attribution for joined threads inside this managed unit."""
    active = _active_invocation()
    if active is None:
        return None, None
    previous = active.diagnostics
    active.diagnostics = invocation, tool
    return previous


def scope_command_diagnostics() -> tuple[int | None, Any]:
    """Return dispatch attribution without changing thread-local contexts."""
    active = _active_invocation()
    return (None, None) if active is None else active.diagnostics


def check_command_scope(*, expected: _Invocation | None = None) -> None:
    """Check current and bootstrap uncertainty without ending the invocation."""
    active = _active_invocation()
    if expected is not None and active is not expected:
        msg = "Session invocation scope is not current"
        raise RuntimeError(msg)
    if active is not None:
        active.check()
    if (
        _thread_invocation.get() is not None
        and _current is not None
        and _current.uncertain
    ):
        raise CommandOwnershipError(_UNKNOWN)
    _check_observed_cleanup()


def close_command_scope(error: BaseException | None = None) -> bool:
    """Close before any output collection, publication or workspace deletion."""
    active = _active_invocation()
    closed = active is None or active.close(error)
    if error is None:
        _check_observed_cleanup()
    observation = _observed_cleanup
    return closed and (observation is None or not observation.uncertain)


@contextlib.contextmanager
def command_attachment() -> Iterator[Attachment]:
    """Use expected ownership, or create an invocation-local standalone owner."""
    _check_observed_cleanup()
    observation = _observed_cleanup
    invocation = _active_invocation() or _bootstrap
    if invocation is not None and invocation.closed:
        invocation.check()
    attachment = _ambient_attachment()
    owner = None
    if attachment is None:
        owner = CommandSupervisor.start()
        attachment = owner.attachment
    else:
        connection = None
        try:
            connection = _Connection(attachment)
            response = connection.request("attach", parent=attachment["parent"] or None)
        except CommandOwnershipError as error:
            _record_uncertainty(attachment, error)
            raise
        finally:
            if connection is not None:
                connection.close()
        if (
            response.get("state") != "attached"
            or not response.get("admission")
            or response.get("uncertain")
        ):
            raise CommandOwnershipError(_INVALID)
    try:
        yield attachment
    except BaseException as error:
        if isinstance(error, CommandOwnershipError):
            _record_uncertainty(attachment, error)
        if owner is not None:
            deadline = (
                error.cleanup_deadline
                if isinstance(error, CommandOwnershipError)
                and error.cleanup_deadline is not None
                else time.monotonic() + CLEANUP_SECONDS
            )
            owner.request_close(deadline)
            outcome = owner.finish(deadline)
            if outcome.state != "closed":
                _observe_uncertain_cleanup(observation)
                error.add_note(_UNKNOWN)
        raise
    finally:
        if owner is not None and not owner._closed:
            outcome = owner.finish(time.monotonic() + CLEANUP_SECONDS)
            if outcome.state != "closed":
                _observe_uncertain_cleanup(observation)
                raise CommandOwnershipError(_UNKNOWN)


class ManagedCommand:
    """Worker-side output pipes; process identity stays exclusively with the owner."""

    def __init__(
        self,
        attachment: Attachment,
        argv: list[str],
        env: dict[str, str],
        cwd: str | None,
        *,
        merged: bool,
        external: bool,
        docker_create: list[str] | None = None,
    ) -> None:
        self.connection = _Connection(attachment)
        self.identity = uuid.uuid4().hex
        self.readers: list[int] = []
        self.launch_seconds: float | None = None
        self.returncode: int | None = None
        self.deadline: float | None = None
        self.state = "starting"
        self.collection_complete = False
        writers: list[int] = []
        try:
            stdout_read, stdout_write = os.pipe()
            self.readers.append(stdout_read)
            writers.append(stdout_write)
            if merged:
                stderr_write = stdout_write
            else:
                stderr_read, stderr_write = os.pipe()
                self.readers.append(stderr_read)
                writers.append(stderr_write)
            response = self.connection.request(
                "launch",
                id=self.identity,
                argv=argv,
                env=env,
                cwd=cwd,
                parent=attachment["parent"] or None,
                external=external,
                docker_create=docker_create,
                fds=(0, stdout_write, stderr_write),
            )
            self._update(response)
            if self.state == "rejected":
                msg = "Managed command admission is closed"
                raise CommandOwnershipError(msg)
        except BaseException as error:
            if isinstance(error, CommandOwnershipError):
                _record_uncertainty(attachment, error, self.deadline)
            self.dispose()
            raise
        finally:
            for descriptor in writers:
                os.close(descriptor)

    def _update(self, response: dict[str, Any]) -> None:
        self.state = response.get("state", "unknown")
        if self.state == "launch_failed":
            launch_error = response.get("launch_error")
            error_type = {"missing": FileNotFoundError, "invalid": ValueError}.get(
                launch_error if isinstance(launch_error, str) else "os", OSError
            )
            message = "Managed command could not be launched"
            raise error_type(message)
        self.returncode = response.get("returncode")
        self.launch_seconds = response.get("launch_seconds", self.launch_seconds)
        deadline = response.get("deadline")
        if deadline is not None:
            self.deadline = min(self.deadline or deadline, deadline)

    def poll(self) -> None:
        """Ask the owner for the command's state.

        Raises:
            CommandOwnershipError: If the owner does not answer or cannot confirm the
                exit, or if a question asked after the deadline finds it still open.
        """
        try:
            asked_at = time.monotonic()
            self._update(self.connection.request("command", id=self.identity))
            if self.state == "unknown" or (
                self.deadline is not None
                and asked_at >= self.deadline
                and self.state != "closed"
            ):
                raise CommandOwnershipError(_UNKNOWN)
        except CommandOwnershipError as error:
            _record_uncertainty(self.connection.attachment, error, self.deadline)
            raise

    def wait_for_launch(self) -> None:
        """Wait until asynchronous child launch succeeds or reports failure."""
        while self.state == "starting":
            self.poll()
            if self.state == "starting":
                time.sleep(POLL_SECONDS)

    def communicate(
        self,
        on_line: Callable[[str], None] | None = None,
        *,
        decode_errors: Literal["strict", "replace"] = "strict",
    ) -> tuple[str, str]:
        selector = selectors.DefaultSelector()
        encoding = locale.getpreferredencoding(False)
        decoders = [
            io.IncrementalNewlineDecoder(
                codecs.getincrementaldecoder(encoding)(errors=decode_errors),
                translate=True,
            )
            for _ in self.readers
        ]
        chunks: list[list[str]] = [[] for _ in self.readers]
        pending_lines = ["" for _ in self.readers]
        for index, descriptor in enumerate(self.readers):
            os.set_blocking(descriptor, False)
            selector.register(descriptor, selectors.EVENT_READ, index)
        late_reads = 0
        try:
            while selector.get_map() or self.state != "closed":
                if self.deadline is not None and time.monotonic() >= self.deadline:
                    # A closed group leaves at most one full pipe, which these reads
                    # empty. More output comes from an out-of-scope writer.
                    late_reads += 1
                    if late_reads > _LATE_READS:
                        raise CommandOwnershipError(_UNKNOWN)
                self.poll()
                for key, _mask in selector.select(0.05):
                    data = os.read(key.fd, 65536)
                    value = decoders[key.data].decode(data, final=not data)
                    chunks[key.data].append(value)
                    if on_line is not None:
                        pending = pending_lines[key.data] + value
                        while "\n" in pending:
                            line, pending = pending.split("\n", 1)
                            on_line(line + "\n")
                        if not data and pending:
                            on_line(pending)
                            pending = ""
                        pending_lines[key.data] = pending
                    if not data:
                        selector.unregister(key.fd)
                exit_observed = self.state == "closed"
                output_pending = bool(selector.get_map())
                if exit_observed and output_pending and not selector.select(0):
                    # After proven group closure, buffered output remains readable
                    # through EOF. EAGAIN instead proves an out-of-scope writer.
                    raise CommandOwnershipError(_UNKNOWN)
            if on_line is not None:
                for pending in pending_lines:
                    if pending:
                        on_line(pending)
            if self.returncode is None:
                raise CommandOwnershipError(_UNKNOWN)
            result = "".join(chunks[0]), "".join(chunks[1]) if len(chunks) > 1 else ""
            self.collection_complete = True
            self.connection.notify(
                "collected", id=self.identity, expires_at=self.deadline
            )
            return result
        except CommandOwnershipError as error:
            _record_uncertainty(self.connection.attachment, error, self.deadline)
            raise
        finally:
            selector.close()

    def interrupt(self, error: BaseException) -> None:
        if self.collection_complete:
            return
        deadline = min(
            self.deadline or float("inf"), time.monotonic() + CLEANUP_SECONDS
        )
        self.deadline = deadline
        if isinstance(error, CommandOwnershipError):
            _record_uncertainty(self.connection.attachment, error, deadline)
        try:
            self._update(
                self.connection.request(
                    "stop", id=self.identity, deadline=deadline, expires_at=deadline
                )
            )
            while (
                self.state not in {"closed", "unknown", "launch_failed"}
                and time.monotonic() < deadline
            ):
                time.sleep(min(POLL_SECONDS, max(0, deadline - time.monotonic())))
                self.poll()
            if self.state != "closed":
                raise CommandOwnershipError(_UNKNOWN)
        except CommandOwnershipError as cleanup_error:
            _record_uncertainty(self.connection.attachment, cleanup_error, deadline)
            error.add_note(_UNKNOWN)

    def dispose(self) -> None:
        self.connection.close()
        for descriptor in self.readers:
            with contextlib.suppress(OSError):
                os.close(descriptor)
        self.readers.clear()
