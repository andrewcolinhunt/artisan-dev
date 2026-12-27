"""Unit admission and on-demand command ownership on a Linux execution host."""

from __future__ import annotations

import contextlib
import secrets
import socketserver
import threading
import time
from collections.abc import Callable
from concurrent.futures import CancelledError
from typing import Any, cast

from artisan.utils._command_supervisor import CLEANUP_SECONDS, receive, send
from artisan.utils.command_supervisor import (
    Attachment,
    CommandOwnershipError,
    CommandSupervisor,
    OwnershipOutcome,
    _Connection,
    _validate_attachment,
)


class UnitCommandGate:
    """Keep cancellation responsive while the first admitted command starts its owner."""

    def __init__(self) -> None:
        self.secret = secrets.token_hex(32)
        self.owner: CommandSupervisor | None = None
        self._lock = threading.Lock()
        self._starting = threading.Lock()
        self._deadline: float | None = None
        self._failed = False
        self._finished = False

    def check(self) -> None:
        with self._lock:
            self._check_open()

    def _check_open(self) -> None:
        if self._failed:
            raise CommandOwnershipError()
        if self._deadline is not None or self._finished:
            raise CancelledError()

    def activate(self) -> Attachment:
        with self._starting:
            with self._lock:
                self._check_open()
                if self.owner is not None:
                    return self.owner.attachment
            try:
                owner = CommandSupervisor.start(secret=self.secret)
            except BaseException:
                with self._lock:
                    self._failed = True
                raise
            with self._lock:
                self.owner = owner
                if self._deadline is not None:
                    owner.request_close(self._deadline)
                self._check_open()
                return owner.attachment

    def request_close(self, deadline: float) -> None:
        with self._lock:
            self._deadline = min(self._deadline or deadline, deadline)
            if self.owner is not None:
                self.owner.request_close(self._deadline)

    def finish(self, deadline: float) -> OwnershipOutcome:
        with self._lock:
            self._finished = True
            self._deadline = min(self._deadline or deadline, deadline)
        if not self._starting.acquire(timeout=max(0, deadline - time.monotonic())):
            return OwnershipOutcome(
                "unknown", reason="Unit owner startup is unresolved"
            )
        try:
            if self._failed:
                return OwnershipOutcome("unknown", reason="Unit owner startup failed")
            if self.owner is None:
                return OwnershipOutcome("closed")
            return self.owner.finish(self._deadline)
        finally:
            self._starting.release()


class RemoteUnitGate:
    """Ask the surviving local controller to validate entry or activate one owner."""

    def __init__(self, attachment: Attachment) -> None:
        self.attachment = _validate_attachment(attachment)

    def _request(self, kind: str) -> dict[str, Any]:
        deadline = time.monotonic() + CLEANUP_SECONDS
        connection = _Connection(self.attachment, expires_at=deadline)
        try:
            # Activation may include a cold interpreter start.
            send(
                connection.socket,
                {
                    "type": kind,
                    "capability": self.attachment["secret"],
                },
                expires_at=deadline,
            )
            response = receive(connection.socket, expires_at=deadline)
        except (OSError, EOFError, ValueError) as error:
            raise CommandOwnershipError() from error
        finally:
            connection.close()
        if response.get("state") == "cancelled":
            raise CancelledError()
        if response.get("state") != "open":
            raise CommandOwnershipError()
        return response

    def check(self) -> None:
        self._request("check")

    def activate(self) -> Attachment:
        return _validate_attachment(self._request("activate").get("attachment"))


class PackedUnitGate(UnitCommandGate):
    """One unit capability on a worker's shared control socket.

    A worker asks for its first check just before it loads the unit. ``on_start``
    sees that request before the worker does any of the unit's work, and refuses the
    unit by raising.
    """

    def __init__(
        self, endpoint: str, on_start: Callable[[PackedUnitGate], None]
    ) -> None:
        super().__init__()
        self.started = False
        self._on_start = on_start
        self.attachment = {
            "socket": endpoint,
            "secret": secrets.token_hex(32),
            "scope": "root",
            "parent": "",
        }

    def check(self) -> None:
        super().check()
        if not self.started:
            self._on_start(self)
            self.started = True


class _GateRequest(socketserver.BaseRequestHandler):
    def handle(self) -> None:
        server = cast(PackGateServer, self.server)
        connection = self.request
        deadline = time.monotonic() + CLEANUP_SECONDS
        try:
            request = receive(connection, expires_at=deadline)
            response: dict[str, Any] = {"state": "rejected"}
            token = request.get("capability")
            gate = server.gates.get(token) if isinstance(token, str) else None
            if gate is not None:
                if request.get("type") == "activate":
                    response = {"state": "open", "attachment": gate.activate()}
                elif request.get("type") == "check":
                    gate.check()
                    response = {"state": "open"}
        except CancelledError:
            response = {"state": "cancelled"}
        except (CommandOwnershipError, EOFError, OSError, ValueError):
            response = {"state": "unknown"}
        with contextlib.suppress(EOFError, OSError, ValueError):
            send(connection, response, expires_at=deadline)


class PackGateServer(socketserver.UnixStreamServer):
    """Answer admission and activation for every unit using one local socket."""

    def __init__(self, endpoint: str, gates: list[PackedUnitGate]) -> None:
        self.gates = {gate.attachment["secret"]: gate for gate in gates}
        super().__init__(endpoint, _GateRequest)
        self._thread = threading.Thread(
            target=self.serve_forever, args=(0.01,), name="artisan-unit-admission"
        )
        try:
            self._thread.start()
        except BaseException:
            self.server_close()
            raise

    def close(self) -> None:
        self.shutdown()
        self._thread.join()
        self.server_close()
