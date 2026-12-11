"""Zero-dependency stdlib client for parent-worker callback IPC over AF_UNIX."""

from __future__ import annotations

import json
import os
import socket
import struct
import uuid
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

CALLBACK_SOCKET_ENV = "ARTISAN_CALLBACK_SOCKET"
CALLBACK_TOKEN_ENV = "ARTISAN_CALLBACK_TOKEN"
CALLBACK_DIR_ENV = "ARTISAN_CALLBACK_DIR"
CALLBACK_ENV = (CALLBACK_SOCKET_ENV, CALLBACK_TOKEN_ENV, CALLBACK_DIR_ENV)
CALLBACK_PROTOCOL_VERSION = 1
CALLBACK_FRAME_LIMIT = 16 * 1024 * 1024


class CallbackExecutionError(RuntimeError):
    """Structured error returned by the parent worker for a failed callback."""

    def __init__(
        self,
        *,
        error_type: str,
        message: str,
        error_code: str | None = None,
        remote_traceback: str = "",
    ) -> None:
        self.error_type = error_type
        self.error_code = error_code
        self.message = message
        self.remote_traceback = remote_traceback
        detail = f"{error_type}: {message}" if error_type else message
        if remote_traceback:
            detail = f"{detail}\n{remote_traceback}"
        super().__init__(detail)


def encode_frame(payload: Mapping[str, Any]) -> bytes:
    """Encode a bounded 4-byte big-endian length-prefixed UTF-8 JSON frame."""
    raw = json.dumps(payload, separators=(",", ":"), allow_nan=False).encode("utf-8")
    if not raw or len(raw) > CALLBACK_FRAME_LIMIT:
        msg = f"Callback frame length {len(raw)} exceeds limit {CALLBACK_FRAME_LIMIT}"
        raise ValueError(msg)
    return struct.pack("!I", len(raw)) + raw


def send_frame(connection: socket.socket, payload: Mapping[str, Any]) -> None:
    """Write one complete framed JSON message to a connected Unix socket."""
    connection.sendall(encode_frame(payload))


def _read_exact(connection: socket.socket, length: int) -> bytes:
    data = bytearray()
    while len(data) < length:
        chunk = connection.recv(length - len(data))
        if not chunk:
            msg = "Callback IPC peer disconnected before completing frame"
            raise EOFError(msg)
        data.extend(chunk)
    return bytes(data)


def receive_frame(connection: socket.socket) -> dict[str, Any]:
    """Read one bounded 4-byte big-endian length-prefixed UTF-8 JSON frame."""
    header = _read_exact(connection, 4)
    length = struct.unpack("!I", header)[0]
    if not 0 < length <= CALLBACK_FRAME_LIMIT:
        msg = f"Invalid callback frame length: {length}"
        raise ValueError(msg)
    raw = _read_exact(connection, length)
    parsed = json.loads(raw.decode("utf-8"))
    if not isinstance(parsed, dict):
        msg = "Callback IPC frame must decode to a JSON object"
        raise ValueError(msg)
    return parsed


class CallbackClient:
    """Stdlib-only client for invoking operations hosted by the parent worker."""

    def __init__(
        self,
        socket_path: str | Path,
        token: str,
        callback_dir: str | Path,
    ) -> None:
        self.socket_path = Path(socket_path)
        self.token = token
        self.callback_dir = Path(callback_dir)
        if not str(self.socket_path) or not self.token or not str(self.callback_dir):
            msg = "Callback client requires non-empty socket_path, token, and callback_dir"
            raise ValueError(msg)

    @classmethod
    def is_configured(cls, env: Mapping[str, str] | None = None) -> bool:
        """Report whether the callback IPC environment variables are present."""
        source = os.environ if env is None else env
        return bool(
            source.get(CALLBACK_SOCKET_ENV)
            and source.get(CALLBACK_TOKEN_ENV)
            and source.get(CALLBACK_DIR_ENV)
        )

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> CallbackClient:
        """Construct a client from the ARTISAN_CALLBACK_* environment variables."""
        source = os.environ if env is None else env
        socket_path = source.get(CALLBACK_SOCKET_ENV)
        token = source.get(CALLBACK_TOKEN_ENV)
        callback_dir = source.get(CALLBACK_DIR_ENV)
        if not socket_path or not token or not callback_dir:
            msg = (
                f"Callback IPC environment variables {CALLBACK_ENV} are not configured"
            )
            raise RuntimeError(msg)
        return cls(socket_path, token, callback_dir)

    def prepare_call_dir(self, call_id: str | None = None) -> tuple[str, Path, Path]:
        """Allocate `<callback_dir>/<call_id>/in/` for input blob staging."""
        resolved_id = call_id or uuid.uuid4().hex
        call_dir = self.callback_dir / resolved_id
        in_dir = call_dir / "in"
        in_dir.mkdir(parents=True, exist_ok=True)
        return resolved_id, call_dir, in_dir

    def call_operation(
        self,
        selection_key: str,
        *,
        inputs: Mapping[str, Sequence[Mapping[str, Any]]] | None = None,
        params: Mapping[str, Any] | None = None,
        associations: Sequence[Mapping[str, Any]] | None = None,
        config_references: Sequence[Mapping[str, Any]] | None = None,
        definition_identity: Mapping[str, Any] | None = None,
        call_id: str | None = None,
    ) -> dict[str, Any]:
        """Invoke a configured operation over the parent-worker Unix socket."""
        resolved_id = call_id or uuid.uuid4().hex
        request: dict[str, Any] = {
            "protocol_version": CALLBACK_PROTOCOL_VERSION,
            "token": self.token,
            "call_id": resolved_id,
            "selection_key": selection_key,
            "definition_identity": (
                dict(definition_identity) if definition_identity is not None else None
            ),
            "params": dict(params or {}),
            "inputs": {
                role: [dict(item) for item in items]
                for role, items in (inputs or {}).items()
            },
            "associations": [dict(item) for item in (associations or ())],
            "config_references": [dict(item) for item in (config_references or ())],
        }
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
            connection.connect(str(self.socket_path))
            send_frame(connection, request)
            reply = receive_frame(connection)
        if reply.get("protocol_version") != CALLBACK_PROTOCOL_VERSION:
            msg = f"Unsupported callback reply protocol version: {reply.get('protocol_version')!r}"
            raise RuntimeError(msg)
        if reply.get("call_id") != resolved_id:
            msg = "Callback reply call_id does not match request"
            raise RuntimeError(msg)
        status = reply.get("status")
        if status == "ok":
            return reply
        if status == "error":
            raise CallbackExecutionError(
                error_type=str(reply.get("error_type", "RuntimeError")),
                error_code=(
                    str(reply["error_code"])
                    if reply.get("error_code") is not None
                    else None
                ),
                message=str(reply.get("message", "Callback execution failed")),
                remote_traceback=str(reply.get("traceback", "")),
            )
        msg = f"Invalid callback reply status: {status!r}"
        raise RuntimeError(msg)


def call_operation(
    selection_key: str,
    *,
    inputs: Mapping[str, Sequence[Mapping[str, Any]]] | None = None,
    params: Mapping[str, Any] | None = None,
    associations: Sequence[Mapping[str, Any]] | None = None,
    config_references: Sequence[Mapping[str, Any]] | None = None,
    definition_identity: Mapping[str, Any] | None = None,
    call_id: str | None = None,
) -> dict[str, Any]:
    """Invoke a configured operation using ARTISAN_CALLBACK_* from os.environ."""
    return CallbackClient.from_env().call_operation(
        selection_key,
        inputs=inputs,
        params=params,
        associations=associations,
        config_references=config_references,
        definition_identity=definition_identity,
        call_id=call_id,
    )
