"""Nested-safe synchronous Docker container supervisor over a JSON-lines socketpair."""

from __future__ import annotations

import json
import os
import re
import selectors
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
from contextlib import suppress
from pathlib import Path
from typing import Any

from artisan.utils._command_tree import (
    CLEANUP_SECONDS,
    POLL_SECONDS,
    read_first_line,
    redirect_stdio_to_devnull,
    send_json_line,
)

DOCKER_TERM_SECONDS = 3.0
NESTED_DEADLINE_SECONDS = 4.5
_CONTAINER_ID = re.compile(r"^[0-9a-f]{64}$")


class _DockerSupervisor:
    """Own one Docker container in its own process group with synchronous teardown."""

    def __init__(self, connection: socket.socket, initial_buf: bytes = b"") -> None:
        self.connection = connection
        self.selector = selectors.DefaultSelector()
        self.recv_buf = bytearray(initial_buf)
        self.connected = True
        self.cancelled = False
        self.deadline: float | None = None
        self.kill_at: float | None = None
        self._sig_r, self._sig_w = os.pipe()
        os.set_blocking(self._sig_r, False)
        os.set_blocking(self._sig_w, False)
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        signal.signal(signal.SIGTERM, lambda *_: None)
        signal.set_wakeup_fd(self._sig_w, warn_on_full_buffer=False)
        self.selector.register(self._sig_r, selectors.EVENT_READ, "signal")

    def send(self, message: dict[str, Any]) -> None:
        if self.connected and not send_json_line(self.connection, message):
            self._disconnect_cancel()

    def _disconnect_cancel(self) -> None:
        if self.connected:
            self.connected = False
            with suppress(KeyError, ValueError):
                self.selector.unregister(self.connection)
        self._trigger_cancel(grace=DOCKER_TERM_SECONDS, timeout=CLEANUP_SECONDS)

    def _trigger_cancel(self, *, grace: float, timeout: float) -> None:
        now = time.monotonic()
        new_deadline = now + max(0.0, timeout)
        inner_grace = min(max(0.0, grace), DOCKER_TERM_SECONDS, max(0.0, timeout - 0.5))
        new_kill_at = min(now + inner_grace, new_deadline)
        self.cancelled = True
        self.deadline = (
            min(self.deadline, new_deadline) if self.deadline else new_deadline
        )
        self.kill_at = (
            min(self.kill_at, new_kill_at, self.deadline)
            if self.kill_at is not None
            else min(new_kill_at, self.deadline)
        )

    def _poll_events(self, wait_seconds: float = POLL_SECONDS) -> None:
        for key, _mask in self.selector.select(max(0.0, wait_seconds)):
            if key.data == "signal":
                with suppress(BlockingIOError, OSError):
                    os.read(self._sig_r, 64)
                self._trigger_cancel(
                    grace=min(DOCKER_TERM_SECONDS, 2.0),
                    timeout=NESTED_DEADLINE_SECONDS,
                )
            elif key.data == "control":
                self._drain_control()

    def _parse_control_buffer(self) -> None:
        while (idx := self.recv_buf.find(b"\n")) != -1:
            raw = bytes(self.recv_buf[:idx])
            del self.recv_buf[: idx + 1]
            if not raw:
                continue
            with suppress(UnicodeDecodeError, json.JSONDecodeError):
                msg = json.loads(raw.decode("utf-8"))
                if isinstance(msg, dict) and msg.get("type") == "cancel":
                    self._trigger_cancel(
                        grace=float(msg.get("grace", DOCKER_TERM_SECONDS)),
                        timeout=float(msg.get("timeout", CLEANUP_SECONDS)),
                    )

    def _drain_control(self) -> None:
        if not self.connected:
            return
        try:
            chunk = self.connection.recv(65536)
        except BlockingIOError:
            return
        except OSError:
            self._disconnect_cancel()
            return
        if not chunk:
            self._disconnect_cancel()
            return
        self.recv_buf.extend(chunk)
        self._parse_control_buffer()

    def _run_cli(
        self,
        argv: list[str],
        env: dict[str, str],
        cwd: str | None,
        *,
        until: float,
    ) -> int | None:
        proc = subprocess.Popen(
            argv,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            env=env,
            cwd=cwd,
            close_fds=True,
        )
        while proc.poll() is None:
            self._poll_events(POLL_SECONDS)
            limit = min(until, self.deadline) if self.deadline is not None else until
            if time.monotonic() >= limit:
                proc.kill()
                proc.wait()
                return None
        limit = min(until, self.deadline) if self.deadline is not None else until
        return proc.returncode if time.monotonic() < limit else None

    def _force_rm(
        self, prefix: list[str], cid: str, env: dict[str, str], cwd: str | None
    ) -> bool:
        deadline = self.deadline or (time.monotonic() + CLEANUP_SECONDS)
        return (
            self._run_cli(
                [*prefix, "rm", "--force", "--volumes", cid],
                env,
                cwd,
                until=deadline,
            )
            == 0
        )

    def _read_cid(self, cidfile: Path, stdout_bytes: bytes) -> str | None:
        raw = ""
        if cidfile.is_file():
            with suppress(OSError):
                raw = cidfile.read_text(encoding="ascii", errors="replace").strip()
        raw = raw or stdout_bytes.decode("ascii", errors="replace").strip()
        return raw if _CONTAINER_ID.fullmatch(raw) else None

    def _create_container(
        self,
        prefix: list[str],
        create_args: list[str],
        cidfile: Path,
        env: dict[str, str],
        cwd: str | None,
    ) -> tuple[str | None, str | None]:
        try:
            proc = subprocess.Popen(
                [*prefix, "create", "--cidfile", str(cidfile), *create_args],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=None,
                env=env,
                cwd=cwd,
                close_fds=True,
            )
        except (OSError, ValueError) as exc:
            kind = (
                "missing"
                if isinstance(exc, FileNotFoundError)
                else "invalid"
                if isinstance(exc, ValueError)
                else "os"
            )
            self.send({"type": "launch_failed", "error": kind})
            return None, "launch_failed"

        assert proc.stdout is not None
        os.set_blocking(proc.stdout.fileno(), False)
        out = bytearray()
        while proc.poll() is None:
            self._poll_events(POLL_SECONDS)
            with suppress(BlockingIOError):
                if chunk := proc.stdout.read(65536):
                    out.extend(chunk)
            if self.deadline is not None and time.monotonic() >= self.deadline:
                proc.kill()
                proc.wait()
                if cid := self._read_cid(cidfile, bytes(out)):
                    self._force_rm(prefix, cid, env, cwd)
                return None, "Docker create timed out"
        with suppress(BlockingIOError):
            if rest := proc.stdout.read():
                out.extend(rest)
        proc.stdout.close()
        cid = self._read_cid(cidfile, bytes(out))
        if proc.returncode != 0 or cid is None:
            return None, "Docker create did not yield a container ID"
        return cid, None

    def run(self, request: dict[str, Any]) -> None:
        docker_create = request.get("docker_create")
        env = request.get("env")
        cwd = request.get("cwd")
        valid = (
            request.get("type") == "launch"
            and isinstance(docker_create, list)
            and len(docker_create) >= 2
            and docker_create[1] == "create"
            and all(isinstance(arg, str) for arg in docker_create)
            and isinstance(env, dict)
            and all(isinstance(k, str) and isinstance(v, str) for k, v in env.items())
            and (cwd is None or isinstance(cwd, str))
        )
        if not valid:
            self.send({"type": "launch_failed", "error": "invalid"})
            return
        assert isinstance(docker_create, list)
        assert isinstance(env, dict)

        self.connection.setblocking(False)
        self.selector.register(self.connection, selectors.EVENT_READ, "control")
        if self.recv_buf:
            self._parse_control_buffer()
        if bool(self.cancelled):
            redirect_stdio_to_devnull()
            self.send({"type": "closed"})
            return

        docker_bin = docker_create[0]
        if env.get("DOCKER_HOST"):
            prefix = [docker_bin, "--host", env["DOCKER_HOST"]]
            cli_env = {
                k: v
                for k, v in env.items()
                if k not in {"DOCKER_HOST", "DOCKER_CONTEXT"}
            }
        else:
            prefix, cli_env = [docker_bin], dict(env)

        tmpdir = tempfile.mkdtemp(prefix="artisan-docker-cid-")
        cidfile = Path(tmpdir) / "cid"
        try:
            started = time.perf_counter()
            cid, err = self._create_container(
                prefix, docker_create[2:], cidfile, cli_env, cwd
            )
            if cid is None:
                if err != "launch_failed":
                    self.send({"type": "unknown", "reason": err})
                return

            if bool(self.cancelled):
                redirect_stdio_to_devnull()
                ok = self._force_rm(prefix, cid, cli_env, cwd)
                self.send(
                    {"type": "closed"}
                    if ok
                    else {"type": "unknown", "reason": "Docker cancel removal failed"}
                )
                return

            try:
                start_proc = subprocess.Popen(
                    [*prefix, "start", "--attach", cid],
                    env=cli_env,
                    cwd=cwd,
                    close_fds=True,
                )
            except (OSError, ValueError):
                redirect_stdio_to_devnull()
                self._force_rm(prefix, cid, cli_env, cwd)
                self.send(
                    {"type": "unknown", "reason": "Docker start failed to launch"}
                )
                return

            self.send(
                {
                    "type": "launched",
                    "pid": start_proc.pid,
                    "launch_seconds": time.perf_counter() - started,
                }
            )
            redirect_stdio_to_devnull()

            while start_proc.poll() is None and not self.cancelled:
                self._poll_events(POLL_SECONDS)

            if not bool(self.cancelled):
                self.send({"type": "exited", "returncode": start_proc.returncode})
                rm_rc = self._run_cli(
                    [*prefix, "rm", "--volumes", cid],
                    cli_env,
                    cwd,
                    until=time.monotonic() + CLEANUP_SECONDS,
                )
                if rm_rc == 0:
                    self.send({"type": "closed"})
                    return
                self._force_rm(prefix, cid, cli_env, cwd)
                self.send(
                    {
                        "type": "unknown",
                        "reason": "Container remained running after attach exit; forced removal executed",
                    }
                )
                return

            assert self.kill_at is not None
            if start_proc.poll() is None and time.monotonic() < self.kill_at:
                self._run_cli(
                    [*prefix, "kill", "--signal", "TERM", cid],
                    cli_env,
                    cwd,
                    until=self.kill_at,
                )
                while start_proc.poll() is None and time.monotonic() < self.kill_at:
                    self._poll_events(POLL_SECONDS)

            removed = self._force_rm(prefix, cid, cli_env, cwd)
            if start_proc.poll() is None:
                start_proc.kill()
                start_proc.wait()
            if removed:
                self.send({"type": "exited", "returncode": start_proc.returncode})
                self.send({"type": "closed"})
            else:
                self.send({"type": "unknown", "reason": "Docker force-removal failed"})
        finally:
            redirect_stdio_to_devnull()
            shutil.rmtree(tmpdir, ignore_errors=True)
            signal.set_wakeup_fd(-1)
            self.selector.close()
            for fd in (self._sig_r, self._sig_w):
                with suppress(OSError):
                    os.close(fd)


def main() -> None:
    """Supervise one Docker container lifecycle over a bidirectional socketpair."""
    with socket.socket(fileno=int(sys.argv[1])) as connection:
        try:
            request, leftover = read_first_line(connection, CLEANUP_SECONDS)
        except (OSError, EOFError, TimeoutError, ValueError):
            redirect_stdio_to_devnull()
            return
        supervisor = _DockerSupervisor(connection, initial_buf=leftover)
        supervisor.run(request)


if __name__ == "__main__":
    main()
