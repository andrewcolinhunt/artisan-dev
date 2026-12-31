"""Per-command process-tree subreaper communicating over a JSON-lines socketpair."""

from __future__ import annotations

import ctypes
import json
import os
import select
import selectors
import signal
import socket
import subprocess
import sys
import time
from contextlib import suppress
from typing import Any

CLEANUP_SECONDS = 10.0
TERM_SECONDS = 5.0
POLL_SECONDS = 0.01
_PR_SET_PDEATHSIG = 1
_PR_SET_CHILD_SUBREAPER = 36
_WAIT_ALL = 0x40000000


def redirect_stdio_to_devnull() -> None:
    """Point stdin/stdout/stderr at /dev/null so parent pipes reach EOF promptly."""
    devnull = os.open(os.devnull, os.O_RDWR)
    try:
        for fd in (0, 1, 2):
            with suppress(OSError):
                os.dup2(devnull, fd)
    finally:
        if devnull > 2:
            os.close(devnull)


def read_first_line(
    connection: socket.socket, timeout: float
) -> tuple[dict[str, Any], bytes]:
    """Read one JSON-lines launch request plus any already-buffered trailing bytes."""
    deadline = time.monotonic() + timeout
    buf = bytearray()
    while True:
        idx = buf.find(b"\n")
        if idx != -1:
            msg = json.loads(buf[:idx].decode("utf-8"))
            if not isinstance(msg, dict):
                err = "Invalid launch message"
                raise ValueError(err)
            return msg, bytes(buf[idx + 1 :])
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            err = "Timed out waiting for launch request"
            raise TimeoutError(err)
        connection.settimeout(remaining)
        chunk = connection.recv(65536)
        if not chunk:
            err = "Control socket closed before launch"
            raise EOFError(err)
        buf.extend(chunk)


def send_json_line(connection: socket.socket, message: dict[str, Any]) -> bool:
    """Write one JSON-lines control message; return False on socket disconnect."""
    payload = (json.dumps(message) + "\n").encode("utf-8")
    try:
        connection.settimeout(0.2)
        connection.sendall(payload)
        connection.setblocking(False)
    except OSError:
        return False
    return True


def _load_prctl() -> Any:
    libc = ctypes.CDLL(None, use_errno=True)
    libc.prctl.argtypes = [ctypes.c_int, *(ctypes.c_ulong,) * 4]
    libc.prctl.restype = ctypes.c_int
    return libc.prctl


def _group_absent(pgid: int) -> bool:
    try:
        os.killpg(pgid, 0)
    except ProcessLookupError:
        return True
    except PermissionError:
        return False
    return False


class _Subreaper:
    """Single-threaded process-tree reaper for one managed command."""

    def __init__(
        self,
        connection: socket.socket,
        prctl: Any | None,
        initial_buf: bytes = b"",
    ) -> None:
        self.connection = connection
        self.prctl = prctl
        self.selector = selectors.DefaultSelector()
        self.recv_buf = bytearray(initial_buf)
        self.connected = True
        self.leader_pid: int | None = None
        self._leader_proc: subprocess.Popen[bytes] | None = None
        self.leader_reaped = False
        self.returncode: int | None = None
        self.stopping = False
        self.deadline: float | None = None
        self.kill_at: float | None = None
        self.pgid_term_sent = False
        self.pgid_kill_sent = False
        self.term_sent: set[int] = set()
        self.uncertain = False
        self.reported_unknown = False
        self.kqueue: Any = None
        self.kqueue_fast_exit = False
        self.sigterm_received = False

    def send(self, message: dict[str, Any]) -> None:
        if self.connected and not send_json_line(self.connection, message):
            self._disconnect()

    def _disconnect(self) -> None:
        if not self.connected:
            return
        self.connected = False
        with suppress(KeyError, ValueError):
            self.selector.unregister(self.connection)
        self._start_stop(grace=TERM_SECONDS, timeout=CLEANUP_SECONDS)

    def _start_stop(self, *, grace: float, timeout: float) -> None:
        now = time.monotonic()
        new_deadline = now + max(0.0, timeout)
        new_kill_at = min(now + max(0.0, grace), new_deadline)
        self.stopping = True
        self.deadline = (
            min(self.deadline, new_deadline) if self.deadline else new_deadline
        )
        self.kill_at = (
            min(self.kill_at, new_kill_at, self.deadline)
            if self.kill_at is not None
            else min(new_kill_at, self.deadline)
        )

    def launch(self, request: dict[str, Any]) -> bool:
        argv, env, cwd = request.get("argv"), request.get("env"), request.get("cwd")
        pass_fds = tuple(int(fd) for fd in request.get("pass_fds", ()))
        valid = (
            request.get("type") == "launch"
            and isinstance(argv, list)
            and bool(argv)
            and all(isinstance(arg, str) for arg in argv)
            and isinstance(env, dict)
            and all(isinstance(k, str) and isinstance(v, str) for k, v in env.items())
            and (cwd is None or isinstance(cwd, str))
        )
        if not valid:
            self.send({"type": "launch_failed", "error": "invalid"})
            return False
        assert isinstance(argv, list)
        assert isinstance(env, dict)

        preexec = None
        if self.prctl is not None:
            prctl = self.prctl
            preexec = lambda: prctl(_PR_SET_PDEATHSIG, signal.SIGTERM, 0, 0, 0)  # noqa: E731

        started = time.perf_counter()
        try:
            proc = subprocess.Popen(
                argv,
                env=env,
                cwd=cwd,
                process_group=0,
                close_fds=True,
                pass_fds=pass_fds,
                # Single-threaded helper sets PR_SET_PDEATHSIG on its direct tool child.
                preexec_fn=preexec,  # noqa: PLW1509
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
            return False
        finally:
            for fd in pass_fds:
                with suppress(OSError):
                    os.close(fd)
            redirect_stdio_to_devnull()

        self.leader_pid = proc.pid
        self._leader_proc = proc
        proc.args = ()
        signal.signal(signal.SIGINT, signal.SIG_IGN)
        signal.signal(signal.SIGTERM, self._on_sigterm)
        if sys.platform == "darwin":
            self._init_kqueue(proc.pid)
        self.send(
            {
                "type": "launched",
                "pid": proc.pid,
                "launch_seconds": time.perf_counter() - started,
            }
        )
        self.connection.setblocking(False)
        self.selector.register(self.connection, selectors.EVENT_READ)
        return True

    def _on_sigterm(self, _signum: int, _frame: Any) -> None:
        self.sigterm_received = True

    def _init_kqueue(self, pid: int) -> None:
        if sys.platform == "darwin":
            self.kqueue = select.kqueue()
            event = select.kevent(
                pid,
                filter=select.KQ_FILTER_PROC,
                flags=select.KQ_EV_ADD | select.KQ_EV_ONESHOT,
                fflags=select.KQ_NOTE_EXIT,
            )
            try:
                self.kqueue.control([event], 0, 0)
            except ProcessLookupError:
                self.kqueue_fast_exit = True

    def _parse_control_buffer(self) -> None:
        while (idx := self.recv_buf.find(b"\n")) != -1:
            raw = bytes(self.recv_buf[:idx])
            del self.recv_buf[: idx + 1]
            if not raw:
                continue
            try:
                msg = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                self.uncertain = True
                self._start_stop(grace=0.0, timeout=CLEANUP_SECONDS)
                return
            if isinstance(msg, dict) and msg.get("type") == "cancel":
                self._start_stop(
                    grace=float(msg.get("grace", TERM_SECONDS)),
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
            self._disconnect()
            return
        if not chunk:
            self._disconnect()
            return
        self.recv_buf.extend(chunk)
        self._parse_control_buffer()

    def _signal_pgid(self, sig: int) -> None:
        if self.leader_pid is None or self.leader_reaped:
            return
        if sig == signal.SIGTERM and not self.pgid_term_sent:
            with suppress(ProcessLookupError, PermissionError):
                os.killpg(self.leader_pid, signal.SIGTERM)
            self.pgid_term_sent = True
        elif sig == signal.SIGKILL and not self.pgid_kill_sent:
            with suppress(ProcessLookupError, PermissionError):
                os.killpg(self.leader_pid, signal.SIGKILL)
            self.pgid_kill_sent = True

    def _signal_linux_children(self, sig: int) -> None:
        try:
            with open(f"/proc/self/task/{os.getpid()}/children") as handle:
                children = handle.read().split()
        except OSError:
            self.uncertain = True
            return
        for raw_pid in children:
            pid = int(raw_pid)
            try:
                os.waitid(
                    os.P_PID, pid, os.WEXITED | os.WNOHANG | os.WNOWAIT | _WAIT_ALL
                )
            except ChildProcessError:
                continue
            if sig == signal.SIGTERM and pid in self.term_sent:
                continue
            with suppress(ProcessLookupError, PermissionError):
                os.kill(pid, sig)
                if sig == signal.SIGTERM:
                    self.term_sent.add(pid)

    def _reap_linux(self) -> bool:
        while True:
            try:
                waited, status = os.waitpid(-1, os.WNOHANG | _WAIT_ALL)
            except ChildProcessError:
                return True
            if not waited:
                return False
            self.term_sent.discard(waited)
            if waited == self.leader_pid and not self.leader_reaped:
                self.leader_reaped = True
                self.returncode = os.waitstatus_to_exitcode(status)
                if self._leader_proc is not None:
                    self._leader_proc.returncode = self.returncode
                self.send({"type": "exited", "returncode": self.returncode})
                if not self.stopping:
                    grace = 0.0 if self.returncode == 0 else TERM_SECONDS
                    self._start_stop(grace=grace, timeout=CLEANUP_SECONDS)

    def _tick_darwin(self, now: float) -> bool:
        assert self.leader_pid is not None
        if (
            not self.stopping
            and not self.leader_reaped
            and (self.kqueue_fast_exit or bool(self.kqueue.control(None, 1, 0)))
        ):
            self._start_stop(grace=0.0, timeout=CLEANUP_SECONDS)
        if not self.stopping:
            return False
        assert self.kill_at is not None
        self._signal_pgid(signal.SIGKILL if now >= self.kill_at else signal.SIGTERM)
        if self.pgid_kill_sent and not self.leader_reaped:
            try:
                waited, status = os.waitpid(self.leader_pid, os.WNOHANG)
            except ChildProcessError:
                self.uncertain = True
                self.leader_reaped = True
            else:
                if waited:
                    self.leader_reaped = True
                    self.returncode = os.waitstatus_to_exitcode(status)
                    if self._leader_proc is not None:
                        self._leader_proc.returncode = self.returncode
                    self.send({"type": "exited", "returncode": self.returncode})
        return self.leader_reaped and _group_absent(self.leader_pid)

    def run(self) -> None:
        try:
            if self.recv_buf:
                self._parse_control_buffer()
            while True:
                if self.connected and self.selector.select(POLL_SECONDS):
                    self._drain_control()
                elif not self.connected:
                    time.sleep(POLL_SECONDS)

                if self.sigterm_received and not self.stopping:
                    self._start_stop(grace=TERM_SECONDS, timeout=CLEANUP_SECONDS)

                now = time.monotonic()
                if sys.platform == "linux":
                    if self.stopping:
                        assert self.kill_at is not None
                        sig = signal.SIGKILL if now >= self.kill_at else signal.SIGTERM
                        self._signal_pgid(sig)
                        self._signal_linux_children(sig)
                    done = self._reap_linux()
                else:
                    done = self._tick_darwin(now)

                if done:
                    late = self.deadline is not None and now >= self.deadline
                    if self.uncertain or late:
                        if not self.reported_unknown:
                            self.send(
                                {"type": "unknown", "reason": "Cleanup unconfirmed"}
                            )
                    else:
                        self.send({"type": "closed"})
                    return

                if self.stopping and self.deadline is not None and now >= self.deadline:
                    self.uncertain = True
                    self.kill_at = now
                    if not self.reported_unknown:
                        self.reported_unknown = True
                        self.send(
                            {"type": "unknown", "reason": "Cleanup deadline exceeded"}
                        )
                    if now >= self.deadline + CLEANUP_SECONDS:
                        return
        finally:
            if self._leader_proc is not None and self._leader_proc.returncode is None:
                self._leader_proc.returncode = 0
            if self.kqueue is not None:
                self.kqueue.close()
            self.selector.close()


def main() -> None:
    """Run one single-threaded subreaper for a single managed command."""
    signal.signal(signal.SIGCHLD, signal.SIG_DFL)
    prctl = _load_prctl() if sys.platform == "linux" else None
    if prctl is not None and prctl(_PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) != 0:
        err = ctypes.get_errno()
        raise OSError(err, os.strerror(err))
    with socket.socket(fileno=int(sys.argv[1])) as connection:
        try:
            request, leftover = read_first_line(connection, CLEANUP_SECONDS)
        except (OSError, EOFError, TimeoutError, ValueError):
            redirect_stdio_to_devnull()
            return
        reaper = _Subreaper(connection, prctl, initial_buf=leftover)
        if reaper.launch(request):
            reaper.run()


if __name__ == "__main__":
    main()
