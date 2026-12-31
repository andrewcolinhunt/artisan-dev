"""Black-box operational invariants for managed command process supervision."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import threading
import time
from contextlib import suppress
from pathlib import Path

import pytest

from artisan.utils.command_supervisor import CommandScope, ManagedProcess

pytestmark = pytest.mark.skipif(
    sys.platform != "linux", reason="Linux process-tree supervision invariants"
)

_SETSID_DOUBLE_FORK_TOOL = r"""
import os, pathlib, signal, sys, time

tool_pid_file = pathlib.Path(sys.argv[1])
grandchild_pid_file = pathlib.Path(sys.argv[2])

child = os.fork()
if child == 0:
    os.setsid()
    grandchild = os.fork()
    if grandchild != 0:
        os._exit(0)
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    signal.alarm(30)
    with open(os.devnull, "r+b") as null:
        for fd in (0, 1, 2):
            os.dup2(null.fileno(), fd)
    grandchild_pid_file.write_text(str(os.getpid()))
    while True:
        time.sleep(0.05)

os.waitpid(child, 0)
while not grandchild_pid_file.exists() or not grandchild_pid_file.read_text().strip():
    time.sleep(0.01)
tool_pid_file.write_text(str(os.getpid()))
signal.alarm(30)
while True:
    time.sleep(0.05)
"""

_CONTROLLER_SCRIPT = r"""
import os, sys
from artisan.utils.external_tools import run_command


class _DirectEnv:
    cancellation_scope = "process_group"
    env: dict[str, str] = {}
    public_env: tuple[str, ...] = ()

    def wrap_command(self, command: list[str], cwd: str | None = None) -> list[str]:
        return list(command)

    def prepare_env(self) -> dict[str, str]:
        return dict(os.environ)


run_command(
    _DirectEnv(),
    [sys.executable, "-c", sys.argv[1], sys.argv[2], sys.argv[3]],
)
"""


def _wait_pid_file(path: Path, *, timeout: float = 10.0) -> int:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            text = path.read_text().strip()
            if text.isdigit():
                return int(text)
        time.sleep(0.01)
    pytest.fail(f"Timed out waiting for PID file {path}")


def _wait_pid_gone(pid: int, *, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return
        time.sleep(0.02)
    pytest.fail(f"Process {pid} survived past cleanup timeout")


def test_controller_sigkill_reaps_setsid_double_forked_grandchild(
    tmp_path: Path,
) -> None:
    """SIGKILLing the controller terminates both the tool and a setsid double-fork."""
    tool_pid_file = tmp_path / "tool.pid"
    grandchild_pid_file = tmp_path / "grandchild.pid"
    controller = subprocess.Popen(
        [
            sys.executable,
            "-c",
            _CONTROLLER_SCRIPT,
            _SETSID_DOUBLE_FORK_TOOL,
            str(tool_pid_file),
            str(grandchild_pid_file),
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    tool_pid: int | None = None
    grandchild_pid: int | None = None
    try:
        tool_pid = _wait_pid_file(tool_pid_file)
        grandchild_pid = _wait_pid_file(grandchild_pid_file)
        os.kill(tool_pid, 0)
        os.kill(grandchild_pid, 0)

        os.kill(controller.pid, signal.SIGKILL)
        assert controller.wait(timeout=5) == -signal.SIGKILL

        _wait_pid_gone(tool_pid, timeout=12.0)
        _wait_pid_gone(grandchild_pid, timeout=12.0)
    finally:
        if controller.returncode is None:
            controller.kill()
            controller.wait(timeout=5)
        for pid in (tool_pid, grandchild_pid):
            if pid is not None:
                with suppress(ProcessLookupError):
                    os.kill(pid, signal.SIGKILL)
        for stream in (controller.stdout, controller.stderr):
            if stream is not None:
                stream.close()


def test_thread_pool_exit_does_not_kill_managed_command(tmp_path: Path) -> None:
    """Exiting the spawning Python thread never kills a still-owned managed command."""
    ready_file = tmp_path / "ready"
    release_file = tmp_path / "release"
    tool_code = (
        "import pathlib, signal, sys, time\n"
        "signal.alarm(20)\n"
        "ready, release = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])\n"
        "ready.write_text('ready')\n"
        "while not release.exists():\n"
        "    time.sleep(0.01)\n"
        "print('survived-thread-exit', flush=True)\n"
    )

    scope = CommandScope()
    launched: list[ManagedProcess] = []
    errors: list[BaseException] = []

    def spawn_and_exit() -> None:
        try:
            cmd = ManagedProcess(
                [sys.executable, "-c", tool_code, str(ready_file), str(release_file)],
                dict(os.environ),
                None,
                merged=False,
                external=False,
                scope=scope,
            )
            launched.append(cmd)
        except BaseException as exc:
            errors.append(exc)

    try:
        spawner = threading.Thread(target=spawn_and_exit, name="ephemeral-spawner")
        spawner.start()
        spawner.join(timeout=10)
        assert not spawner.is_alive()
        assert not errors, f"Spawner thread failed: {errors[0]}"
        assert len(launched) == 1
        command = launched[0]

        deadline = time.monotonic() + 10
        while not ready_file.exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        assert ready_file.exists()

        # Let the exited OS thread be completely torn down before releasing the child.
        time.sleep(0.25)
        release_file.write_text("go")

        stdout, stderr = command.communicate()
        assert command.returncode == 0
        assert stdout == "survived-thread-exit\n"
        assert stderr == ""
    finally:
        for cmd in launched:
            cmd.dispose()
        scope.finish(time.monotonic() + 5)
