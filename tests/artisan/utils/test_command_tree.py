"""Linux descendant ownership survives process-group and session changes."""

from __future__ import annotations

import os
import signal
import sys
import time
from concurrent.futures import CancelledError
from pathlib import Path

import pytest
from fixtures.commands import IdentityCommandEnvironment

from artisan.utils.command_supervisor import (
    CommandOwnershipError,
    CommandScope,
    ManagedProcess,
)
from artisan.utils.external_tools import run_command

pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="Linux subreaper proof")

_DETACH = r"""
import os, pathlib, signal, sys, time
marker = pathlib.Path(sys.argv[1])
child = os.fork()
if not child:
    os.setsid()
    if sys.argv[2] == 'double':
        if os.fork():
            os._exit(0)
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    signal.alarm(15)
    with open(os.devnull, 'r+b') as null:
        for fd in (0, 1, 2):
            os.dup2(null.fileno(), fd)
    marker.write_text(str(os.getpid()))
    while True:
        time.sleep(.01)
while not marker.exists():
    time.sleep(.005)
if len(sys.argv) > 3:
    signal.alarm(15)
    time.sleep(12)
print('finished', flush=True)
os._exit(0)
"""


def _wait_path(path: Path) -> None:
    deadline = time.monotonic() + 5
    while not path.exists() and time.monotonic() < deadline:
        time.sleep(0.01)
    assert path.exists()


@pytest.mark.parametrize("fork_mode", ["single", "double"])
@pytest.mark.parametrize("streaming", [False, True])
def test_natural_completion_reaps_detached_descendants(
    tmp_path: Path, fork_mode: str, streaming: bool
) -> None:
    marker = tmp_path / "child.pid"
    result = run_command(
        IdentityCommandEnvironment(),
        [sys.executable, "-c", _DETACH, str(marker), fork_mode],
        stream_output=streaming,
    )
    assert result.stdout == "finished\n"
    with pytest.raises(ProcessLookupError):
        os.kill(int(marker.read_text()), 0)


@pytest.mark.parametrize("fork_mode", ["single", "double"])
def test_cancelling_one_command_reaps_detached_children_and_preserves_sibling(
    tmp_path: Path, fork_mode: str
) -> None:
    scope = CommandScope()
    commands: list[ManagedProcess] = []
    try:
        for index in range(2):
            marker = tmp_path / f"{index}.pid"
            commands.append(
                ManagedProcess(
                    [sys.executable, "-c", _DETACH, str(marker), fork_mode, "hold"],
                    dict(os.environ),
                    None,
                    merged=False,
                    external=False,
                    scope=scope,
                )
            )
            _wait_path(marker)
        commands[0].request_cancel(time.monotonic() + 6, immediate=True)
        assert commands[0].wait_closed(time.monotonic() + 6).state == "closed"
        with pytest.raises(ProcessLookupError):
            os.kill(int((tmp_path / "0.pid").read_text()), 0)
        os.kill(int((tmp_path / "1.pid").read_text()), 0)
        commands[1].request_cancel(time.monotonic() + 6, immediate=True)
        assert commands[1].wait_closed(time.monotonic() + 6).state == "closed"
        with pytest.raises(ProcessLookupError):
            os.kill(int((tmp_path / "1.pid").read_text()), 0)
        assert scope.finish(time.monotonic() + 3).state == "closed"
    finally:
        scope.request_close(time.monotonic() + 3, immediate=True)
        for command in commands:
            command.dispose()
        scope.finish(time.monotonic() + 3)


def test_killed_subreaper_cannot_claim_closed_group() -> None:
    proc = ManagedProcess(
        [sys.executable, "-c", "import time; time.sleep(10)"],
        dict(os.environ),
    )
    try:
        proc.wait_for_launch()
        assert proc.helper_pid is not None
        os.kill(proc.helper_pid, signal.SIGKILL)
        with pytest.raises(CommandOwnershipError):
            proc.communicate()
        assert proc.state == "unknown"
    finally:
        proc.dispose()


def test_short_deadline_marks_unknown_sticky_while_reaping_detached_child(
    tmp_path: Path,
) -> None:
    marker = tmp_path / "child.pid"
    proc = ManagedProcess(
        [sys.executable, "-c", _DETACH, str(marker), "double", "hold"],
        dict(os.environ),
    )
    try:
        _wait_path(marker)
        proc.request_cancel(time.monotonic() - 0.001, immediate=True)
        outcome = proc.wait_closed(time.monotonic() + 0.05)
        assert outcome.state == "unknown"
        assert proc.state == "unknown"
        deadline = time.monotonic() + 5
        pid = int(marker.read_text())
        while time.monotonic() < deadline:
            try:
                os.kill(pid, 0)
            except ProcessLookupError:
                break
            time.sleep(0.02)
        with pytest.raises(ProcessLookupError):
            os.kill(pid, 0)
    finally:
        proc.dispose()


def test_cancelled_command_raises_cancelled_error_after_confirmed_cleanup(
    tmp_path: Path,
) -> None:
    marker = tmp_path / "child.pid"
    scope = CommandScope()
    proc = ManagedProcess(
        [sys.executable, "-c", _DETACH, str(marker), "double", "hold"],
        dict(os.environ),
        scope=scope,
    )
    try:
        _wait_path(marker)
        scope.request_close(time.monotonic() + 6, immediate=True)
        with pytest.raises(CancelledError):
            proc.communicate()
        with pytest.raises(ProcessLookupError):
            os.kill(int(marker.read_text()), 0)
    finally:
        proc.dispose()
        scope.finish(time.monotonic() + 3)
