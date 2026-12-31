"""Unit and process tests for CommandScope and ManagedProcess."""

from __future__ import annotations

import json
import os
import signal
import sys
import time
from concurrent.futures import CancelledError, ThreadPoolExecutor
from contextlib import suppress
from pathlib import Path

import pytest

from artisan.utils.command_supervisor import (
    CommandOwnershipError,
    CommandScope,
    ManagedProcess,
)

pytestmark = pytest.mark.skipif(
    sys.platform not in {"linux", "darwin"},
    reason="Process-tree supervision requires Linux or macOS",
)


def _wait_file(path: Path, *, timeout: float = 10.0) -> str:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if path.exists():
            text = path.read_text().strip()
            if text:
                return text
        time.sleep(0.01)
    pytest.fail(f"Timed out waiting for {path}")


def test_managed_process_preserves_exit_code_cwd_env_and_streams(
    tmp_path: Path,
) -> None:
    code = (
        "import os, sys; "
        "print(os.getcwd()); "
        "print(os.environ['PROOF_VALUE']); "
        "print('stderr-line', file=sys.stderr); "
        "raise SystemExit(23)"
    )
    scope = CommandScope()
    proc = ManagedProcess(
        [sys.executable, "-c", code],
        {**os.environ, "PROOF_VALUE": "snapshot"},
        str(tmp_path),
        scope=scope,
    )
    try:
        stdout, stderr = proc.communicate()
    finally:
        proc.dispose()
    assert proc.returncode == 23
    assert stdout.splitlines() == [str(tmp_path), "snapshot"]
    assert stderr == "stderr-line\n"
    assert scope.finish().state == "closed"


def test_managed_process_closes_control_fds_before_exec() -> None:
    code = """
import json, os
inherited = []
for fd in range(3, 256):
    try:
        os.fstat(fd)
    except OSError:
        continue
    inherited.append(fd)
print(json.dumps(inherited))
"""
    proc = ManagedProcess([sys.executable, "-c", code], dict(os.environ))
    try:
        stdout, stderr = proc.communicate()
    finally:
        proc.dispose()
    assert proc.returncode == 0
    assert stderr == ""
    assert json.loads(stdout) == []


def test_managed_process_drains_large_stdout_and_stderr_independently() -> None:
    proc = ManagedProcess(
        [
            sys.executable,
            "-c",
            "import os; os.write(1, b'o' * 524288); os.write(2, b'e' * 524288)",
        ],
        dict(os.environ),
    )
    try:
        stdout, stderr = proc.communicate()
    finally:
        proc.dispose()
    assert proc.returncode == 0
    assert stdout == "o" * 524288
    assert stderr == "e" * 524288


@pytest.mark.parametrize("cwd", ["/missing-artisan-proof-directory", "invalid\x00cwd"])
def test_managed_process_launch_failure_raises_exact_error(cwd: str) -> None:
    scope = CommandScope()
    proc = ManagedProcess(
        [sys.executable, "-c", "pass"],
        dict(os.environ),
        cwd,
        scope=scope,
    )
    try:
        with pytest.raises((FileNotFoundError, ValueError, OSError)):
            proc.communicate()
        assert proc.state == "launch_failed"
    finally:
        proc.dispose()
    assert scope.finish().state == "closed"


def test_scope_cancel_rejects_future_launches_and_stops_active_handles(
    tmp_path: Path,
) -> None:
    marker = tmp_path / "child.pid"
    code = (
        "import os, pathlib, signal, sys, time; "
        "signal.signal(signal.SIGTERM, signal.SIG_IGN); "
        "signal.alarm(20); "
        "pathlib.Path(sys.argv[1]).write_text(str(os.getpid())); "
        "time.sleep(15)"
    )
    scope = CommandScope()
    proc = ManagedProcess(
        [sys.executable, "-c", code, str(marker)],
        dict(os.environ),
        scope=scope,
    )
    try:
        pid = int(_wait_file(marker))
        outcome = scope.cancel(time.monotonic() + 8)
        assert outcome.state == "closed"
        with pytest.raises(ProcessLookupError):
            os.kill(pid, 0)
        with pytest.raises(CancelledError):
            ManagedProcess(
                [sys.executable, "-c", "pass"], dict(os.environ), scope=scope
            )
    finally:
        proc.dispose()


def test_scope_cancel_preserves_independent_sibling_scope(tmp_path: Path) -> None:
    m1, m2 = tmp_path / "one.pid", tmp_path / "two.pid"
    code = (
        "import os, pathlib, signal, sys, time; "
        "signal.alarm(20); "
        "pathlib.Path(sys.argv[1]).write_text(str(os.getpid())); "
        "time.sleep(15)"
    )
    scope1, scope2 = CommandScope(), CommandScope()
    p1 = ManagedProcess(
        [sys.executable, "-c", code, str(m1)], dict(os.environ), scope=scope1
    )
    p2 = ManagedProcess(
        [sys.executable, "-c", code, str(m2)], dict(os.environ), scope=scope2
    )
    try:
        pid1, pid2 = int(_wait_file(m1)), int(_wait_file(m2))
        assert scope1.cancel(time.monotonic() + 6, immediate=True).state == "closed"
        with pytest.raises(ProcessLookupError):
            os.kill(pid1, 0)
        os.kill(pid2, 0)
        assert scope2.cancel(time.monotonic() + 6, immediate=True).state == "closed"
        with pytest.raises(ProcessLookupError):
            os.kill(pid2, 0)
    finally:
        p1.dispose()
        p2.dispose()


def test_scope_cancel_raises_when_handle_cleanup_is_unknown(tmp_path: Path) -> None:
    marker = tmp_path / "child.pid"
    code = (
        "import os, pathlib, signal, sys, time; "
        "signal.signal(signal.SIGTERM, signal.SIG_IGN); "
        "signal.alarm(20); "
        "pathlib.Path(sys.argv[1]).write_text(str(os.getpid())); "
        "time.sleep(15)"
    )
    scope = CommandScope()
    proc = ManagedProcess(
        [sys.executable, "-c", code, str(marker)], dict(os.environ), scope=scope
    )
    try:
        pid = int(_wait_file(marker))
        assert proc.helper_pid is not None
        os.kill(proc.helper_pid, signal.SIGKILL)
        with pytest.raises(CommandOwnershipError):
            scope.cancel(time.monotonic() + 2, immediate=True)
        assert scope.uncertain
    finally:
        proc.dispose()
        with suppress(ProcessLookupError):
            os.kill(pid, signal.SIGKILL)


def test_scope_thread_safe_concurrent_registrations() -> None:
    scope = CommandScope()

    def _run(idx: int) -> str:
        proc = ManagedProcess(
            [sys.executable, "-c", f"print({idx})"],
            dict(os.environ),
            scope=scope,
        )
        try:
            stdout, _stderr = proc.communicate()
            return stdout.strip()
        finally:
            proc.dispose()

    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(_run, range(8)))
    assert results == [str(i) for i in range(8)]
    assert scope.finish().state == "closed"
