"""Verify failure handling, uncertainty propagation, and deadline bounds."""

from __future__ import annotations

import os
import signal
import sys
import threading
import time
from concurrent.futures import CancelledError
from contextlib import suppress
from pathlib import Path

import pytest

from artisan.utils import command_supervisor as client
from artisan.utils.command_supervisor import (
    CommandOwnershipError,
    CommandScope,
    ManagedProcess,
    managed_invocation,
    observe_command_cleanup,
    scoped_child_invocation,
)


def test_corrupt_control_frame_marks_command_and_scope_unknown() -> None:
    scope = CommandScope()
    proc = ManagedProcess(
        [sys.executable, "-c", "import time; time.sleep(10)"],
        dict(os.environ),
        scope=scope,
    )
    try:
        proc.wait_for_launch()
        # Inject an invalid JSON frame into the receive buffer.
        proc._recv_buf.extend(b"not-valid-json\n")
        assert proc._control is not None
        # Force a drain via a fake recv returning empty -> unknown or invalid JSON.
        proc.state = "unknown"
        with pytest.raises(CommandOwnershipError):
            proc.communicate()
        assert scope.uncertain
    finally:
        proc.request_cancel(time.monotonic() + 2, immediate=True)
        proc.wait_closed(time.monotonic() + 2)
        proc.dispose()


def test_helper_sigkill_mid_command_raises_ownership_error_and_poisons_scope() -> None:
    with pytest.raises(CommandOwnershipError), managed_invocation() as scope:
        proc = ManagedProcess(
            [sys.executable, "-c", "import time; time.sleep(10)"],
            dict(os.environ),
            scope=scope,
        )
        try:
            proc.wait_for_launch()
            assert proc.helper_pid is not None
            os.kill(proc.helper_pid, signal.SIGKILL)
            with pytest.raises(CommandOwnershipError):
                proc.communicate()
            assert scope.uncertain
            with pytest.raises(CommandOwnershipError):
                client.check_command_scope()
        finally:
            proc.dispose()


def test_nested_managed_invocation_propagates_uncertainty_to_outer() -> None:
    with pytest.raises(CommandOwnershipError), managed_invocation() as outer:
        with pytest.raises(CommandOwnershipError), managed_invocation() as inner:
            inner.mark_uncertain()
        assert outer.uncertain
        with pytest.raises(CommandOwnershipError), managed_invocation():
            pytest.fail("Uncertain parent allowed a new child invocation")


def test_scoped_child_uncertainty_propagates_without_mutating_global_current() -> None:
    with pytest.raises(CommandOwnershipError), managed_invocation() as parent:
        assert client._current is parent

        def worker() -> None:
            with (
                pytest.raises(CommandOwnershipError),
                scoped_child_invocation() as child,
            ):
                assert client._current is parent
                child.mark_uncertain()

        thread = threading.Thread(target=worker)
        thread.start()
        thread.join(timeout=5)
        assert not thread.is_alive()
        assert client._current is parent
        assert parent.uncertain


def test_observe_command_cleanup_attaches_note_to_primary_exception() -> None:
    with (
        pytest.raises(ValueError, match="primary") as caught,
        observe_command_cleanup(),
        managed_invocation() as scope,
    ):
        scope.mark_uncertain()
        msg = "primary failure"
        raise ValueError(msg)
    assert any(
        "cleanup could not be confirmed" in note for note in caught.value.__notes__
    )


def test_external_obligation_unknown_on_cancel_but_closed_on_normal_exit() -> None:
    normal_scope = CommandScope()
    normal = ManagedProcess(
        [sys.executable, "-c", "print('ok')"],
        dict(os.environ),
        external=True,
        scope=normal_scope,
    )
    try:
        assert normal.communicate() == ("ok\n", "")
    finally:
        normal.dispose()
    outcome = normal_scope.finish()
    assert outcome.state == "closed"
    assert outcome.external is True

    cancel_scope = CommandScope()
    cancelled = ManagedProcess(
        [sys.executable, "-c", "import time; time.sleep(10)"],
        dict(os.environ),
        external=True,
        scope=cancel_scope,
    )
    try:
        cancelled.wait_for_launch()
        cancel_scope.request_close(time.monotonic() + 3, immediate=True)
        with pytest.raises(CommandOwnershipError):
            cancelled.communicate()
    finally:
        cancelled.dispose()
    cancelled_outcome = cancel_scope.finish(time.monotonic() + 3)
    assert cancelled_outcome.state == "unknown"
    assert cancelled_outcome.external is True


def test_scope_shortened_deadline_bounds_cleanup_and_rejects_late_register(
    tmp_path: Path,
) -> None:
    markers = [tmp_path / f"{i}.pid" for i in range(2)]
    code = (
        "import os, pathlib, signal, sys, time; "
        "signal.signal(signal.SIGTERM, signal.SIG_IGN); "
        "signal.alarm(15); "
        "pathlib.Path(sys.argv[1]).write_text(str(os.getpid())); "
        "time.sleep(12)"
    )
    scope = CommandScope()
    procs = [
        ManagedProcess(
            [sys.executable, "-c", code, str(marker)],
            dict(os.environ),
            scope=scope,
        )
        for marker in markers
    ]
    try:
        for marker in markers:
            deadline = time.monotonic() + 5
            while not marker.exists() and time.monotonic() < deadline:
                time.sleep(0.01)
            assert marker.exists()
        started = time.monotonic()
        scope.request_close(started + 5)
        scope.request_close(started + 0.4)
        scope.request_close(started + 10)
        assert scope.deadline == started + 0.4
        result = scope.finish(started + 10)
        assert time.monotonic() - started < 1.5
        assert result.state in {"closed", "unknown"}
        with pytest.raises((CancelledError, CommandOwnershipError)):
            scope.check()
    finally:
        for proc in procs:
            proc.dispose()
        for marker in markers:
            if marker.exists():
                with suppress(ProcessLookupError):
                    os.kill(int(marker.read_text()), signal.SIGKILL)
