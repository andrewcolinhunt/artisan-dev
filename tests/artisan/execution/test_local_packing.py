"""Ownership transitions used by sequential packed worker units."""

from __future__ import annotations

import threading
import time
from concurrent.futures import CancelledError

import pytest

from artisan.execution.local_packing import _exit_cause
from artisan.utils.command_supervisor import (
    CommandOwnershipError,
    CommandScope,
    attached_worker_unit,
    check_command_scope,
    managed_invocation,
)


def test_attached_units_cover_joined_threads_and_restore_scope() -> None:
    scopes = [CommandScope(), CommandScope()]
    observed: list[CommandScope] = []
    try:
        for scope in scopes:
            with attached_worker_unit(scope):
                with (
                    pytest.raises(CommandOwnershipError, match="already active"),
                    attached_worker_unit(scope),
                ):
                    pytest.fail("Nested packed unit entered")
                with managed_invocation():

                    def joined(selected: CommandScope = scope) -> None:
                        check_command_scope()
                        observed.append(selected)

                    thread = threading.Thread(target=joined)
                    thread.start()
                    thread.join(timeout=5)
                    assert not thread.is_alive()
            assert scope.finish(time.monotonic() + 10).state == "closed"
        assert observed == scopes
        with managed_invocation():
            check_command_scope()
    finally:
        for scope in scopes:
            scope.request_close(time.monotonic() + 10)
            scope.finish(time.monotonic() + 10)


def test_cancelled_and_closed_unit_scope_rejects_before_body() -> None:
    cancelled_scope = CommandScope()
    cancelled_scope.request_close(time.monotonic() + 10)
    with pytest.raises(CancelledError), attached_worker_unit(cancelled_scope):
        pytest.fail("Cancelled unit reached live payload loading")
    assert cancelled_scope.finish(time.monotonic() + 10).state == "closed"

    closed_scope = CommandScope()
    assert closed_scope.finish(time.monotonic() + 10).state == "closed"
    with pytest.raises(CommandOwnershipError), attached_worker_unit(closed_scope):
        pytest.fail("Closed unit reached live payload loading")


@pytest.mark.parametrize(
    ("returncode", "cause"),
    [
        (0, "worker exited with code 0"),
        (7, "worker exited with code 7"),
        (-9, "worker killed by SIGKILL"),
        (-99, "worker killed by signal 99"),
        (139, "worker exited with code 139 (SIGSEGV)"),
        (255, "worker exited with code 255"),
    ],
)
def test_exit_cause_names_the_code_or_signal(returncode: int, cause: str) -> None:
    assert _exit_cause(returncode) == cause
