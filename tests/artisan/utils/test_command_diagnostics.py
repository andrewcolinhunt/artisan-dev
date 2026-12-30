"""Verify scope rejection and diagnostic attribution at caller boundaries."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from fixtures.commands import IdentityCommandEnvironment

from artisan.execution.recording.commands import capture_commands, invocation_scope
from artisan.utils.command_supervisor import (
    CommandOwnershipError,
    close_command_scope,
    managed_invocation,
)
from artisan.utils.external_tools import run_command
from artisan.utils.process_call import execute_process_call, serialize_process_call


def test_revoked_invocation_rejected_before_environment_hooks() -> None:
    environment = Mock(env={}, public_env=())
    with managed_invocation() as invocation:
        close_command_scope()
        with pytest.raises(CommandOwnershipError):
            run_command(environment, ["not-launched"])
        assert invocation.closed
        assert not invocation.uncertain
    environment.wrap_command.assert_not_called()
    environment.prepare_env.assert_not_called()


def test_closed_scope_prevents_payload_deserialization(tmp_path: Path) -> None:
    marker = tmp_path / "deserialized"

    class Payload:
        def __reduce__(self) -> tuple[object, tuple[str]]:
            return marker.write_text, ("user code ran",)

    call = serialize_process_call(lambda value: value, Payload())
    with managed_invocation():
        close_command_scope()
        with pytest.raises(CommandOwnershipError):
            execute_process_call(call)
    assert not marker.exists()


@pytest.mark.parametrize("capture_first", [False, True])
def test_joined_commands_keep_enclosing_dispatch_slot_and_declared_tool(
    capture_first: bool,
) -> None:
    operation = SimpleNamespace(
        tool=SimpleNamespace(
            executable="declared-tool", interpreter=None, subcommand=None
        )
    )
    with ExitStack() as stack:
        if capture_first:
            recorder = stack.enter_context(capture_commands())
            stack.enter_context(invocation_scope(operation, 7))
        stack.enter_context(managed_invocation())
        if not capture_first:
            recorder = stack.enter_context(capture_commands())
            stack.enter_context(invocation_scope(operation, 7))
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [
                pool.submit(
                    run_command,
                    IdentityCommandEnvironment(),
                    [sys.executable, "-c", "print('joined')"],
                )
                for _ in range(2)
            ]
            assert [future.result(timeout=10).stdout for future in futures] == [
                "joined\n",
                "joined\n",
            ]

    commands = recorder.snapshot().commands
    assert [(command.invocation, command.sequence) for command in commands] == [
        (7, 0),
        (7, 1),
    ]
    assert all(
        command.tool and command.tool.executable == "declared-tool"
        for command in commands
    )


@pytest.mark.parametrize("streaming", [False, True])
def test_managed_command_inherits_callers_redirected_stdin(streaming: bool) -> None:
    code = f"""
import sys
from fixtures.commands import IdentityCommandEnvironment
from artisan.utils.external_tools import run_command
result = run_command(IdentityCommandEnvironment(),
    [sys.executable, '-c', 'import sys;sys.stdout.write(sys.stdin.read())'],
    stream_output={streaming!r})
if not {streaming!r}:
    sys.stdout.write(result.stdout)
"""
    result = subprocess.run(
        [sys.executable, "-c", code],
        input="inherited stdin\n",
        env={**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[2])},
        capture_output=True,
        text=True,
        timeout=15,
        check=True,
    )
    assert result.stdout == "inherited stdin\n"


@pytest.mark.parametrize("streaming", [False, True])
def test_standalone_ctrl_c_preserves_interruption_after_command_cleanup(
    tmp_path: Path, streaming: bool
) -> None:
    marker = tmp_path / "command.pid"
    command_code = """
import os, pathlib, signal, sys, time
signal.signal(signal.SIGTERM, signal.SIG_IGN)
signal.alarm(20)
pathlib.Path(sys.argv[1]).write_text(str(os.getpid()))
time.sleep(15)
"""
    caller_code = f"""
import sys
from fixtures.commands import IdentityCommandEnvironment
from artisan.utils.external_tools import run_command
try:
    run_command(IdentityCommandEnvironment(), [sys.executable, '-c', sys.argv[1], sys.argv[2]],
        stream_output={streaming!r})
except KeyboardInterrupt:
    print('original interruption preserved')
else:
    raise AssertionError('command was not interrupted')
"""
    caller = subprocess.Popen(
        [sys.executable, "-c", caller_code, command_code, str(marker)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env={**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[2])},
        text=True,
    )
    try:
        deadline = time.monotonic() + 10
        while not marker.exists() and time.monotonic() < deadline:
            assert caller.poll() is None, "caller exited before command startup"
            time.sleep(0.01)
        assert marker.exists()
        caller.send_signal(signal.SIGINT)
        stdout, _stderr = caller.communicate(timeout=12)
        assert caller.returncode == 0
        assert stdout == "original interruption preserved\n"
        with pytest.raises(ProcessLookupError):
            os.kill(int(marker.read_text()), 0)
    finally:
        if caller.poll() is None:
            caller.kill()
        caller.communicate(timeout=5)
