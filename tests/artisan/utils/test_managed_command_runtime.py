"""Production ownership regressions with native processes and CommandScope."""

from __future__ import annotations

import concurrent.futures
import os
import sys
import time
from pathlib import Path

import pytest
from fixtures.commands import ExternalCommandEnvironment, IdentityCommandEnvironment

from artisan.utils.command_supervisor import (
    CommandOwnershipError,
    CommandScope,
    ManagedProcess,
    close_command_scope,
    managed_invocation,
    reject_nested_native_scope,
)
from artisan.utils.external_tools import run_command


def _wait_absent(pid: int) -> None:
    deadline = time.monotonic() + 3
    while time.monotonic() < deadline:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return
        time.sleep(0.01)
    pytest.fail("Managed child group member remains present")


def _wait_path(path: Path) -> None:
    deadline = time.monotonic() + 5
    while not path.exists() and time.monotonic() < deadline:
        time.sleep(0.01)
    assert path.exists()


@pytest.mark.parametrize("streaming", [False, True])
def test_natural_exit_closes_term_resistant_descendant_and_output_pipe(
    tmp_path: Path, streaming: bool
) -> None:
    marker = tmp_path / "child"
    code = """
import os, signal, time, pathlib
child = os.fork()
if not child:
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    signal.alarm(15)
    pathlib.Path(__import__('sys').argv[1]).write_text(str(os.getpid()))
    while True: time.sleep(.1)
while not pathlib.Path(__import__('sys').argv[1]).exists(): time.sleep(.01)
print('leader finished', flush=True)
os._exit(0)
"""
    started = time.monotonic()
    result = run_command(
        IdentityCommandEnvironment(),
        [sys.executable, "-c", code, str(marker)],
        stream_output=streaming,
    )
    assert result.returncode == 0
    assert result.stdout == "leader finished\n"
    assert time.monotonic() - started < 5
    _wait_absent(int(marker.read_text()))


def test_joined_command_threads_run_under_one_managed_invocation() -> None:
    with managed_invocation():
        with concurrent.futures.ThreadPoolExecutor(2) as pool:
            futures = [
                pool.submit(
                    run_command,
                    IdentityCommandEnvironment(),
                    [sys.executable, "-c", "print('ok')"],
                )
                for _ in range(2)
            ]
            assert [future.result().stdout for future in futures] == ["ok\n", "ok\n"]
        close_command_scope()


def test_independent_standalone_threads_have_independent_helpers() -> None:
    with concurrent.futures.ThreadPoolExecutor(2) as pool:
        results = list(
            pool.map(
                lambda _: run_command(
                    IdentityCommandEnvironment(),
                    [
                        sys.executable,
                        "-c",
                        "import os,time; time.sleep(.1);print(os.getppid())",
                    ],
                ),
                range(2),
            )
        )
    assert results[0].stdout != results[1].stdout


def test_native_pool_rejection_precedes_any_scope_creation() -> None:
    with (
        managed_invocation(),
        pytest.raises(CommandOwnershipError, match="Nested native"),
    ):
        reject_nested_native_scope()


def test_external_obligation_survives_completed_command_until_cancel() -> None:
    scope = CommandScope()
    command = ManagedProcess(
        [sys.executable, "-c", "pass"],
        dict(os.environ),
        None,
        merged=False,
        external=True,
        scope=scope,
    )
    try:
        command.communicate()
        command.dispose()
        deadline = time.monotonic() + 2
        scope.request_close(deadline)
        result = scope.finish(deadline)
        assert result.state == "unknown"
        assert result.external is True
    finally:
        command.dispose()
        scope.finish(time.monotonic() + 2)


def test_ordinary_external_completion_can_close_host_scope() -> None:
    result = run_command(
        ExternalCommandEnvironment(), [sys.executable, "-c", "print('done')"]
    )
    assert result.stdout == "done\n"


def test_scope_uses_one_shortened_deadline_for_concurrent_groups(
    tmp_path: Path,
) -> None:
    scope = CommandScope()
    commands: list[ManagedProcess] = []
    try:
        for index in range(2):
            marker = tmp_path / str(index)
            code = (
                "import os,signal,time,pathlib,sys;"
                "signal.signal(signal.SIGTERM,signal.SIG_IGN);"
                "signal.alarm(15);"
                "pathlib.Path(sys.argv[1]).write_text(str(os.getpid()));"
                "time.sleep(12)"
            )
            commands.append(
                ManagedProcess(
                    [sys.executable, "-c", code, str(marker)],
                    dict(os.environ),
                    None,
                    merged=False,
                    external=False,
                    scope=scope,
                )
            )
            _wait_path(marker)
        started = time.monotonic()
        scope.request_close(started + 5)
        scope.request_close(started + 0.5)
        scope.request_close(started + 10)
        result = scope.finish(started + 10)
        assert time.monotonic() - started < 1.5
        assert scope.deadline == started + 0.5
        assert result.state in {"closed", "unknown"}
        for index in range(2):
            _wait_absent(int((tmp_path / str(index)).read_text()))
    finally:
        for command in commands:
            command.dispose()
        scope.finish(time.monotonic() + 2)
