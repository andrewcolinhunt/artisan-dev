"""Tests for external tool execution utilities."""

from __future__ import annotations

import sys
from unittest.mock import MagicMock, patch

import pytest
from fixtures.commands import ExternalCommandEnvironment, IdentityCommandEnvironment

from artisan.utils.external_tools import (
    ExternalToolError,
    format_args,
    run_command,
    to_cli_value,
)


class TestToCLIValue:
    """Tests for to_cli_value function."""

    def test_none_returns_empty_string(self):
        assert to_cli_value(None) == ""

    def test_bool_true(self):
        assert to_cli_value(True) == "true"

    def test_bool_false(self):
        assert to_cli_value(False) == "false"

    def test_string_passes_through(self):
        assert to_cli_value("/tmp/out") == "/tmp/out"

    def test_list_json_serializes(self):
        assert to_cli_value([1, 2, 3]) == "[1, 2, 3]"

    def test_dict_json_serializes(self):
        result = to_cli_value({"key": "value"})
        assert result == '{"key": "value"}'

    def test_int_converts_to_string(self):
        assert to_cli_value(42) == "42"

    def test_float_converts_to_string(self):
        assert to_cli_value(3.14) == "3.14"


class TestFormatArgs:
    """Tests for format_args function."""

    def test_booleans_as_flags(self):
        """Booleans become flags."""
        result = format_args({"verbose": True, "quiet": False})
        assert result == ["--verbose"]

    def test_key_value_pairs(self):
        """--key value pairs."""
        result = format_args({"batch-size": 16, "lr": 0.001})
        assert result == ["--batch-size", "16", "--lr", "0.001"]

    def test_skips_none(self):
        result = format_args({"a": 1, "b": None})
        assert result == ["--a", "1"]

    def test_mixed(self):
        result = format_args({"batch-size": 16, "verbose": True, "seed": 42})
        assert result == ["--batch-size", "16", "--verbose", "--seed", "42"]

    def test_with_string_path(self):
        result = format_args({"output": "/tmp/out"})
        assert result == ["--output", "/tmp/out"]


class TestExternalToolError:
    """Tests for ExternalToolError exception."""

    def test_str_representation(self):
        err = ExternalToolError(
            message="Command failed",
            command=["python", "run.py"],
            return_code=1,
            stdout="",
            stderr="error",
            runtime=None,
        )

        result = str(err)
        assert "Command failed" in result
        assert "exit code 1" in result
        assert "python run.py" in result

    def test_is_exception(self):
        err = ExternalToolError(
            message="test",
            command=[],
            return_code=1,
            stdout="",
            stderr="",
            runtime=None,
        )

        assert isinstance(err, Exception)

    def test_str_includes_stderr_tail(self):
        """ExternalToolError.__str__ includes last 20 lines of stderr."""
        err = ExternalToolError(
            message="Command failed",
            command=["tool"],
            return_code=1,
            stdout="",
            stderr="stderr line 1\nstderr line 2",
            runtime=None,
        )
        result = str(err)
        assert "--- stderr (last 20 lines) ---" in result
        assert "stderr line 2" in result

    def test_str_includes_stdout_tail(self):
        """ExternalToolError.__str__ includes last 20 lines of stdout."""
        err = ExternalToolError(
            message="Command failed",
            command=["tool"],
            return_code=1,
            stdout="stdout line 1\nstdout line 2",
            stderr="",
            runtime=None,
        )
        result = str(err)
        assert "--- stdout (last 20 lines) ---" in result
        assert "stdout line 2" in result

    def test_str_handles_empty_output(self):
        """No extra sections when stdout/stderr are empty."""
        err = ExternalToolError(
            message="Command failed",
            command=["tool"],
            return_code=1,
            stdout="",
            stderr="",
            runtime=None,
        )
        result = str(err)
        assert "--- stderr" not in result
        assert "--- stdout" not in result

    def test_str_truncates_long_output(self):
        """Only last 20 lines shown from 100 lines of stderr."""
        lines = [f"line {i}" for i in range(100)]
        err = ExternalToolError(
            message="Command failed",
            command=["tool"],
            return_code=1,
            stdout="",
            stderr="\n".join(lines),
            runtime=None,
        )
        result = str(err)
        assert "line 80" in result
        assert "line 99" in result
        assert "line 0\n" not in result


class TestExternalToolErrorEnvelope:
    """Verify compute error envelopes and recovery hints for tool failures."""

    def test_is_artisan_error(self):
        from artisan.errors import ArtisanError

        err = ExternalToolError(
            message="boom",
            command=["tool"],
            return_code=1,
            stdout="",
            stderr="",
            runtime=None,
        )
        assert isinstance(err, ArtisanError)

    def test_envelope_code_and_type(self):
        err = ExternalToolError(
            message="boom",
            command=["tool"],
            return_code=2,
            stdout="",
            stderr="",
            runtime=None,
        )
        assert err.envelope.code == "op_execute_failed"
        assert err.envelope.error_type == "compute"

    def test_nonzero_exit_reports_to_user(self):
        err = ExternalToolError(
            message="boom",
            command=["tool"],
            return_code=3,
            stdout="",
            stderr="",
            runtime=None,
        )
        assert err.envelope.recovery_hint == "REPORT_TO_USER"

    def test_timeout_sentinel_retries_later(self):
        err = ExternalToolError(
            message="timed out",
            command=["tool"],
            return_code=-1,
            stdout="",
            stderr="",
            runtime=None,
        )
        assert err.envelope.recovery_hint == "RETRY_LATER"


@pytest.mark.parametrize("streaming", [False, True])
def test_real_command_output_and_nonzero_status(streaming, capsys):
    command = [
        sys.executable,
        "-c",
        "import sys; print('output'); print('problem',file=sys.stderr); sys.exit(4)",
    ]
    with pytest.raises(ExternalToolError) as failure:
        run_command(IdentityCommandEnvironment(), command, stream_output=streaming)
    assert failure.value.return_code == 4
    assert "output" in failure.value.stdout
    assert "problem" in (failure.value.stdout if streaming else failure.value.stderr)
    assert ("output" in capsys.readouterr().out) is streaming


@pytest.mark.parametrize("streaming", [False, True])
def test_real_command_environment_cwd_and_log_modes(streaming, tmp_path):
    log = tmp_path / "tool.log"
    command = [
        sys.executable,
        "-c",
        "import os; print(os.getcwd()); print(os.environ['CHECK_VALUE'])",
    ]
    for mode in ("w", "a"):
        result = run_command(
            IdentityCommandEnvironment(env={"CHECK_VALUE": "value"}),
            command,
            cwd=str(tmp_path),
            stream_output=streaming,
            log_path=str(log),
            log_mode=mode,
        )
        assert result.stdout == f"{tmp_path}\nvalue\n"
    assert log.read_text() == result.stdout * 2


@pytest.mark.parametrize("streaming", [False, True])
def test_real_command_universal_newlines(streaming):
    class PlainAdapter(IdentityCommandEnvironment):
        def _command_arguments(self, command: list[str], cwd: str | None) -> None:
            message = "Unrelated private adapter method was called"
            raise AssertionError(message)

    result = run_command(
        PlainAdapter(),
        [sys.executable, "-c", "import os; os.write(1,b'a\\r\\nb\\rc')"],
        stream_output=streaming,
    )
    assert result.stdout == "a\nb\nc"


@pytest.mark.parametrize("streaming", [False, True])
def test_real_command_missing_executable(streaming):
    with pytest.raises(FileNotFoundError, match="could not be launched"):
        run_command(
            IdentityCommandEnvironment(),
            ["/missing-artisan-test-executable"],
            stream_output=streaming,
        )


def test_command_reaches_owner_with_explicit_environment():
    command = MagicMock(returncode=0, launch_seconds=0.01)
    command.communicate.return_value = ("ok", "")
    with patch(
        "artisan.utils.external_tools.ManagedCommand", return_value=command
    ) as launch:
        run_command(ExternalCommandEnvironment(env={"FOO": "bar"}), ["tool"])
    assert launch.call_args.args[1] == ["tool"]
    assert launch.call_args.args[2]["FOO"] == "bar"
    assert launch.call_args.kwargs["external"] is True
    command.dispose.assert_called_once()


@pytest.mark.parametrize("streaming", [False, True])
@pytest.mark.parametrize(
    "outcome", ["succeeded", "failed", "launch_failed", "interrupted"]
)
def test_owner_launch_duration_and_single_final_outcome(streaming, outcome, tmp_path):
    from artisan.execution.recording.commands import capture_commands

    command = MagicMock(
        returncode=4 if outcome == "failed" else 0, launch_seconds=0.123
    )
    if outcome == "interrupted":
        command.communicate.side_effect = KeyboardInterrupt
    else:
        command.communicate.return_value = ("output", "")
    exception = {
        "failed": ExternalToolError,
        "launch_failed": FileNotFoundError,
        "interrupted": KeyboardInterrupt,
    }.get(outcome)
    with (
        capture_commands() as recorder,
        patch(
            "artisan.utils.external_tools.ManagedCommand", return_value=command
        ) as launch,
    ):
        if outcome == "launch_failed":
            launch.side_effect = FileNotFoundError("missing executable")
        if exception:
            with pytest.raises(exception):
                run_command(
                    IdentityCommandEnvironment(), ["tool"], stream_output=streaming
                )
        else:
            run_command(IdentityCommandEnvironment(), ["tool"], stream_output=streaming)
    records = recorder.snapshot().commands
    assert len(records) == 1
    assert records[0].outcome == outcome
    assert records[0].launch_seconds == (
        None if outcome == "launch_failed" else pytest.approx(0.123)
    )
    assert command.interrupt.call_count == (outcome == "interrupted")
    assert command.dispose.call_count == (outcome != "launch_failed")


@pytest.mark.parametrize("streaming", [False, True])
def test_primary_interruption_preserved_when_cleanup_is_unknown(streaming):
    interruption = KeyboardInterrupt("cancelled")
    command = MagicMock(returncode=None, launch_seconds=0.1)
    command.communicate.side_effect = interruption
    command.interrupt.side_effect = lambda error: error.add_note("cleanup unconfirmed")
    with (
        patch("artisan.utils.external_tools.ManagedCommand", return_value=command),
        pytest.raises(KeyboardInterrupt) as caught,
    ):
        run_command(IdentityCommandEnvironment(), ["tool"], stream_output=streaming)
    assert caught.value is interruption
    assert "cleanup unconfirmed" in interruption.__notes__
    command.dispose.assert_called_once()


@pytest.mark.parametrize("streaming", [False, True])
def test_delayed_launch_failure_keeps_original_error_and_one_record(streaming):
    from artisan.execution.recording.commands import capture_commands

    failure = FileNotFoundError("delayed missing executable")
    command = MagicMock(state="launch_failed", returncode=None, launch_seconds=None)
    command.communicate.side_effect = failure
    with (
        capture_commands() as recorder,
        patch("artisan.utils.external_tools.ManagedCommand", return_value=command),
        pytest.raises(FileNotFoundError) as caught,
    ):
        run_command(IdentityCommandEnvironment(), ["missing"], stream_output=streaming)
    assert caught.value is failure
    command.interrupt.assert_not_called()
    command.dispose.assert_called_once()
    records = recorder.snapshot().commands
    assert len(records) == 1
    assert records[0].outcome == "launch_failed"
    assert records[0].returncode is None


def test_interruption_record_survives_cleanup_error():
    from artisan.execution.recording.commands import capture_commands
    from artisan.utils.command_supervisor import CommandOwnershipError

    failure = CommandOwnershipError("cleanup failed")
    command = MagicMock(state="unknown", returncode=None, launch_seconds=0.1)
    command.communicate.side_effect = KeyboardInterrupt
    command.interrupt.side_effect = failure
    with (
        capture_commands() as recorder,
        patch("artisan.utils.external_tools.ManagedCommand", return_value=command),
        pytest.raises(CommandOwnershipError) as caught,
    ):
        run_command(IdentityCommandEnvironment(), ["tool"])
    assert caught.value is failure
    command.dispose.assert_called_once()
    records = recorder.snapshot().commands
    assert len(records) == 1
    assert records[0].outcome == "interrupted"


def test_non_streaming_log_captures_stderr_stdout_and_interleaved_exit_zero(tmp_path):
    stderr_log = tmp_path / "stderr_only.log"
    stderr_result = run_command(
        IdentityCommandEnvironment(),
        [
            sys.executable,
            "-c",
            "import sys; sys.stderr.write('err1\\nerr2\\n')",
        ],
        stream_output=False,
        log_path=str(stderr_log),
    )
    assert stderr_result.stdout == ""
    assert stderr_result.stderr == "err1\nerr2\n"
    assert stderr_log.read_text() == "err1\nerr2\n"

    stdout_log = tmp_path / "stdout_only.log"
    stdout_result = run_command(
        IdentityCommandEnvironment(),
        [
            sys.executable,
            "-c",
            "import sys; sys.stdout.write('out1\\nout2\\n')",
        ],
        stream_output=False,
        log_path=str(stdout_log),
    )
    assert stdout_result.stdout == "out1\nout2\n"
    assert stdout_result.stderr == ""
    assert stdout_log.read_text() == "out1\nout2\n"

    interleaved_log = tmp_path / "interleaved.log"
    interleaved_result = run_command(
        IdentityCommandEnvironment(),
        [
            sys.executable,
            "-c",
            (
                "import sys, time; "
                "sys.stdout.write('out1\\n'); sys.stdout.flush(); time.sleep(0.05); "
                "sys.stderr.write('err1\\n'); sys.stderr.flush(); time.sleep(0.05); "
                "sys.stdout.write('out2\\n'); sys.stdout.flush()"
            ),
        ],
        stream_output=False,
        log_path=str(interleaved_log),
    )
    assert interleaved_result.stdout == "out1\nout2\n"
    assert interleaved_result.stderr == "err1\n"
    assert interleaved_log.read_text().splitlines() == ["out1", "err1", "out2"]


def test_non_streaming_nonzero_exit_logs_both_streams_with_separate_error_fields(
    tmp_path,
):
    log = tmp_path / "failed.log"
    command = [
        sys.executable,
        "-c",
        (
            "import sys; "
            "sys.stdout.write('out_line\\n'); sys.stdout.flush(); "
            "sys.stderr.write('err_line\\n'); sys.stderr.flush(); "
            "sys.exit(3)"
        ),
    ]
    with pytest.raises(ExternalToolError) as failure:
        run_command(
            IdentityCommandEnvironment(),
            command,
            stream_output=False,
            log_path=str(log),
        )
    assert failure.value.return_code == 3
    assert failure.value.stdout == "out_line\n"
    assert failure.value.stderr == "err_line\n"
    assert set(log.read_text().splitlines()) == {"out_line", "err_line"}


def test_append_log_mode_preserves_line_boundaries_across_calls_and_streams(tmp_path):
    log = tmp_path / "append.log"
    run_command(
        IdentityCommandEnvironment(),
        [sys.executable, "-c", "import sys; sys.stdout.write('part1')"],
        stream_output=False,
        log_path=str(log),
        log_mode="a",
    )
    assert log.read_text() == "part1"

    # Empty append must not add a stray newline to an unterminated log.
    run_command(
        IdentityCommandEnvironment(),
        [sys.executable, "-c", "pass"],
        stream_output=False,
        log_path=str(log),
        log_mode="a",
    )
    assert log.read_text() == "part1"

    run_command(
        IdentityCommandEnvironment(),
        [sys.executable, "-c", "import sys; sys.stderr.write('part2\\n')"],
        stream_output=False,
        log_path=str(log),
        log_mode="a",
    )
    assert log.read_text() == "part1\npart2\n"

    # Unterminated EOF tail on stdout followed by stderr line must stay separated.
    result = run_command(
        IdentityCommandEnvironment(),
        [
            sys.executable,
            "-c",
            (
                "import os, time; "
                "os.write(1, b'out_tail'); os.close(1); time.sleep(0.05); "
                "os.write(2, b'err_after\\n')"
            ),
        ],
        stream_output=False,
        log_path=str(log),
        log_mode="a",
    )
    assert result.stdout == "out_tail"
    assert result.stderr == "err_after\n"
    assert log.read_text() == "part1\npart2\nout_tail\nerr_after\n"


@pytest.mark.parametrize("streaming", [False, True])
def test_failed_launch_does_not_create_or_truncate_log(tmp_path, streaming):
    missing_log = tmp_path / "never_created.log"
    with pytest.raises(FileNotFoundError):
        run_command(
            IdentityCommandEnvironment(),
            ["/missing-artisan-test-executable"],
            stream_output=streaming,
            log_path=str(missing_log),
            log_mode="w",
        )
    assert not missing_log.exists()

    existing_log = tmp_path / "existing.log"
    existing_log.write_text("prior evidence\n")
    with pytest.raises(FileNotFoundError):
        run_command(
            IdentityCommandEnvironment(),
            ["/missing-artisan-test-executable"],
            stream_output=streaming,
            log_path=str(existing_log),
            log_mode="w",
        )
    assert existing_log.read_text() == "prior evidence\n"


@pytest.mark.parametrize("streaming", [False, True])
def test_post_launch_log_open_failure_interrupts_and_disposes_command(
    tmp_path, streaming
):
    from artisan.execution.recording.commands import capture_commands

    command = MagicMock(state="running", returncode=-15, launch_seconds=0.02)
    with (
        capture_commands() as recorder,
        patch("artisan.utils.external_tools.ManagedCommand", return_value=command),
        pytest.raises(FileNotFoundError),
    ):
        run_command(
            IdentityCommandEnvironment(),
            ["tool"],
            stream_output=streaming,
            log_path=str(tmp_path / "missing_parent" / "tool.log"),
        )
    command.communicate.assert_not_called()
    command.interrupt.assert_called_once()
    assert isinstance(command.interrupt.call_args.args[0], FileNotFoundError)
    command.dispose.assert_called_once()
    records = recorder.snapshot().commands
    assert len(records) == 1
    assert records[0].outcome == "interrupted"


def test_managed_command_separate_pipe_line_buffers_and_callback_error():
    from artisan.utils.command_supervisor import ManagedCommand, command_attachment

    with command_attachment() as attachment:
        command = ManagedCommand(
            attachment,
            [
                sys.executable,
                "-c",
                (
                    "import os, time; "
                    "os.write(1, b'part1'); time.sleep(0.05); "
                    "os.write(2, b'err\\n'); time.sleep(0.05); "
                    "os.write(1, b'part2\\n')"
                ),
            ],
            IdentityCommandEnvironment().prepare_env(),
            None,
            merged=False,
            external=False,
        )
        lines: list[str] = []
        try:
            stdout, stderr = command.communicate(lines.append)
        finally:
            command.dispose()
        assert stdout == "part1part2\n"
        assert stderr == "err\n"
        assert lines == ["err\n", "part1part2\n"]

    seen: list[str] = []

    def fail_on_first(line: str) -> None:
        seen.append(line)
        msg = "callback failed"
        raise RuntimeError(msg)

    with (
        pytest.raises(RuntimeError, match="callback failed"),
        command_attachment() as attachment,
    ):
        failing = ManagedCommand(
            attachment,
            [
                sys.executable,
                "-c",
                "import os; os.write(1, b'first\\npartial_tail')",
            ],
            IdentityCommandEnvironment().prepare_env(),
            None,
            merged=False,
            external=False,
        )
        try:
            failing.communicate(fail_on_first)
        except BaseException as caught:
            failing.interrupt(caught)
            raise
        finally:
            failing.dispose()
    assert seen == ["first\n"]
