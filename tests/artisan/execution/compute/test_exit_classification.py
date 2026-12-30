"""Exit-status classification matrix for direct exec and POSIX shell exit markers."""

from __future__ import annotations

import hashlib
import os
import signal
import sys
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml  # type: ignore[import-untyped]

from artisan.execution.compute.prepared import (
    EXIT_MARKER_SNIPPET,
    PreparedCommandEnvironment,
    PreparedExecuteRouter,
    ShellExitMarker,
    classify_container_fallback_exit,
    classify_direct_exit,
    classify_shell_exit,
    read_exit_marker,
)
from artisan.execution.environments.native import prepare_native_environment
from artisan.execution.environments.native_activation import (
    NativeActivation,
    write_native_activation,
)
from artisan.execution.environments.observed_worker import (
    ObservedCommandEnvironment,
    observe_current_worker,
)
from artisan.execution.environments.pixi import pixi_executable, run_pixi
from artisan.execution.exceptions import AssignmentExecutionError
from artisan.execution.scientific_failure import assignment_science
from artisan.schemas.execution.worker_transport import TRANSPORT_PACKAGES
from artisan.schemas.operation_config.environment import Environment
from artisan.schemas.specs.input_models import ExecuteInput
from artisan.utils.command_supervisor import managed_invocation
from artisan.utils.external_tools import ExternalToolError


@pytest.mark.parametrize(
    ("returncode", "expected"),
    [
        (0, "success"),
        (1, "tool_failure"),
        (17, "tool_failure"),
        (125, "tool_failure"),
        (126, "tool_failure"),
        (127, "tool_failure"),
        (128, "tool_failure"),
        (129, "tool_failure"),
        (137, "tool_failure"),
        (139, "tool_failure"),
        (143, "tool_failure"),
        (192, "tool_failure"),
        (193, "tool_failure"),
        (200, "tool_failure"),
        (255, "tool_failure"),
        (-1, "infrastructure_failure"),
        (-9, "infrastructure_failure"),
        (-11, "infrastructure_failure"),
        (-15, "infrastructure_failure"),
        (-64, "infrastructure_failure"),
        (256, "infrastructure_failure"),
    ],
)
def test_classify_direct_exit_matrix(returncode: int, expected: str) -> None:
    assert classify_direct_exit(returncode) == expected


@pytest.mark.parametrize(
    ("recorded", "outer", "expected"),
    [
        (0, 0, "success"),
        (1, 1, "tool_failure"),
        (42, 42, "tool_failure"),
        (125, 125, "tool_failure"),
        (128, 128, "tool_failure"),
        (193, 193, "tool_failure"),
        (200, 200, "tool_failure"),
        (255, 255, "tool_failure"),
        (126, 126, "infrastructure_failure"),
        (127, 127, "infrastructure_failure"),
        (129, 129, "infrastructure_failure"),
        (137, 137, "infrastructure_failure"),
        (139, 139, "infrastructure_failure"),
        (143, 143, "infrastructure_failure"),
        (192, 192, "infrastructure_failure"),
        (0, 1, "infrastructure_failure"),
        (1, 0, "infrastructure_failure"),
        (42, 1, "infrastructure_failure"),
        (137, -9, "infrastructure_failure"),
    ],
)
def test_classify_shell_exit_matrix(
    tmp_path: Path, recorded: int, outer: int, expected: str
) -> None:
    marker = tmp_path / ".artisan_exit"
    marker.write_text(f"exit {recorded}\n", encoding="ascii")
    assert classify_shell_exit(marker, outer) == expected


@pytest.mark.parametrize(
    "payload",
    [
        b"",
        b"exit\n",
        b"exit \n",
        b"exit abc\n",
        b"exit -1\n",
        b"exit 256\n",
        b"exit 01\n",
        b"exit 0 extra\n",
        b"0\n",
        b"\xff\xfe",
        b"exit 0\n" + b" " * 64,
    ],
)
def test_read_exit_marker_rejects_malformed_payloads(
    tmp_path: Path, payload: bytes
) -> None:
    marker = tmp_path / ".artisan_exit"
    marker.write_bytes(payload)
    assert read_exit_marker(marker) is None
    assert classify_shell_exit(marker, 0) == "infrastructure_failure"
    assert classify_shell_exit(marker, 1) == "infrastructure_failure"


def test_read_exit_marker_rejects_missing_directory_and_symlink(
    tmp_path: Path,
) -> None:
    missing = tmp_path / "missing"
    assert read_exit_marker(missing) is None
    assert classify_shell_exit(missing, 0) == "infrastructure_failure"

    directory = tmp_path / "dir"
    directory.mkdir()
    assert read_exit_marker(directory) is None

    target = tmp_path / "real"
    target.write_text("exit 0\n", encoding="ascii")
    link = tmp_path / "link"
    link.symlink_to(target)
    assert read_exit_marker(link) is None
    assert classify_shell_exit(link, 0) == "infrastructure_failure"


@pytest.mark.parametrize(
    ("returncode", "expected"),
    [
        (0, "success"),
        (1, "tool_failure"),
        (124, "tool_failure"),
        (128, "tool_failure"),
        (193, "tool_failure"),
        (200, "tool_failure"),
        (255, "tool_failure"),
        (-9, "infrastructure_failure"),
        (125, "infrastructure_failure"),
        (126, "infrastructure_failure"),
        (127, "infrastructure_failure"),
        (129, "infrastructure_failure"),
        (137, "infrastructure_failure"),
        (143, "infrastructure_failure"),
        (192, "infrastructure_failure"),
    ],
)
def test_classify_container_fallback_exit_matrix(
    returncode: int, expected: str
) -> None:
    assert classify_container_fallback_exit(returncode) == expected


@dataclass(frozen=True)
class _ShellWrappedTestEnvironment:
    marker: ShellExitMarker
    mode: str = "wrap"
    override_marker: str | None = None

    def wrap_command(self, command: list[str], _cwd: str | None = None) -> list[str]:
        if self.mode == "launcher_no_marker":
            return command
        if self.mode == "mismatch":
            assert self.override_marker is not None
            self.marker.status_path.parent.mkdir(parents=True, exist_ok=True)
            self.marker.status_path.write_text(self.override_marker, encoding="ascii")
            return command
        return self.marker.wrap(command)

    def prepare_env(self) -> dict[str, str]:
        return {"PATH": os.defpath}

    def classify_exit(self, return_code: int) -> str:
        return self.marker.classify(return_code)


def _command_op(argv: list[str]) -> SimpleNamespace:
    return SimpleNamespace(
        is_command_op=lambda: True,
        run_function_as_command=True,
        calls_operations=False,
        execute_command=lambda _inputs: argv,
    )


def _shell_router(
    mode: str = "wrap", *, override_marker: str | None = None
) -> PreparedExecuteRouter:
    return PreparedExecuteRouter(
        None,
        pixi=Path("/unused"),
        system_env=Path("/usr/bin/env"),
        runtime_env={},
        command_environment=lambda sandbox: _ShellWrappedTestEnvironment(
            ShellExitMarker.for_scratch(sandbox / "command-runtime"),
            mode=mode,
            override_marker=override_marker,
        ),
    )


def test_shell_exit_marker_wraps_without_double_dash_or_precreating_file(
    tmp_path: Path,
) -> None:
    scratch = tmp_path / "scratch"
    marker = ShellExitMarker.for_scratch(scratch)
    argv = marker.wrap(["/bin/echo", "-n", "--", "hello"])
    assert argv == [
        "/bin/sh",
        "-c",
        EXIT_MARKER_SNIPPET,
        "artisan-exit",
        str(marker.status_path),
        "/bin/echo",
        "-n",
        "--",
        "hello",
    ]
    assert scratch.is_dir()
    assert not marker.status_path.exists()
    assert not marker.tmp_path.exists()


@pytest.mark.parametrize("code", [1, 17, 125, 128, 193, 200, 255])
def test_shell_wrapped_router_classifies_tool_failures_as_scientific(
    tmp_path: Path, code: int
) -> None:
    router = _shell_router()
    op = _command_op([sys.executable, "-c", f"import sys; sys.exit({code})"])
    with (
        managed_invocation(),
        assignment_science(),
        pytest.raises(AssignmentExecutionError) as caught,
    ):
        router.route_execute(op, [ExecuteInput(str(tmp_path))], str(tmp_path))
    assert caught.value.phase == "execute"
    assert f"exit code {code}" in str(caught.value)


def test_shell_wrapped_router_classifies_sys_exit_minus_one_as_tool_failure(
    tmp_path: Path,
) -> None:
    router = _shell_router()
    op = _command_op([sys.executable, "-c", "import sys; sys.exit(-1)"])
    with (
        managed_invocation(),
        assignment_science(),
        pytest.raises(AssignmentExecutionError) as caught,
    ):
        router.route_execute(op, [ExecuteInput(str(tmp_path))], str(tmp_path))
    assert caught.value.phase == "execute"
    assert "exit code 255" in str(caught.value)


@pytest.mark.parametrize("code", [126, 127, 137, 139, 143, 192])
def test_shell_wrapped_router_classifies_reserved_and_signal_codes_as_infrastructure(
    tmp_path: Path, code: int
) -> None:
    router = _shell_router()
    op = _command_op(["/bin/sh", "-c", f"exit {code}"])
    with (
        managed_invocation(),
        assignment_science(),
        pytest.raises(ExternalToolError) as caught,
    ):
        router.route_execute(op, [ExecuteInput(str(tmp_path))], str(tmp_path))
    assert not isinstance(caught.value, AssignmentExecutionError)
    assert caught.value.return_code == code


def test_shell_wrapped_router_classifies_real_signals_and_exec_errors_as_infrastructure(
    tmp_path: Path,
) -> None:
    router = _shell_router()
    not_exec = tmp_path / "not-executable"
    not_exec.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    not_exec.chmod(0o644)

    cases = [
        (["/nonexistent/artisan-missing-tool"], 127),
        ([str(not_exec)], 126),
        (
            [
                sys.executable,
                "-c",
                "import os, signal; os.kill(os.getpid(), signal.SIGKILL)",
            ],
            137,
        ),
        (
            [
                sys.executable,
                "-c",
                "import os, signal; os.kill(os.getpid(), signal.SIGTERM)",
            ],
            143,
        ),
        (["-n"], 127),
    ]
    for argv, expected_rc in cases:
        with (
            managed_invocation(),
            assignment_science(),
            pytest.raises(ExternalToolError) as caught,
        ):
            router.route_execute(
                _command_op(argv), [ExecuteInput(str(tmp_path))], str(tmp_path)
            )
        assert not isinstance(caught.value, AssignmentExecutionError)
        assert caught.value.return_code == expected_rc


def test_shell_wrapped_router_handles_dash_prefixed_tool_args_and_success(
    tmp_path: Path,
) -> None:
    router = _shell_router()
    op = _command_op(
        [
            sys.executable,
            "-c",
            "import sys; assert sys.argv[1:] == ['-n', '--', '-c', 'val']",
            "-n",
            "--",
            "-c",
            "val",
        ]
    )
    with managed_invocation(), assignment_science():
        result = router.route_execute(op, [ExecuteInput(str(tmp_path))], str(tmp_path))
    assert result == [None]


def test_shell_wrapped_router_rejects_missing_malformed_or_mismatched_markers(
    tmp_path: Path,
) -> None:
    # Missing marker on nonzero exit -> ExternalToolError (infrastructure).
    with (
        managed_invocation(),
        assignment_science(),
        pytest.raises(ExternalToolError) as nonzero_err,
    ):
        _shell_router(mode="launcher_no_marker").route_execute(
            _command_op(["/bin/sh", "-c", "exit 17"]),
            [ExecuteInput(str(tmp_path))],
            str(tmp_path),
        )
    assert not isinstance(nonzero_err.value, AssignmentExecutionError)

    # Missing marker on exit 0 -> RuntimeError (infrastructure).
    with (
        managed_invocation(),
        assignment_science(),
        pytest.raises(RuntimeError, match="did not confirm"),
    ):
        _shell_router(mode="launcher_no_marker").route_execute(
            _command_op(["/bin/true"]),
            [ExecuteInput(str(tmp_path))],
            str(tmp_path),
        )

    # Mismatched marker on nonzero exit -> infrastructure.
    with (
        managed_invocation(),
        assignment_science(),
        pytest.raises(ExternalToolError) as mismatch_err,
    ):
        _shell_router(mode="mismatch", override_marker="exit 1\n").route_execute(
            _command_op(["/bin/sh", "-c", "exit 2"]),
            [ExecuteInput(str(tmp_path))],
            str(tmp_path),
        )
    assert not isinstance(mismatch_err.value, AssignmentExecutionError)

    # Malformed marker on exit 0 -> infrastructure.
    with (
        managed_invocation(),
        assignment_science(),
        pytest.raises(RuntimeError, match="did not confirm"),
    ):
        _shell_router(mode="mismatch", override_marker="not-a-marker\n").route_execute(
            _command_op(["/bin/true"]),
            [ExecuteInput(str(tmp_path))],
            str(tmp_path),
        )


def test_direct_observed_exec_classifies_all_positive_exits_signals_and_oserror(
    tmp_path: Path,
) -> None:
    worker = observe_current_worker(TRANSPORT_PACKAGES)
    router = PreparedExecuteRouter(
        None,
        pixi=Path("/unused"),
        system_env=Path("/usr/bin/env"),
        runtime_env={},
        command_environment=lambda sandbox: ObservedCommandEnvironment(
            worker, sandbox / "command-runtime"
        ),
    )

    # 0 -> success.
    with managed_invocation(), assignment_science():
        assert router.route_execute(
            _command_op(["python", "-c", "pass"]),
            [ExecuteInput(str(tmp_path))],
            str(tmp_path),
        ) == [None]

    # Positive 1..255 (including 126, 127, 128, 137, 200, 255 / sys.exit(-1)) -> tool failure.
    for expr, expected in [
        ("sys.exit(1)", 1),
        ("sys.exit(126)", 126),
        ("sys.exit(127)", 127),
        ("sys.exit(128)", 128),
        ("sys.exit(137)", 137),
        ("sys.exit(200)", 200),
        ("sys.exit(-1)", 255),
    ]:
        with (
            managed_invocation(),
            assignment_science(),
            pytest.raises(AssignmentExecutionError) as caught,
        ):
            router.route_execute(
                _command_op(["python", "-c", f"import sys; {expr}"]),
                [ExecuteInput(str(tmp_path))],
                str(tmp_path),
            )
        assert caught.value.phase == "execute"
        assert f"exit code {expected}" in str(caught.value)

    # Negative signal deaths (-9 SIGKILL, -11 SIGSEGV) -> infrastructure failure.
    for sig in (signal.SIGKILL, signal.SIGSEGV):
        with (
            managed_invocation(),
            assignment_science(),
            pytest.raises(ExternalToolError) as sig_err,
        ):
            router.route_execute(
                _command_op(
                    ["python", "-c", f"import os; os.kill(os.getpid(), {int(sig)})"]
                ),
                [ExecuteInput(str(tmp_path))],
                str(tmp_path),
            )
        assert not isinstance(sig_err.value, AssignmentExecutionError)
        assert sig_err.value.return_code == -int(sig)

    # exec OSError (bad shebang -> FileNotFoundError at execve) -> infrastructure failure.
    bad_script = tmp_path / "bad-shebang"
    bad_script.write_text("#!/nonexistent/artisan-interpreter\n", encoding="utf-8")
    bad_script.chmod(0o755)
    with (
        managed_invocation(),
        assignment_science(),
        pytest.raises(FileNotFoundError) as os_err,
    ):
        router.route_execute(
            _command_op([str(bad_script)]),
            [ExecuteInput(str(tmp_path))],
            str(tmp_path),
        )
    assert not isinstance(os_err.value, AssignmentExecutionError)


def _create_offline_pixi_target(tmp_path: Path, name: str):
    source = tmp_path / name
    source.mkdir(parents=True, exist_ok=True)
    manifest = source / "pixi.toml"
    manifest.write_text(
        "[workspace]\n"
        f'name = "{name}"\n'
        "channels = []\n"
        'platforms = ["linux-64"]\n'
        'requires-pixi = "==0.83.0"\n',
        encoding="utf-8",
    )
    run_pixi(["lock", "--no-config"], manifest)
    lock_path = source / "pixi.lock"
    lock_doc = yaml.safe_load(lock_path.read_text(encoding="utf-8"))
    for plat in lock_doc["platforms"]:
        lock_doc["environments"]["default"]["packages"].setdefault(plat["name"], [])
    lock_path.write_text(yaml.safe_dump(lock_doc), encoding="utf-8")
    target = prepare_native_environment(
        Environment.from_pixi(manifest), cache_root=tmp_path / "cache"
    )
    bin_dir = target.prefix / "bin"
    bin_dir.mkdir(parents=True, exist_ok=True)
    tool = bin_dir / "probe"
    tool.write_text(
        f"#!{sys.executable}\n"
        "import os, sys\n"
        "mode, val = sys.argv[1], int(sys.argv[2])\n"
        "if mode == 'exit':\n"
        "    sys.exit(val)\n"
        "if mode == 'kill':\n"
        "    os.kill(os.getpid(), val)\n",
        encoding="utf-8",
    )
    tool.chmod(0o755)
    bad = bin_dir / "bad-shebang"
    bad.write_text("#!/nonexistent/artisan-interpreter\n", encoding="utf-8")
    bad.chmod(0o755)
    return target


@pytest.mark.skipif(sys.platform != "linux", reason="Native preparation requires Linux")
def test_static_and_dynamic_pixi_router_exit_classification_matrix(
    tmp_path: Path,
) -> None:
    pixi = Path(pixi_executable())
    system_env = Path("/usr/bin/env")

    # 1. Static activation: direct execve.
    static_target = _create_offline_pixi_target(tmp_path / "static", "static-probe")
    static_env = PreparedCommandEnvironment(
        static_target, pixi, system_env, tmp_path / "static-check"
    )
    assert static_env._activation_env is not None
    assert static_env.wrap_command(["probe", "exit", "0"]) == [
        str(static_target.prefix / "bin/probe"),
        "exit",
        "0",
    ]
    static_router = PreparedExecuteRouter(
        static_target, pixi=pixi, system_env=system_env, runtime_env={}
    )
    with managed_invocation(), assignment_science():
        assert static_router.route_execute(
            _command_op(["probe", "exit", "0"]),
            [ExecuteInput(str(tmp_path))],
            str(tmp_path / "sb-static"),
        ) == [None]
    for code in (1, 126, 127, 128, 137, 200, 255):
        with (
            managed_invocation(),
            assignment_science(),
            pytest.raises(AssignmentExecutionError) as caught,
        ):
            static_router.route_execute(
                _command_op(["probe", "exit", str(code)]),
                [ExecuteInput(str(tmp_path))],
                str(tmp_path / "sb-static"),
            )
        assert caught.value.phase == "execute"
        assert f"exit code {code}" in str(caught.value)
    for sig in (signal.SIGKILL, signal.SIGSEGV):
        with (
            managed_invocation(),
            assignment_science(),
            pytest.raises(ExternalToolError) as sig_err,
        ):
            static_router.route_execute(
                _command_op(["probe", "kill", str(int(sig))]),
                [ExecuteInput(str(tmp_path))],
                str(tmp_path / "sb-static"),
            )
        assert not isinstance(sig_err.value, AssignmentExecutionError)
        assert sig_err.value.return_code == -int(sig)
    with (
        managed_invocation(),
        assignment_science(),
        pytest.raises(FileNotFoundError),
    ):
        static_router.route_execute(
            _command_op(["bad-shebang"]),
            [ExecuteInput(str(tmp_path))],
            str(tmp_path / "sb-static"),
        )

    # 2. Dynamic pixi run fallback: shell exit marker.
    dynamic_target = _create_offline_pixi_target(tmp_path / "dynamic", "dynamic-probe")
    write_native_activation(
        dynamic_target.dependencies,
        NativeActivation(
            activation_mode="dynamic_pixi_run",
            env={},
            env_sha256=hashlib.sha256(b"{}").hexdigest(),
            workspace=dynamic_target.workspace,
            prefix=dynamic_target.prefix,
            pixi_version=dynamic_target.pixi_version,
        ),
    )
    dynamic_router = PreparedExecuteRouter(
        dynamic_target, pixi=pixi, system_env=system_env, runtime_env={}
    )
    with managed_invocation(), assignment_science():
        assert dynamic_router.route_execute(
            _command_op(["probe", "exit", "0"]),
            [ExecuteInput(str(tmp_path))],
            str(tmp_path / "sb-dynamic"),
        ) == [None]
    for code in (1, 125, 128, 200, 255):
        with (
            managed_invocation(),
            assignment_science(),
            pytest.raises(AssignmentExecutionError) as caught,
        ):
            dynamic_router.route_execute(
                _command_op(["probe", "exit", str(code)]),
                [ExecuteInput(str(tmp_path))],
                str(tmp_path / "sb-dynamic"),
            )
        assert caught.value.phase == "execute"
        assert f"exit code {code}" in str(caught.value)
    for argv, expected_rcs in [
        (["probe", "exit", "126"], {126}),
        (["probe", "exit", "127"], {127}),
        (["probe", "kill", str(int(signal.SIGKILL))], {137, -int(signal.SIGKILL)}),
        (["probe", "kill", str(int(signal.SIGTERM))], {143, -int(signal.SIGTERM)}),
        (["probe", "exit", "192"], {192, -64}),
    ]:
        with (
            managed_invocation(),
            assignment_science(),
            pytest.raises(ExternalToolError) as infra_err,
        ):
            dynamic_router.route_execute(
                _command_op(argv),
                [ExecuteInput(str(tmp_path))],
                str(tmp_path / "sb-dynamic"),
            )
        assert not isinstance(infra_err.value, AssignmentExecutionError)
        assert infra_err.value.return_code in expected_rcs
