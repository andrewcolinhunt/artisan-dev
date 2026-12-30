"""Live Docker exit-marker classification and kernel read-only mount enforcement."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Literal

import pytest

from artisan.execution.compute.prepared import (
    PreparedExecuteRouter,
    ShellExitMarker,
)
from artisan.execution.exceptions import AssignmentExecutionError
from artisan.execution.scientific_failure import assignment_science
from artisan.schemas.artifact.external_descriptor import (
    ExternalFile,
    ExternalFilesDescriptor,
)
from artisan.schemas.specs.input_models import ExecuteInput
from artisan.storage.external_access import prepare_external_files
from artisan.utils.command_supervisor import CommandOwnershipError, managed_invocation
from artisan.utils.external_tools import ExternalToolError
from artisan.utils.hashing import compute_content_digest

pytestmark = pytest.mark.integration


def _docker_host_env() -> dict[str, str]:
    return {
        key: value
        for key, value in os.environ.items()
        if key in {"PATH", "HOME"} or key.startswith("DOCKER_")
    }


@dataclass(frozen=True)
class _ReadOnlyDockerMarkerEnv:
    """Minimal read-only Docker environment using Artisan's POSIX shell exit marker."""

    image: str
    scratch: Path
    marker: ShellExitMarker
    extra_docker_flags: tuple[str, ...] = ()
    readonly_binds: tuple[Path, ...] = ()
    cancellation_scope: Literal["external"] = "external"

    def wrap_command(self, command: list[str], cwd: str | None = None) -> list[str]:
        argv, _ = self.prepare_container_argv(command, cwd)
        return argv

    def prepare_container_argv(
        self, command: list[str], cwd: str | None = None
    ) -> tuple[list[str], list[str]]:
        resolved = self.marker.wrap(command)
        payload = [
            "--pull=never",
            "--read-only",
            "--network=none",
            "--init",
            "--user",
            f"{os.getuid()}:{os.getgid()}",
            *self.extra_docker_flags,
            "--mount",
            f"type=bind,source={self.scratch},target={self.scratch}",
        ]
        for bind in self.readonly_binds:
            payload.extend(
                [
                    "--mount",
                    f"type=bind,source={bind},target={bind},readonly,bind-propagation=rprivate,bind-recursive=readonly",
                ]
            )
        payload.extend(["--entrypoint", resolved[0], self.image, *resolved[1:]])
        return ["docker", "run", "--rm", *payload], ["docker", "create", *payload]

    def prepare_env(self) -> dict[str, str]:
        self.scratch.mkdir(parents=True, exist_ok=True)
        return _docker_host_env()

    def classify_exit(self, return_code: int) -> str:
        return self.marker.classify(return_code)


def _op(argv: list[str]) -> SimpleNamespace:
    return SimpleNamespace(
        is_command_op=lambda: True,
        run_function_as_command=True,
        calls_operations=False,
        execute_command=lambda _inputs: argv,
    )


def _router(
    image: str,
    *,
    extra_docker_flags: tuple[str, ...] = (),
    readonly_binds: tuple[Path, ...] = (),
) -> PreparedExecuteRouter:
    return PreparedExecuteRouter(
        None,
        pixi=Path("/unused"),
        system_env=Path("/usr/bin/env"),
        runtime_env={},
        command_environment=lambda sandbox: _ReadOnlyDockerMarkerEnv(
            image=image,
            scratch=sandbox / "command-runtime",
            marker=ShellExitMarker.for_scratch(sandbox / "command-runtime"),
            extra_docker_flags=extra_docker_flags,
            readonly_binds=readonly_binds,
        ),
    )


def test_docker_exit_marker_classifies_success_and_dash_args_in_readonly_container(
    docker_image: str, tmp_path: Path
) -> None:
    router = _router(docker_image)
    op = _op(
        ["/bin/sh", "-c", 'test "$1" = "-n" && test "$2" = "--"', "probe", "-n", "--"]
    )
    with managed_invocation(), assignment_science():
        result = router.route_execute(op, [ExecuteInput(str(tmp_path))], str(tmp_path))
    assert result == [None]


@pytest.mark.parametrize("code", [1, 17, 125, 128, 200, 255])
def test_docker_exit_marker_classifies_tool_failures_as_scientific(
    docker_image: str, tmp_path: Path, code: int
) -> None:
    router = _router(docker_image)
    op = _op(["/bin/sh", "-c", f"exit {code}"])
    with (
        managed_invocation(),
        assignment_science(),
        pytest.raises(AssignmentExecutionError) as caught,
    ):
        router.route_execute(op, [ExecuteInput(str(tmp_path))], str(tmp_path))
    assert caught.value.phase == "execute"
    assert f"exit code {code}" in str(caught.value)


@pytest.mark.parametrize(
    ("argv", "expected_rc"),
    [
        (["/nonexistent/container-tool"], 127),
        (["-n"], 127),
        (["/bin/sh", "-c", "exit 126"], 126),
        (["/bin/sh", "-c", "kill -KILL $$"], 137),
        (["/bin/sh", "-c", "kill -TERM $$"], 143),
        (["/bin/sh", "-c", "exit 192"], 192),
    ],
)
def test_docker_exit_marker_classifies_exec_and_signal_failures_as_infrastructure(
    docker_image: str, tmp_path: Path, argv: list[str], expected_rc: int
) -> None:
    router = _router(docker_image)
    with (
        managed_invocation(),
        assignment_science(),
        pytest.raises(ExternalToolError) as caught,
    ):
        router.route_execute(_op(argv), [ExecuteInput(str(tmp_path))], str(tmp_path))
    assert not isinstance(caught.value, AssignmentExecutionError)
    assert caught.value.return_code == expected_rc


def test_docker_bad_flag_is_infrastructure_failure_with_no_marker(
    docker_image: str, tmp_path: Path
) -> None:
    router = _router(docker_image, extra_docker_flags=("--not-a-valid-docker-flag",))
    with (
        pytest.raises(CommandOwnershipError) as caught,
        managed_invocation(),
        assignment_science(),
    ):
        router.route_execute(
            _op(["/bin/true"]), [ExecuteInput(str(tmp_path))], str(tmp_path)
        )
    assert not isinstance(caught.value, AssignmentExecutionError)
    assert not list((tmp_path / "command-runtime").glob(".artisan_exit*"))


def test_docker_readonly_external_mount_blocks_writes_and_preserves_tool_exit(
    docker_image: str, tmp_path: Path
) -> None:
    root = tmp_path / "installation"
    (root / "nested").mkdir(parents=True)
    payload = b"external-data"
    (root / "nested/content.bin").write_bytes(payload)
    prepared = prepare_external_files(
        root,
        ExternalFilesDescriptor(
            files=(
                ExternalFile(
                    path="nested/content.bin",
                    content_hash=compute_content_digest(payload),
                    size_bytes=len(payload),
                ),
            )
        ),
    )
    router = _router(docker_image, readonly_binds=(prepared.root,))
    op = _op(
        [
            "/bin/sh",
            "-c",
            'test "$(cat "$1/nested/content.bin")" = external-data || exit 90; '
            'if echo changed > "$1/nested/content.bin" 2>/dev/null; then exit 91; fi; '
            "exit 17",
            "probe",
            str(prepared.root),
        ]
    )
    with (
        managed_invocation(),
        assignment_science(),
        pytest.raises(AssignmentExecutionError) as caught,
    ):
        router.route_execute(op, [ExecuteInput(str(tmp_path))], str(tmp_path))
    assert caught.value.phase == "execute"
    assert "exit code 17" in str(caught.value)
    assert (prepared.root / "nested/content.bin").read_bytes() == payload
