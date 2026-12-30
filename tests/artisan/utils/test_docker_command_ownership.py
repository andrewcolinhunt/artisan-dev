"""Exercise Docker supervisor protocol and failure fallbacks with a fake Docker CLI."""

from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path
from typing import ClassVar

import pytest

from artisan.execution.environments.container_runtime import DockerRuntime
from artisan.utils.command_supervisor import (
    CommandOwnershipError,
    CommandScope,
    ManagedProcess,
)
from artisan.utils.external_tools import run_command

_FAKE_DOCKER = r"""
import json, os, signal, sys, time
from pathlib import Path

root = Path(ROOT)
mode = MODE
args = sys.argv[1:]
endpoint = ""
if args[:1] == ["--host"]:
    endpoint = args[1]
    args = args[2:]
kind = args[0]
identity = "a" * 64

(root / f"{kind}-args").write_text(json.dumps(args))
(root / f"{kind}-environment").write_text(json.dumps(sorted(os.environ)))
(root / f"{kind}-host").write_text(endpoint)
(root / f"{kind}-platform").write_text(os.environ.get("DOCKER_DEFAULT_PLATFORM", ""))

if kind == "create":
    cidfile = None
    if "--cidfile" in args:
        idx = args.index("--cidfile")
        cidfile = Path(args[idx + 1])
    if mode == "pending-create":
        (root / "create-pending").write_text("waiting")
        while not (root / "release-create").exists():
            time.sleep(0.01)
    if mode == "failed-create":
        sys.exit(1)
    if mode == "lost-id":
        sys.exit(0)
    if mode == "stalled-create":
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        (root / "stalled-pid").write_text(str(os.getpid()))
        time.sleep(30)
    if cidfile is not None:
        cidfile.write_text(identity)
    print(identity)
elif kind == "start":
    if mode in {"natural", "attach-dropped", "missing-container"}:
        print("payload")
        sys.exit(0)
    (root / "start-accepted").write_text("ready")
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
    while not (root / "removed").exists():
        time.sleep(0.01)
elif kind == "kill":
    pass
elif kind == "rm":
    history_path = root / "rm-history.json"
    history = json.loads(history_path.read_text()) if history_path.exists() else []
    history.append(args)
    history_path.write_text(json.dumps(history))
    forced = "--force" in args
    if mode == "missing-container":
        sys.exit(1)
    if mode == "attach-dropped" and not forced:
        # Container is still running, so non-force rm fails.
        sys.stderr.write("Error response from daemon: cannot remove a running container\n")
        sys.exit(1)
    if mode == "stalled-remove":
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
        (root / "stalled-pid").write_text(str(os.getpid()))
        time.sleep(30)
    (root / "removed").write_text("closed")
    print(identity)
"""


@pytest.fixture
def fake_docker(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    def install(mode: str) -> Path:
        executable = tmp_path / "docker"
        executable.write_text(
            f"#!{sys.executable}\n"
            + _FAKE_DOCKER.replace("ROOT", repr(str(tmp_path))).replace(
                "MODE", repr(mode)
            )
        )
        executable.chmod(0o755)
        monkeypatch.setenv("PATH", f"{tmp_path}{os.pathsep}{os.environ['PATH']}")
        monkeypatch.setenv("DOCKER_HOST", "unix:///fake-engine")
        monkeypatch.delenv("DOCKER_CONTEXT", raising=False)
        return tmp_path

    return install


class DockerCommandAdapter:
    """Exercise the container supervisor protocol without software qualification."""

    cancellation_scope = "external"
    env: ClassVar[dict[str, str]] = {}
    public_env: tuple[str, ...] = ()

    def wrap_command(self, command: list[str], cwd: str | None = None) -> list[str]:
        argv, _ = self.prepare_container_argv(command, cwd)
        return argv

    def prepare_container_argv(
        self, command: list[str], _cwd: str | None = None
    ) -> tuple[list[str], list[str]]:
        payload = ["test-image", *command]
        return ["docker", "run", "--rm", *payload], ["docker", "create", *payload]

    def prepare_env(self) -> dict[str, str]:
        return {
            key: value
            for key, value in {
                **os.environ,
                "DOCKER_HOST": "unix:///fake-engine",
            }.items()
            if key != "DOCKER_CONTEXT"
        }


def _launch(scope: CommandScope) -> ManagedProcess:
    environment = DockerCommandAdapter()
    wrapped, create = environment.prepare_container_argv(["synthetic-payload"])
    return ManagedProcess(
        wrapped,
        dict(os.environ),
        None,
        merged=False,
        external=True,
        docker_create=create,
        scope=scope,
    )


def _ready(path: Path) -> None:
    deadline = time.monotonic() + 5
    while (not path.exists() or not path.read_text()) and time.monotonic() < deadline:
        time.sleep(0.01)
    assert path.exists()
    assert path.read_text()


@pytest.mark.parametrize("mode", ["failed-create", "lost-id"])
def test_missing_create_identity_never_starts_or_claims_closure(
    fake_docker, mode: str
) -> None:
    root = fake_docker(mode)
    scope = CommandScope()
    command = _launch(scope)
    try:
        with pytest.raises(CommandOwnershipError):
            command.communicate()
        assert not (root / "start-args").exists()
        assert not (root / "rm-args").exists()
        assert scope.finish(time.monotonic() + 2).state == "unknown"
    finally:
        command.dispose()


def test_cancellation_fences_delayed_start_with_exact_forced_removal(
    fake_docker,
) -> None:
    root = fake_docker("delayed-start")
    scope = CommandScope()
    command = _launch(scope)
    try:
        _ready(root / "start-accepted")
        deadline = time.monotonic() + 3
        scope.request_close(deadline, immediate=True)
        assert scope.finish(deadline).state == "closed"
        assert json.loads((root / "rm-args").read_text()) == [
            "rm",
            "--force",
            "--volumes",
            "a" * 64,
        ]
    finally:
        command.dispose()


@pytest.mark.parametrize("mode", ["stalled-create", "stalled-remove"])
def test_stalled_control_cli_uses_original_deadline_and_remains_unknown(
    fake_docker, mode: str
) -> None:
    root = fake_docker(mode)
    scope = CommandScope()
    command = _launch(scope)
    try:
        _ready(root / ("stalled-pid" if mode == "stalled-create" else "start-accepted"))
        started = time.monotonic()
        deadline = started + 0.5
        scope.request_close(deadline, immediate=True)
        assert scope.finish(deadline).state == "unknown"
        assert time.monotonic() - started < 1.5
        _ready(root / "stalled-pid")
        pid = int((root / "stalled-pid").read_text())
        time.sleep(0.2)
        with pytest.raises(ProcessLookupError):
            os.kill(pid, 0)
    finally:
        command.dispose()


def test_attach_client_loss_falls_back_to_force_rm_and_raises_ownership_error(
    fake_docker,
) -> None:
    """When attach exits while container stays running, non-force rm falls back to force rm."""
    root = fake_docker("attach-dropped")
    with pytest.raises(CommandOwnershipError):
        run_command(DockerCommandAdapter(), ["payload"])
    history = json.loads((root / "rm-history.json").read_text())
    assert history == [
        ["rm", "--volumes", "a" * 64],
        ["rm", "--force", "--volumes", "a" * 64],
    ]
    assert (root / "removed").exists()


def test_missing_container_before_positive_removal_proof_is_unknown(
    fake_docker,
) -> None:
    fake_docker("missing-container")
    with pytest.raises(CommandOwnershipError):
        run_command(DockerCommandAdapter(), ["payload"])


def test_remote_docker_endpoint_rejected_before_command_launch(fake_docker) -> None:
    root = fake_docker("natural")
    with pytest.raises(ValueError, match="local Unix"):
        DockerRuntime(root / "docker", endpoint="tcp://remote.example:2376")
    assert not (root / "create-args").exists()


def test_normal_exit_uses_non_force_rm_and_preserves_control_env(
    fake_docker, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = fake_docker("natural")
    monkeypatch.setenv("UNRELATED_HOST_SECRET", "dummy-sensitive-value")
    monkeypatch.setenv("DOCKER_DEFAULT_PLATFORM", "linux/amd64")
    monkeypatch.setenv("DOCKER_CONTEXT", "chosen-context")
    assert run_command(DockerCommandAdapter(), ["payload"]).stdout == "payload\n"
    history = json.loads((root / "rm-history.json").read_text())
    assert history == [["rm", "--volumes", "a" * 64]]
    for stage in ("create", "start", "rm"):
        assert (root / f"{stage}-host").read_text() == "unix:///fake-engine"
        assert (root / f"{stage}-platform").read_text() == "linux/amd64"
    create = json.loads((root / "create-args").read_text())
    assert "--env" not in create
    assert "dummy-sensitive-value" not in repr(create)


def test_cancellation_during_create_removes_late_identity_without_start(
    fake_docker,
) -> None:
    root = fake_docker("pending-create")
    scope = CommandScope()
    command = _launch(scope)
    try:
        _ready(root / "create-pending")
        deadline = time.monotonic() + 3
        scope.request_close(deadline, immediate=True)
        (root / "release-create").write_text("return identity")
        assert scope.finish(deadline).state == "closed"
        assert (root / "removed").exists()
        assert not (root / "start-args").exists()
    finally:
        command.dispose()
