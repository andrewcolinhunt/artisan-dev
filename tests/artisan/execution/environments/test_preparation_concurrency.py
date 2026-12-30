"""Concurrent preparers share one complete target, including after a failed owner."""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import select
import subprocess
import sys
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from pathlib import Path
from time import monotonic, sleep
from typing import Any, Literal, cast
from unittest.mock import patch

import pytest

PreparationKind = Literal["native"]
pytestmark = pytest.mark.skipif(
    sys.platform != "linux", reason="Native preparation requires Linux"
)


def _source(root: Path, *, name: str = "source") -> None:
    source = root / name
    source.mkdir()
    (source / "pixi.toml").write_text(
        '[workspace]\nname="example"\nplatforms=["linux-64"]\n'
        f'[activation.env]\nSOURCE = "{name}"\n'
    )
    (source / "pixi.lock").write_text(
        json.dumps(
            {
                "version": 7,
                "environments": {"default": {"packages": {"linux-64": []}}},
                "packages": [],
            }
        )
    )


@contextmanager
def _process(
    root: Path, kind: PreparationKind, role: str, *, fail_owner: bool
) -> Iterator[subprocess.Popen[str]]:
    process = subprocess.Popen(
        [
            sys.executable,
            str(Path(__file__).resolve()),
            str(root),
            kind,
            role,
            str(int(fail_owner)),
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        yield process
    finally:
        if process.poll() is None:
            process.kill()
        process.communicate(timeout=10)


def _read_line(process: subprocess.Popen[str]) -> str:
    assert process.stdout is not None
    result = bytearray()
    deadline = monotonic() + 15
    while not result.endswith(b"\n"):
        remaining = max(0, deadline - monotonic())
        assert select.select([process.stdout], [], [], remaining)[0], (
            "Child did not reach its barrier"
        )
        character = os.read(process.stdout.fileno(), 1)
        assert character, "Child exited before reaching its barrier"
        result.extend(character)
    return result.decode().strip()


@pytest.mark.parametrize("kind", ["native"])
@pytest.mark.parametrize("fail_owner", [False, True])
def test_concurrent_preparation_reuses_or_retries_owner(
    tmp_path: Path, kind: PreparationKind, fail_owner: bool
) -> None:
    _source(tmp_path)
    with _process(tmp_path, kind, "owner", fail_owner=fail_owner) as owner:
        assert _read_line(owner) == "ready"
        assert _read_line(owner) == "working"
        with _process(tmp_path, kind, "contender", fail_owner=fail_owner) as contender:
            assert _read_line(contender) == "ready"
            if kind == "native" and not fail_owner:
                _assert_other_target_proceeds(tmp_path)
            blocked = False
            try:
                contender.wait(timeout=1)
            except subprocess.TimeoutExpired:
                blocked = True
            assert owner.stdin is not None
            owner.stdin.write("continue\n")
            owner.stdin.flush()
            owner_output, owner_error = owner.communicate(timeout=15)
            contender_output, contender_error = contender.communicate(timeout=15)
            assert contender.returncode == 0, contender_error
            assert owner.returncode == (1 if fail_owner else 0), owner_error
            assert blocked, "Contender returned before the owner finished preparation"
    if fail_owner:
        assert "Owner preparation failed" in owner_error
        assert (tmp_path / "contender.work").exists()
    else:
        assert json.loads(owner_output) == json.loads(contender_output)
        assert not (tmp_path / "contender.work").exists()
    assert (tmp_path / "owner.work").exists()


def _assert_other_target_proceeds(root: Path) -> None:
    _source(root, name="other-source")
    with _process(root, "native", "other", fail_owner=False) as other:
        output, error = other.communicate(timeout=15)
        assert other.returncode == 0, error
        assert json.loads(output.splitlines()[-1])["prefix"]
    assert (root / "other.work").exists()


@pytest.mark.parametrize("kind", ["native"])
def test_killed_preparation_is_repaired_by_the_next(
    tmp_path: Path, kind: PreparationKind
) -> None:
    _source(tmp_path)
    with _process(tmp_path, kind, "owner", fail_owner=False) as owner:
        assert _read_line(owner) == "ready"
        assert _read_line(owner) == "working"
        owner.kill()
        owner.wait(timeout=15)
    with _process(tmp_path, kind, "contender", fail_owner=False) as contender:
        _, error = contender.communicate(timeout=15)
        assert contender.returncode == 0, error


_INSTALLERS = {
    "dependencies": (
        "with preparation_lock(entry) as lock:\n"
        "    install_locked(entry / 'pixi.toml', 'default', preparation_lock=lock)\n"
    ),
    "local packages": (
        "with preparation_lock(entry) as lock:\n"
        "    install_wheels(installer, (entry / 'pkg.whl',), preparation_lock=lock)\n"
    ),
}


@pytest.mark.parametrize("installation", _INSTALLERS)
def test_surviving_installer_keeps_an_interrupted_entry_locked(
    tmp_path: Path, installation: str
) -> None:
    entry = tmp_path / "targets/entry"
    entry.mkdir(parents=True)
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    script = (
        '#!/bin/sh\ncd "$(dirname "$0")"\ntouch started\n'
        "while [ ! -e stop ]; do sleep 0.05; done\n"
    )
    for name in ("pixi", "uv"):
        binary = bin_dir / name
        binary.write_text(script)
        binary.chmod(0o755)
    installer = bin_dir / ("pixi" if installation == "dependencies" else "uv")
    program = (
        "import sys\n"
        "from pathlib import Path\n"
        "from artisan.execution.environments import wheels\n"
        "from artisan.execution.environments.pixi import install_locked\n"
        "from artisan.execution.environments.preparation_lock import preparation_lock\n"
        "from artisan.execution.environments.wheels import install_wheels\n"
        "entry, installer = map(Path, sys.argv[1:])\n"
        "wheels.uv_executable = lambda: installer\n" + _INSTALLERS[installation]
    )
    with subprocess.Popen(
        [sys.executable, "-c", program, str(entry), str(installer)],
        env={**os.environ, "PATH": f"{installer.parent}:{os.environ['PATH']}"},
    ) as owner:
        _wait_for(installer.with_name("started"))
        owner.kill()
        owner.wait(timeout=15)
    (lock_file,) = entry.parent.glob(".*.lock")
    with lock_file.open("a") as lock:
        with pytest.raises(BlockingIOError):
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        installer.with_name("stop").touch()
        fcntl.flock(lock, fcntl.LOCK_EX)


def _wait_for(path: Path) -> None:
    deadline = monotonic() + 15
    while not path.exists():
        assert monotonic() < deadline, f"{path.name} did not appear"
        sleep(0.02)


def _child(root: Path, kind: PreparationKind, role: str, fail_owner: bool) -> None:
    del kind
    from artisan.execution.environments import native
    from artisan.execution.environments.native_activation import NativeActivation
    from artisan.schemas.execution.prepared_environment import (
        PreparedNativeEnvironment,
    )
    from artisan.schemas.operation_config.environment import Environment

    announced = False
    original_key = native._dependency_key

    def announce() -> None:
        nonlocal announced
        if not announced:
            print("ready", flush=True)
            announced = True

    def work() -> None:
        (root / f"{role}.work").touch(exist_ok=False)
        if role == "owner":
            print("working", flush=True)
            assert sys.stdin.readline() == "continue\n"

    def fail() -> None:
        if role == "owner" and fail_owner:
            message = "Owner preparation failed"
            raise RuntimeError(message)

    def dependency_key(*arguments: Any) -> str:
        result = original_key(*arguments)
        announce()
        return result

    def install(
        path: Path, name: str, *, skip: tuple[str, ...] = (), **_: object
    ) -> None:
        (path.parent / ".pixi/envs" / name).mkdir(parents=True)
        work()
        fail()

    def capture_activation(
        target: PreparedNativeEnvironment, **_kwargs: object
    ) -> NativeActivation:
        return NativeActivation(
            activation_mode="dynamic_pixi_run",
            env={},
            env_sha256=hashlib.sha256(b"{}").hexdigest(),
            workspace=target.workspace,
            prefix=target.prefix,
            pixi_version=target.pixi_version,
        )

    with ExitStack() as stack:
        for replacement in (
            patch.object(native, "pixi_version", return_value="0.83.0"),
            patch.object(native, "native_platform", return_value="linux-64"),
            patch.object(native, "_validate_manifest"),
            patch.object(native, "install_locked", side_effect=install),
            patch.object(
                native, "capture_native_activation", side_effect=capture_activation
            ),
            patch.object(native, "_dependency_key", side_effect=dependency_key),
        ):
            stack.enter_context(replacement)
        source = "other-source" if role == "other" else "source"
        target = native.prepare_native_environment(
            Environment.from_pixi(root / source / "pixi.toml"),
            cache_root=root / "cache",
        )
    print(target.model_dump_json(), flush=True)


if __name__ == "__main__":
    _child(
        Path(sys.argv[1]),
        cast(PreparationKind, sys.argv[2]),
        sys.argv[3],
        bool(int(sys.argv[4])),
    )
