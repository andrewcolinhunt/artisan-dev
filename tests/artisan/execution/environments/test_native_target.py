"""Managed native targets require completion, not repeated installed-byte audits."""

from __future__ import annotations

import fcntl
import hashlib
from pathlib import Path
from typing import IO
from unittest.mock import patch

import pytest

from artisan.execution.environments.cache_entries import use_file
from artisan.execution.environments.native_target import (
    native_executable,
    publish_dependencies,
    publish_native_environment,
    verify_native_environment,
)
from artisan.schemas.execution.prepared_environment import (
    NATIVE_BINDING_FILENAME,
    NATIVE_DEPENDENCIES_FILENAME,
    EnvironmentSource,
    PreparedNativeEnvironment,
)


@pytest.fixture
def target(tmp_path: Path) -> PreparedNativeEnvironment:
    workspace = tmp_path / "prepared"
    workspace.mkdir()
    (workspace / "pixi.toml").write_bytes(b"source")
    (workspace / "pixi.lock").write_bytes(b"lock")
    prefix = workspace / ".pixi/envs/default"
    (prefix / "bin").mkdir(parents=True)
    executable = prefix / "bin/tool"
    executable.write_text("#!/bin/sh\nexit 0\n")
    executable.chmod(0o755)
    (prefix / "bin/alias").symlink_to("tool")
    result = PreparedNativeEnvironment(
        source=EnvironmentSource(
            manifest_name="pixi.toml",
            name="default",
            selected_manifest_sha256=hashlib.sha256(b"source").hexdigest(),
            selected_lock_sha256=hashlib.sha256(b"lock").hexdigest(),
        ),
        platform="linux-64",
        workspace=workspace,
        prefix=prefix,
    )
    publish_native_environment(result)
    return result


def test_native_executable_stays_in_selected_prefix(
    target: PreparedNativeEnvironment,
) -> None:
    assert native_executable(target, "alias") == target.prefix / "bin/alias"
    with pytest.raises(FileNotFoundError):
        native_executable(target, "host-only")
    with pytest.raises(ValueError, match="inside the prepared"):
        native_executable(target, "/bin/sh")
    (target.prefix / "bin/escape").symlink_to("/bin/sh")
    with pytest.raises(ValueError, match="inside the prepared"):
        native_executable(target, "escape")
    (target.prefix / "bin/tool").chmod(0o644)
    with pytest.raises(ValueError, match="not executable"):
        native_executable(target, "tool")


def test_native_verification_never_reads_installed_payloads(
    target: PreparedNativeEnvironment,
) -> None:
    (target.prefix / "bin/tool").write_text("unsupported manual change")
    (target.prefix / "added.py").write_text("also unsupported")
    (target.prefix / "bin/alias").unlink()
    original_open = Path.open

    def bounded_open(
        path: Path,
        mode: str = "r",
        buffering: int = -1,
        encoding: str | None = None,
        errors: str | None = None,
        newline: str | None = None,
    ) -> IO[str] | IO[bytes]:
        if path.is_relative_to(target.prefix):
            pytest.fail(f"Installed payload was opened: {path}")
        return original_open(path, mode, buffering, encoding, errors, newline)

    with (
        patch.object(Path, "open", bounded_open),
        patch.object(Path, "rglob", side_effect=AssertionError("installed scan")),
        patch("subprocess.run", side_effect=AssertionError("provisioning")),
    ):
        verify_native_environment(target)


@pytest.mark.parametrize("missing", ["record", "prefix", "manifest"])
def test_native_verification_rejects_incomplete_target(
    target: PreparedNativeEnvironment, missing: str
) -> None:
    if missing == "record":
        (target.workspace / NATIVE_BINDING_FILENAME).unlink()
    elif missing == "prefix":
        target.prefix.rename(target.prefix.with_name("unavailable"))
    else:
        (target.workspace / target.source.manifest_name).unlink()
    with pytest.raises(ValueError, match="prepare explicitly"):
        verify_native_environment(target)


def test_native_verification_rejects_different_completion_record(
    target: PreparedNativeEnvironment,
) -> None:
    changed = target.model_copy(update={"platform": "linux-aarch64"})
    publish_native_environment(changed)
    with pytest.raises(ValueError, match="completion record differs"):
        verify_native_environment(target)


def test_native_completion_rejects_unknown_fields(
    target: PreparedNativeEnvironment,
) -> None:
    data = target.model_dump(mode="json")
    data["unexpected"] = True
    with pytest.raises(ValueError, match="Extra inputs"):
        PreparedNativeEnvironment.model_validate(data)


@pytest.fixture
def layered(
    target: PreparedNativeEnvironment, tmp_path: Path
) -> PreparedNativeEnvironment:
    """Move the completion record to a separate code location."""
    (target.workspace / NATIVE_BINDING_FILENAME).unlink()
    code = tmp_path / "code"
    (code / "bin").mkdir(parents=True)
    result = target.model_copy(update={"code": code})
    publish_dependencies(result.dependencies)
    publish_native_environment(result)
    return result


def test_native_executable_prefers_local_programs(
    layered: PreparedNativeEnvironment,
) -> None:
    assert layered.code is not None
    local = layered.code / "bin/tool"
    local.write_text("#!/bin/sh\nexit 0\n")
    local.chmod(0o755)
    assert native_executable(layered, "tool") == layered.prefix / "bin/tool"

    # Only targets with local packages have programs of their own.
    with_packages = layered.model_copy(update={"wheels": (object(),)})
    assert native_executable(with_packages, "tool") == local
    assert native_executable(with_packages, "alias") == layered.prefix / "bin/alias"
    (layered.code / "bin/escape").symlink_to("/bin/sh")
    with pytest.raises(ValueError, match="inside the prepared"):
        native_executable(with_packages, "escape")


def test_verification_keeps_both_entries_in_use(
    layered: PreparedNativeEnvironment,
) -> None:
    assert layered.code is not None
    verify_native_environment(layered)
    for entry in (layered.workspace, layered.code):
        with (
            use_file(entry).open("rb") as stream,
            pytest.raises(BlockingIOError),
        ):
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)


def test_missing_or_different_dependencies_require_preparation(
    layered: PreparedNativeEnvironment,
) -> None:
    record = layered.workspace / NATIVE_DEPENDENCIES_FILENAME
    changed = layered.dependencies.model_copy(update={"platform": "linux-aarch64"})
    record.write_text(changed.model_dump_json())
    with pytest.raises(ValueError, match="differ from the selected target"):
        verify_native_environment(layered)
    record.unlink()
    with pytest.raises(ValueError, match="prepare explicitly"):
        verify_native_environment(layered)
