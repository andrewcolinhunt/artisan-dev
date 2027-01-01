"""Tests for the ``artisan env`` commands."""

from __future__ import annotations

import json
import time
from pathlib import Path
from unittest.mock import patch

import pytest

from artisan.cli import main
from artisan.execution.environments import cache_cleanup

DAY = 24 * 60 * 60


@pytest.fixture
def root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Provide a cache with one entry unused for 20 days and one for 5 days."""
    result = tmp_path / "cache"
    for digit, days in (("a", 20), ("b", 5)):
        entry = result / "targets" / (digit * 64)
        entry.mkdir(parents=True)
        used = int(time.time() - days * DAY)
        entry.with_name(f".{entry.name}.used").write_text(f"{used:010d}\n")
    monkeypatch.setenv("ARTISAN_CACHE_ROOT", str(tmp_path / "unused-default"))
    return result


def _remaining(root: Path) -> list[str]:
    entries = (root / "targets").iterdir()
    return sorted(path.name[0] for path in entries if path.is_dir())


def test_env_prune_text_lists_removed_entries(
    root: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (root / "scratch").mkdir()
    (root / "native-v2").mkdir()

    assert main(["env", "prune", "--cache-root", str(root)]) == 0

    captured = capsys.readouterr()
    assert captured.err == ""
    assert f"Removed from {root}: 1 (" in captured.out
    assert f"  targets/{'a' * 64}\n" in captured.out
    assert "Kept: 0 in use, 1 recent or still needed" in captured.out
    assert "  scratch (" in captured.out
    assert "native-v2" in captured.out
    assert _remaining(root) == ["b"]


def test_env_prune_json_dry_run_keeps_everything(
    root: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    arguments = ["--cache-root", str(root), "--older-than", "3d", "--dry-run"]
    assert main(["env", "prune", *arguments, "--json"]) == 0

    payload = json.loads(capsys.readouterr().out)
    assert payload["dry_run"] is True
    assert payload["removed"] == [f"targets/{'a' * 64}", f"targets/{'b' * 64}"]
    assert payload["freed_bytes"] > 0
    assert _remaining(root) == ["a", "b"]


def test_env_prune_uses_the_configured_cache(
    root: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("ARTISAN_CACHE_ROOT", str(root))
    assert main(["env", "prune", "--older-than", "0d"]) == 0
    assert _remaining(root) == []


def test_env_prune_missing_cache_creates_nothing(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    missing = tmp_path / "missing"
    assert main(["env", "prune", "--cache-root", str(missing)]) == 0
    assert f"Removed from {missing}: 0" in capsys.readouterr().out
    assert not missing.exists()


@pytest.mark.parametrize("age", ["14", "d", "-1d", "1.5d", "2w", "999999d"])
def test_env_prune_rejects_unclear_age(root: Path, age: str) -> None:
    with pytest.raises(SystemExit) as raised:
        main(["env", "prune", "--cache-root", str(root), f"--older-than={age}"])
    assert raised.value.code == 2
    assert _remaining(root) == ["a", "b"]


def test_env_prune_retired_warns_about_older_versions(
    root: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    retired = root / "native" / ("c" * 64)
    retired.mkdir(parents=True)

    arguments = ["--cache-root", str(root), "--retired", "--json"]
    assert main(["env", "prune", *arguments]) == 0

    captured = capsys.readouterr()
    assert "older Artisan may still be using" in captured.err
    assert f"native/{retired.name}" in json.loads(captured.out)["removed"]
    assert not (root / "native").exists()


def test_env_prune_reports_entries_it_cannot_remove(
    root: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    denied = PermissionError("denied")
    with patch.object(cache_cleanup, "move_to_trash", side_effect=denied):
        assert main(["env", "prune", "--cache-root", str(root)]) == 1
    assert f"Could not remove:\n  targets/{'a' * 64}: denied" in capsys.readouterr().out


def test_env_prune_invalid_default_cache_is_an_error(
    root: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("ARTISAN_CACHE_ROOT", "relative/cache")
    assert main(["env", "prune", "--json"]) == 1
    envelope = json.loads(capsys.readouterr().out)
    assert envelope["code"] == "environment_prune_failed"
    assert "ARTISAN_CACHE_ROOT" in envelope["message"]


def test_env_prune_images_selects_docker_on_path(
    root: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    programs = tmp_path / "programs"
    programs.mkdir()
    monkeypatch.setenv("PATH", str(programs))
    arguments = ["env", "prune", "--cache-root", str(root), "--images"]

    assert main(arguments) == 1
    assert "docker" in capsys.readouterr().err
    assert _remaining(root) == ["a", "b"]

    # This stand-in lists no images and accepts every command.
    (programs / "docker").symlink_to("/usr/bin/true")
    assert main(arguments) == 0
    assert _remaining(root) == ["b"]


def test_env_prune_text_shows_manifest_env_labels_without_breaking_json(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from artisan.schemas.execution.prepared_environment import (
        NATIVE_BINDING_FILENAME,
        NATIVE_DEPENDENCIES_FILENAME,
        EnvironmentSource,
        PreparedDependencies,
        PreparedNativeEnvironment,
    )

    cache_root = tmp_path / "cache"
    deps = cache_root / "deps" / ("a" * 64)
    target = cache_root / "targets" / ("b" * 64)
    for entry in (deps, target):
        entry.mkdir(parents=True)
        used = int(time.time() - 20 * DAY)
        entry.with_name(f".{entry.name}.used").write_text(f"{used:010d}\n")

    deps_record = PreparedDependencies(
        name="gpu",
        manifest_name="pyproject.toml",
        platform="linux-64",
        workspace=deps,
        prefix=deps / ".pixi/envs/gpu",
    )
    (deps / NATIVE_DEPENDENCIES_FILENAME).write_text(deps_record.model_dump_json())

    target_record = PreparedNativeEnvironment(
        source=EnvironmentSource(
            manifest_name="pyproject.toml",
            name="gpu",
            selected_manifest_sha256="c" * 64,
            selected_lock_sha256="d" * 64,
        ),
        platform="linux-64",
        workspace=deps,
        prefix=deps / ".pixi/envs/gpu",
        code=target,
    )
    (target / NATIVE_BINDING_FILENAME).write_text(target_record.model_dump_json())

    assert main(["env", "prune", "--cache-root", str(cache_root), "--dry-run"]) == 0
    text = capsys.readouterr().out
    assert f"  targets/{'b' * 64} (pyproject.toml:gpu)\n" in text
    assert f"  deps/{'a' * 64} (pyproject.toml:gpu)\n" in text

    assert main(["env", "prune", "--cache-root", str(cache_root), "--json"]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["removed"] == [f"targets/{'b' * 64}", f"deps/{'a' * 64}"]
    assert payload["entry_labels"] == {
        f"targets/{'b' * 64}": "pyproject.toml:gpu",
        f"deps/{'a' * 64}": "pyproject.toml:gpu",
    }
