"""Explicit preparation reuses content-keyed managed installations."""

from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Callable
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from unittest.mock import patch

import pytest

from artisan.execution.environments import cache_entries, native
from artisan.execution.environments.cache_cleanup import prune_environments
from artisan.execution.environments.cache_entries import discard_entry
from artisan.execution.environments.native import (
    _dependency_key,
    _DependencyInputs,
    lookup_native_environment,
    prepare_native_environment,
)
from artisan.execution.environments.native_activation import NativeActivation
from artisan.execution.environments.native_target import verify_native_environment
from artisan.execution.environments.pixi import install_locked, run_pixi
from artisan.execution.environments.source import (
    capture_environment_source,
    read_environment_inputs,
)
from artisan.schemas.execution.prepared_environment import (
    EnvironmentFile,
    EnvironmentSource,
    PreparedNativeEnvironment,
)
from artisan.schemas.operation_config.environment import Environment


@pytest.mark.parametrize("offline", [None, "true", "false"])
@pytest.mark.parametrize("command", ["lock", "install"])
def test_pixi_preserves_offline_policy(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, offline: str | None, command: str
) -> None:
    monkeypatch.delenv("PIXI_OFFLINE", raising=False)
    if offline is not None:
        monkeypatch.setenv("PIXI_OFFLINE", offline)
    monkeypatch.setenv("PIXI_CACHE_DIR", str(tmp_path / "cache"))
    monkeypatch.setenv("PIXI_PROJECT_ROOT", "/unrelated/workspace")
    monkeypatch.setenv("PIXI_ENVIRONMENT_NAME", "unrelated")
    manifest = tmp_path / "pixi.toml"
    with (
        patch(
            "artisan.execution.environments.pixi.pixi_executable", return_value="pixi"
        ),
        patch("artisan.execution.environments.pixi.subprocess.run") as run,
    ):
        if command == "lock":
            run_pixi(["lock", "--no-config"], manifest)
        else:
            install_locked(manifest, "default", preparation_lock=0)
    environment = run.call_args.kwargs["env"]
    assert environment.get("PIXI_OFFLINE") == offline
    assert environment["PIXI_CACHE_DIR"] == str(tmp_path / "cache")
    assert "PIXI_PROJECT_ROOT" not in environment
    assert "PIXI_ENVIRONMENT_NAME" not in environment
    assert run.call_args.args[0][1] == command
    assert run.call_args.kwargs["check"] is True


@pytest.fixture
def declaration(tmp_path: Path) -> Environment:
    source = tmp_path / "source"
    source.mkdir()
    (source / "pixi.toml").write_text(
        '[workspace]\nname="example"\nplatforms=["linux-64"]\n'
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
    return Environment.from_pixi(source / "pixi.toml")


def _dynamic_activation(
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


def test_prepare_once_reuses_target_across_declarations(
    declaration: Environment, tmp_path: Path
) -> None:
    cache = tmp_path / "cache"

    def install(
        manifest: Path, name: str, *, skip: tuple[str, ...] = (), **_: object
    ) -> None:
        assert not skip
        prefix = manifest.parent / ".pixi/envs" / name
        prefix.mkdir(parents=True)

    with (
        patch(
            "artisan.execution.environments.native.pixi_version", return_value="0.83.0"
        ),
        patch("artisan.execution.environments.native._validate_manifest"),
        patch(
            "artisan.execution.environments.native.install_locked", side_effect=install
        ) as installer,
        patch(
            "artisan.execution.environments.native.capture_native_activation",
            side_effect=_dynamic_activation,
        ) as capturer,
    ):
        first = prepare_native_environment(declaration, cache_root=cache)
        second = prepare_native_environment(declaration, cache_root=cache)
        copied = tmp_path / "copied"
        copied.mkdir()
        for name in ("pixi.toml", "pixi.lock"):
            (copied / name).write_bytes(
                (Path(declaration.manifest).parent / name).read_bytes()
            )
        third = prepare_native_environment(
            Environment.from_pixi(copied / "pixi.toml"), cache_root=cache
        )
        assert first == second == third
        assert installer.call_count == 1
        assert capturer.call_count == 1
    assert first.workspace.parent == cache / "deps"
    assert first.code is not None
    assert first.code.parent == cache / "targets"


def test_bound_target_survives_authored_change_but_next_lookup_requires_preparation(
    declaration: Environment, tmp_path: Path
) -> None:
    def install(
        manifest: Path, name: str, *, skip: tuple[str, ...] = (), **_: object
    ) -> None:
        (manifest.parent / ".pixi/envs" / name).mkdir(parents=True)

    with (
        patch(
            "artisan.execution.environments.native.pixi_version", return_value="0.83.0"
        ),
        patch("artisan.execution.environments.native._validate_manifest"),
        patch(
            "artisan.execution.environments.native.install_locked", side_effect=install
        ),
        patch(
            "artisan.execution.environments.native.capture_native_activation",
            side_effect=_dynamic_activation,
        ),
    ):
        target = prepare_native_environment(declaration, cache_root=tmp_path / "cache")
    manifest = Path(declaration.manifest)
    manifest.write_text(manifest.read_text() + '[dependencies]\npython = "3.12.*"\n')
    verify_native_environment(target)
    with pytest.raises(ValueError, match="prepare explicitly"):
        lookup_native_environment(declaration, cache_root=tmp_path / "cache")
    manifest.unlink()
    verify_native_environment(target)


def test_real_pixi_prepares_multi_env_with_unselected_wheel_placeholders(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import stat
    import subprocess
    import sys

    if sys.platform != "linux":
        pytest.skip("Native preparation requires Linux")

    monkeypatch.setenv("PIXI_OFFLINE", "true")

    source = tmp_path / "source"
    wheels = source / "wheels"
    wheels.mkdir(parents=True)
    unselected_wheel = wheels / "pkgb-1.0.0-py3-none-any.whl"
    unselected_wheel.write_bytes(b"real unselected wheel payload" * 128)

    (source / "pixi.toml").write_text(
        "[workspace]\n"
        'name = "multi-env-placeholder-probe"\n'
        "channels = []\n"
        'platforms = ["linux-64"]\n'
        'requires-pixi = "==0.83.0"\n'
        "\n"
        "[feature.b.dependencies]\n"
        'python = "==3.12.12"\n'
        "\n"
        "[feature.b.pypi-dependencies]\n"
        'pkgb = { path = "wheels/pkgb-1.0.0-py3-none-any.whl" }\n'
        "\n"
        "[environments]\n"
        "env-a = []\n"
        'env-b = ["b"]\n',
        encoding="utf-8",
    )
    (source / "pixi.lock").write_text(
        "version: 7\n"
        "platforms:\n"
        "- name: linux-64\n"
        "environments:\n"
        "  default:\n"
        "    channels: []\n"
        "    packages:\n"
        "      linux-64: []\n"
        "  env-a:\n"
        "    channels: []\n"
        "    packages:\n"
        "      linux-64: []\n"
        "  env-b:\n"
        "    channels: []\n"
        "    indexes:\n"
        "    - https://pypi.org/simple\n"
        "    packages:\n"
        "      linux-64:\n"
        "      - conda: https://conda.anaconda.org/conda-forge/linux-64/python-3.12.12-h0000000_0_cpython.conda\n"
        "      - pypi: ./wheels/pkgb-1.0.0-py3-none-any.whl\n"
        "packages:\n"
        "- conda: https://conda.anaconda.org/conda-forge/linux-64/python-3.12.12-h0000000_0_cpython.conda\n"
        "  sha256: 0000000000000000000000000000000000000000000000000000000000000000\n"
        "  md5: 00000000000000000000000000000000\n"
        "  license: Python-2.0\n"
        "  size: 1\n"
        "- pypi: ./wheels/pkgb-1.0.0-py3-none-any.whl\n"
        "  name: pkgb\n"
        "  version: 1.0.0\n",
        encoding="utf-8",
    )

    declaration = Environment.from_pixi(source / "pixi.toml", name="env-a")
    cache_root = tmp_path / "cache"
    target = prepare_native_environment(declaration, cache_root=cache_root)

    assert target.source.placeholders == ("wheels/pkgb-1.0.0-py3-none-any.whl",)
    assert "wheels/pkgb-1.0.0-py3-none-any.whl" not in {
        item.path for item in target.source.files
    }
    placeholder = target.workspace / "wheels/pkgb-1.0.0-py3-none-any.whl"
    assert placeholder.is_file()
    assert placeholder.stat().st_size == 0
    assert stat.S_IMODE(placeholder.stat().st_mode) == 0o644
    assert (target.workspace / ".pixi/envs/env-a").is_dir()
    assert not (target.workspace / ".pixi/envs/env-b").exists()

    # Mutating unselected wheel bytes on disk must still match lookup.
    assert lookup_native_environment(declaration, cache_root=cache_root) == target
    unselected_wheel.write_bytes(b"completely different unselected wheel bytes")
    assert lookup_native_environment(declaration, cache_root=cache_root) == target

    # Unrelated feature.b edit does NOT invalidate env-a's sliced source cache.
    manifest = source / "pixi.toml"
    manifest.write_text(
        manifest.read_text(encoding="utf-8").replace("==3.12.12", "==3.12.11"),
        encoding="utf-8",
    )
    assert prepare_native_environment(declaration, cache_root=cache_root) == target

    # Real selected-environment manifest-vs-lock drift must still fail --locked preparation.
    manifest.write_text(
        manifest.read_text(encoding="utf-8")
        + '\n[dependencies]\npython = "==3.12.11"\n',
        encoding="utf-8",
    )
    with pytest.raises(subprocess.CalledProcessError):
        prepare_native_environment(declaration, cache_root=cache_root)


def test_interrupted_installation_is_rebuilt_and_never_looks_complete(
    declaration: Environment, tmp_path: Path
) -> None:
    cache = tmp_path / "cache"

    def interrupted(manifest: Path, name: str, **_: object) -> None:
        prefix = manifest.parent / ".pixi/envs" / name
        prefix.mkdir(parents=True)
        (prefix / "partial").touch()
        raise KeyboardInterrupt

    def install(manifest: Path, name: str, **_: object) -> None:
        (manifest.parent / ".pixi/envs" / name).mkdir(parents=True)

    module = "artisan.execution.environments.native"
    with (
        patch(f"{module}.pixi_version", return_value="0.83.0"),
        patch(f"{module}._validate_manifest"),
        patch(f"{module}.capture_native_activation", side_effect=_dynamic_activation),
    ):
        with (
            patch(f"{module}.install_locked", side_effect=interrupted),
            pytest.raises(KeyboardInterrupt),
        ):
            prepare_native_environment(declaration, cache_root=cache)
        with pytest.raises(ValueError, match="prepare explicitly"):
            lookup_native_environment(declaration, cache_root=cache)
        with patch(f"{module}.install_locked", side_effect=install):
            target = prepare_native_environment(declaration, cache_root=cache)
    assert list(target.prefix.iterdir()) == []
    assert list((cache / "trash").iterdir()) == []
    assert lookup_native_environment(declaration, cache_root=cache) == target


def test_prepare_native_environment_emits_info_progress_logs(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    import logging

    monkeypatch.setattr(logging.getLogger("artisan"), "propagate", True)
    source = tmp_path / "pkg"
    (source / "src/demo").mkdir(parents=True)
    (source / "src/demo/__init__.py").write_text("X = 1\n")
    (source / "pyproject.toml").write_text(
        '[project]\nname="demo"\nversion="0.1.0"\nrequires-python=">=3.12"\n'
        '[build-system]\nrequires=["hatchling"]\nbuild-backend="hatchling.build"\n'
        '[tool.hatch.build.targets.wheel]\npackages=["src/demo"]\n'
        '[tool.pixi.workspace]\nname="demo"\nplatforms=["linux-64"]\n'
    )
    (source / "pixi.lock").write_text(
        json.dumps(
            {
                "version": 7,
                "environments": {
                    "default": {"packages": {"linux-64": [{"pypi": "./"}]}}
                },
                "packages": [
                    {"pypi": "./", "name": "demo", "requires_python": ">=3.12"}
                ],
            }
        )
    )
    decl = Environment.from_pixi(source / "pyproject.toml")

    def install(manifest: Path, name: str, **_: object) -> None:
        (manifest.parent / ".pixi/envs" / name).mkdir(parents=True)

    module = "artisan.execution.environments.native"
    with (
        patch(f"{module}.native_platform", return_value="linux-64"),
        patch(f"{module}.pixi_version", return_value="0.83.0"),
        patch(f"{module}._validate_manifest"),
        patch(f"{module}.install_locked", side_effect=install),
        patch(f"{module}.capture_native_activation", side_effect=_dynamic_activation),
        patch(f"{module}.create_code_layer"),
        caplog.at_level(logging.INFO, logger=module),
    ):
        prepare_native_environment(decl, cache_root=tmp_path / "cache")
        prepare_native_environment(decl, cache_root=tmp_path / "cache")

    assert "Building 1 local wheel(s) for environment 'default'" in caplog.text
    assert (
        "Installing locked Pixi dependencies for environment 'default'" in caplog.text
    )
    assert (
        "Creating code layer with 1 wheel(s) for environment 'default'" in caplog.text
    )
    assert "Reusing prepared native environment 'default'" in caplog.text


def test_missing_dependencies_are_installed_again(
    declaration: Environment, tmp_path: Path
) -> None:
    cache = tmp_path / "cache"

    def install(manifest: Path, name: str, **_: object) -> None:
        (manifest.parent / ".pixi/envs" / name).mkdir(parents=True)

    module = "artisan.execution.environments.native"
    with (
        patch(f"{module}.pixi_version", return_value="0.83.0"),
        patch(f"{module}._validate_manifest"),
        patch(f"{module}.capture_native_activation", side_effect=_dynamic_activation),
        patch(f"{module}.install_locked", side_effect=install) as installer,
    ):
        target = prepare_native_environment(declaration, cache_root=cache)
        discard_entry(target.workspace)
        with pytest.raises(ValueError, match="prepare explicitly"):
            lookup_native_environment(declaration, cache_root=cache)
        assert prepare_native_environment(declaration, cache_root=cache) == target
        assert installer.call_count == 2


def test_dependency_key_changes_only_with_what_pixi_reads() -> None:
    lock_input = EnvironmentFile(path="wheels/tool.whl", sha256="3" * 64, executable=0)
    code = EnvironmentFile(path="src/app.py", sha256="4" * 64, executable=0)
    source = EnvironmentSource(
        manifest_name="pixi.toml",
        name="default",
        selected_manifest_sha256="1" * 64,
        selected_lock_sha256="2" * 64,
        files=(code, lock_input),
    )

    selected = _DependencyInputs(
        paths=(lock_input.path,),
        placeholders=(),
        skipped=("app",),
        workspace_identity=("example", "1.0"),
    )

    def key(selection: _DependencyInputs = selected, **changes: object) -> str:
        return _dependency_key(source.model_copy(update=changes), selection, "linux-64")

    edited_code = code.model_copy(update={"sha256": "5" * 64})
    edited_input = lock_input.model_copy(update={"sha256": "5" * 64})
    assert key(files=(edited_code, lock_input)) == key()
    different = {
        key(files=(code, edited_input)),
        key(selected_lock_sha256="5" * 64),
        key(selected_manifest_sha256="5" * 64),
        key(name="other"),
        key(replace(selected, placeholders=("wheels/other.whl",))),
        key(replace(selected, skipped=())),
        key(replace(selected, workspace_identity=("other", "1.0"))),
        key(replace(selected, workspace_identity=("example", "2.0"))),
    }
    assert len(different | {key()}) == 9


@pytest.mark.parametrize(
    ("manifest_name", "text"),
    [
        ("pixi.toml", '[workspace]\nname = "tool"\nversion = "2.0"\n'),
        (
            "pyproject.toml",
            '[project]\nname = "tool"\nversion = "2.0"\n[tool.pixi.workspace]\n',
        ),
        (
            "pyproject.toml",
            '[project]\nname = "package"\nversion = "2.0"\n'
            '[tool.pixi.workspace]\nname = "tool"\n',
        ),
    ],
)
def test_environment_inputs_name_the_workspace_as_activation_does(
    declaration: Environment, manifest_name: str, text: str
) -> None:
    manifest = Path(declaration.manifest).with_name(manifest_name)
    manifest.write_text(text)

    inputs = read_environment_inputs(
        Environment.from_pixi(manifest), platform="linux-64"
    )

    assert inputs.workspace_identity == ("tool", "2.0")


def test_unused_wheel_inside_a_local_package_gets_a_placeholder(
    declaration: Environment, tmp_path: Path
) -> None:
    wheel = "package/wheels/other.whl"
    inputs = replace(
        read_environment_inputs(declaration, platform="linux-64"), placeholders=(wheel,)
    )
    captured = capture_environment_source(inputs)
    captured = replace(
        captured,
        source=captured.source.model_copy(
            update={
                "files": (EnvironmentFile(path=wheel, sha256="1" * 64, executable=0),),
                "placeholders": (),
            }
        ),
        contents=(b"captured with the package",),
    )
    observed: list[bytes] = []

    def install(manifest: Path, name: str, **_: object) -> None:
        observed.append((manifest.parent / wheel).read_bytes())
        (manifest.parent / ".pixi/envs" / name).mkdir(parents=True)

    with (
        patch.object(native, "_validate_manifest"),
        patch.object(native, "install_locked", side_effect=install),
        patch.object(
            native, "capture_native_activation", side_effect=_dynamic_activation
        ),
    ):
        native._prepare_dependencies(
            captured,
            inputs,
            cache_root=tmp_path / "cache",
            selected_platform="linux-64",
            current_pixi="0.83.0",
            pixi=None,
            system_env=None,
        )

    assert observed == [b""]


@pytest.mark.parametrize("step", ["verify_dependencies", "_verify_binding"])
def test_cleanup_during_preparation_never_removes_a_reused_entry(
    declaration: Environment, tmp_path: Path, step: str
) -> None:
    cache = tmp_path / "cache"

    def install(manifest: Path, name: str, **_: object) -> None:
        (manifest.parent / ".pixi/envs" / name).mkdir(parents=True)

    def after_cleanup(original: Callable[..., object]) -> Callable[..., object]:
        def run(*arguments: object) -> object:
            result = prune_environments(cache, older_than=timedelta(seconds=-1))
            assert result.removed == ()
            return original(*arguments)

        return run

    with (
        patch.object(native, "pixi_version", return_value="0.83.0"),
        patch.object(native, "_validate_manifest"),
        patch.object(native, "install_locked", side_effect=install),
        patch.object(
            native, "capture_native_activation", side_effect=_dynamic_activation
        ),
    ):
        target = prepare_native_environment(declaration, cache_root=cache)
        if step == "verify_dependencies":
            assert target.code is not None
            discard_entry(target.code)
        for entry in [held for held in cache_entries._HELD if cache in held.parents]:
            os.close(cache_entries._HELD.pop(entry))
        with patch.object(native, step, after_cleanup(getattr(native, step))):
            assert prepare_native_environment(declaration, cache_root=cache) == target
