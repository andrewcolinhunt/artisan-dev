"""Explicit native preparation and pure lookup of canonical Pixi software."""

from __future__ import annotations

import hashlib
import os
import shutil
import subprocess
from pathlib import Path

from artisan.execution.environments import _wheel_builder
from artisan.execution.environments.native_target import (
    native_executable,
    publish_native_environment,
    read_native_binding,
    verify_native_environment,
)
from artisan.execution.environments.pixi import (
    install_locked,
    native_platform,
    pixi_version,
    run_pixi,
)
from artisan.execution.environments.preparation_lock import preparation_lock
from artisan.execution.environments.source import read_environment_inputs
from artisan.execution.environments.source_membership import (
    source_matches,
    verify_current_source,
)
from artisan.execution.environments.wheels import verify_wheel_installation
from artisan.schemas.execution.prepared_environment import (
    NATIVE_BINDING_FILENAME,
    EnvironmentSource,
    PreparedNativeEnvironment,
)
from artisan.schemas.operation_config.environment import Environment

BINDING_FILENAME = NATIVE_BINDING_FILENAME


def prepare_native_environment(
    declaration: Environment, *, cache_root: Path
) -> PreparedNativeEnvironment:
    """Install a bounded snapshot once at its final path, then publish evidence.

    Local static Hatch packages are built from captured bytes and installed as
    ordinary wheels. The authored manifest and lock are never rewritten.
    """
    cache_root = cache_root.resolve()
    selected_platform = native_platform()
    pixi_version()
    inputs = read_environment_inputs(declaration, platform=selected_platform)
    build_source = _wheel_builder.capture_build_source(
        inputs, cache_root=cache_root, selected_platform=selected_platform
    )
    captured = build_source.captured
    builder = build_source.builder
    workspace = _workspace(cache_root, captured.source, selected_platform)
    with preparation_lock(workspace):
        if (workspace / BINDING_FILENAME).exists():
            return _verify_binding(workspace, captured.source, selected_platform)
        captured.write(workspace)
        try:
            _validate_manifest(workspace / captured.source.manifest_name)
            wheels, paths = _wheel_builder.build_wheels(build_source, workspace)
            install_locked(
                workspace / captured.source.manifest_name,
                declaration.name,
                skip=tuple(package.name for package in inputs.packages),
            )
            prefix = workspace / ".pixi/envs" / declaration.name
            if paths:
                assert builder is not None
                _install_wheels(
                    native_executable(builder, "python"),
                    prefix / "bin/python",
                    paths,
                )
                verify_wheel_installation(paths, interpreter=prefix / "bin/python")
            target = PreparedNativeEnvironment(
                source=captured.source,
                platform=selected_platform,
                wheels=wheels,
                workspace=workspace,
                prefix=prefix,
            )
            verify_current_source(declaration, target.source, selected_platform)
            publish_native_environment(target)
            verify_native_environment(target)
            return target
        except Exception:
            shutil.rmtree(workspace)
            raise


def lookup_native_environment(
    declaration: Environment, *, cache_root: Path
) -> PreparedNativeEnvironment:
    """Find exact prepared software with no subprocess, build, solve or install.

    Lookup checks captured files and a conservative bounded source membership
    inventory. New excluded files also require preparation; ordinary Python
    interpreter caches do not. No missing target falls back to host software.
    """
    selected_platform = native_platform()
    inputs = read_environment_inputs(declaration, platform=selected_platform)
    root = cache_root.resolve() / "native-v2"
    for path in sorted(root.glob(f"*/{BINDING_FILENAME}")):
        target = PreparedNativeEnvironment.model_validate_json(path.read_bytes())
        if (
            target.platform != selected_platform
            or target.source.name != declaration.name
            or not _wheel_builder.wheel_builders_match(target)
        ):
            continue
        if source_matches(inputs, target.source):
            return _verify_binding(path.parent, target.source, selected_platform)
    msg = "No compatible prepared native environment; call prepare explicitly"
    raise ValueError(msg)


def _workspace(
    cache_root: Path, source: EnvironmentSource, selected_platform: str
) -> Path:
    descriptor = f"{source.digest}\0{selected_platform}"
    if source.packages:
        descriptor += f"\0{_wheel_builder.wheel_builder_digest(selected_platform)}"
    key = hashlib.sha256(descriptor.encode()).hexdigest()
    return cache_root / "native-v2" / key


def _verify_binding(
    workspace: Path, source: EnvironmentSource, selected_platform: str
) -> PreparedNativeEnvironment:
    target = read_native_binding(workspace, source, selected_platform)
    if not _wheel_builder.wheel_builders_match(target):
        msg = "Prepared native binding does not match its source or final location"
        raise ValueError(msg)
    verify_native_environment(target)
    return target


def _install_wheels(
    builder_python: Path, target_python: Path, wheels: tuple[Path, ...]
) -> None:
    subprocess.run(
        [
            str(builder_python),
            "-I",
            "-m",
            "pip",
            "--isolated",
            "--python",
            str(target_python),
            "install",
            "--no-index",
            "--no-deps",
            "--no-compile",
            *map(str, wheels),
        ],
        env={
            "PATH": f"{builder_python.parent}{os.pathsep}/usr/bin{os.pathsep}/bin",
            "PIP_CONFIG_FILE": os.devnull,
        },
        check=True,
        text=True,
        capture_output=True,
        timeout=180,
    )


def _validate_manifest(manifest: Path) -> None:
    run_pixi(["workspace", "name", "--no-config", "get"], manifest)
