"""Qualified Pixi platform, executable and preparation commands."""

from __future__ import annotations

import os
import platform
import shutil
import subprocess
import sys
from pathlib import Path


def pixi_executable() -> str:
    """Locate Pixi independently of an activated project environment."""
    executable = shutil.which("pixi") or str(Path.home() / ".pixi/bin/pixi")
    if not Path(executable).is_file():
        msg = "Pixi is required; install Pixi 0.83 before preparation"
        raise FileNotFoundError(msg)
    return executable


def pixi_version() -> str:
    """Read and qualify the executable used to activate prepared environments."""
    version = subprocess.check_output(
        [pixi_executable(), "--version"], text=True
    ).strip()
    if version != "pixi 0.83.0":
        msg = "Managed Pixi environments require qualified Pixi 0.83.0"
        raise ValueError(msg)
    return version


def native_platform() -> str:
    """Return the supported native Pixi platform without probing or provisioning."""
    platforms = {
        ("linux", "x86_64"): "linux-64",
        ("linux", "aarch64"): "linux-aarch64",
    }
    try:
        return platforms[sys.platform, platform.machine()]
    except KeyError as error:
        msg = "Native environment preparation is unsupported on this platform"
        raise ValueError(msg) from error


def install_locked(manifest: Path, name: str, *, skip: tuple[str, ...] = ()) -> None:
    """Install the selected environment without changing its canonical lock."""
    arguments = ["install", "--no-config", "--locked", "--environment", name]
    for package in skip:
        arguments.extend(("--skip", package))
    run_pixi(arguments, manifest)


def run_pixi(arguments: list[str], manifest: Path) -> None:
    """Run a preparation command independently of active Pixi settings."""
    environment = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith("PIXI_") or key in {"PIXI_CACHE_DIR", "PIXI_OFFLINE"}
    }
    subprocess.run(
        [
            pixi_executable(),
            *arguments,
            "--manifest-path",
            str(manifest),
        ],
        cwd=manifest.parent,
        env=environment,
        check=True,
        text=True,
        capture_output=True,
        timeout=300,
    )
