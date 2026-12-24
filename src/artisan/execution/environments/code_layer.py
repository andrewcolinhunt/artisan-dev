"""Attach local packages to installed dependencies that other targets share.

A code layer is a Python virtual environment based on the dependency prefix. The
prefix itself is never written to, so many layers can use it at once.
"""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

from artisan.execution.environments.wheels import verify_wheel_installation

LAYER_STARTUP_FILENAME = "_artisan_layer.pth"
# Some packages locate their data through sys.prefix, which a virtual
# environment would otherwise point at the layer.
LAYER_STARTUP = "import sys; sys.prefix = sys.exec_prefix = sys.base_prefix\n"
_LAUNCHER_HEADER_LINES = 3


def create_code_layer(
    layer: Path,
    *,
    prefix: Path,
    wheels: tuple[Path, ...],
    package_names: tuple[str, ...],
    builder_python: Path,
    preparation_lock: int,
) -> None:
    """Install local wheels over a dependency prefix without changing it.

    The startup file must come last. With it in place, an installer run by the
    layer's Python would write into the shared prefix.
    """
    _run(
        [
            str(prefix / "bin/python"),
            "-I",
            "-m",
            "venv",
            "--without-pip",
            "--system-site-packages",
            "--symlinks",
            str(layer),
        ],
        preparation_lock=preparation_lock,
    )
    python = layer / "bin/python"
    _install_wheels(builder_python, python, wheels, preparation_lock=preparation_lock)
    verify_wheel_installation(wheels, interpreter=python)
    _copy_launchers(prefix, layer)
    _site_packages(python).joinpath(LAYER_STARTUP_FILENAME).write_text(LAYER_STARTUP)
    _verify_layer(layer, prefix=prefix, package_names=package_names)


def _copy_launchers(prefix: Path, layer: Path) -> None:
    """Let programs installed by dependencies import local packages.

    Installed launchers name the interpreter they start in their first lines.
    """
    dependency_python = str(prefix / "bin/python").encode()
    layer_python = str(layer / "bin/python").encode()
    for launcher in (prefix / "bin").iterdir():
        copy = layer / "bin" / launcher.name
        if copy.exists() or not launcher.is_file():
            continue
        with launcher.open("rb") as stream:
            if stream.read(2) != b"#!":
                continue
            stream.seek(0)
            header = b"".join(stream.readline() for _ in range(_LAUNCHER_HEADER_LINES))
            if dependency_python not in header:
                continue
            copy.write_bytes(
                header.replace(dependency_python, layer_python) + stream.read()
            )
        copy.chmod(0o755)


def _verify_layer(layer: Path, *, prefix: Path, package_names: tuple[str, ...]) -> None:
    program = (
        "import importlib.metadata, json, sys; print(json.dumps([sys.prefix, "
        "[str(importlib.metadata.distribution(name).locate_file('')) "
        "for name in sys.argv[1:]]]))"
    )
    observed_prefix, locations = json.loads(
        _python_output(layer / "bin/python", program, *package_names)
    )
    if observed_prefix != str(prefix):
        msg = "Local package layer does not use its dependency prefix"
        raise ValueError(msg)
    if any(not Path(location).is_relative_to(layer) for location in locations):
        msg = "Local packages are not loaded from their own layer"
        raise ValueError(msg)


def _site_packages(python: Path) -> Path:
    return Path(
        _python_output(python, "import sysconfig; print(sysconfig.get_path('purelib'))")
    )


def _python_output(python: Path, program: str, *arguments: str) -> str:
    # Isolated mode ignores PYTHONDONTWRITEBYTECODE, including at startup.
    return subprocess.check_output(
        [str(python), "-I", "-B", "-c", program, *arguments], text=True, timeout=30
    ).strip()


def _install_wheels(
    builder_python: Path,
    target_python: Path,
    wheels: tuple[Path, ...],
    *,
    preparation_lock: int,
) -> None:
    _run(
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
        preparation_lock=preparation_lock,
    )


def _run(command: list[str], *, preparation_lock: int) -> None:
    subprocess.run(
        command,
        env={
            "PATH": f"{Path(command[0]).parent}{os.pathsep}/usr/bin{os.pathsep}/bin",
            "PIP_CONFIG_FILE": os.devnull,
        },
        check=True,
        text=True,
        capture_output=True,
        timeout=180,
        pass_fds=(preparation_lock,),
    )
