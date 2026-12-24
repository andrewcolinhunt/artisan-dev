"""Attach local packages to installed dependencies that other targets share.

A code layer is a Python virtual environment based on the dependency prefix. The
prefix itself is never written to, so many layers can use it at once.
"""

from __future__ import annotations

import json
import os
import shlex
import subprocess
from pathlib import Path

from artisan.execution.environments.wheels import verify_wheel_installation

LAYER_STARTUP_FILENAME = "_artisan_layer.pth"
# Some packages locate their data through sys.prefix, which a virtual
# environment would otherwise point at the layer.
LAYER_STARTUP = "import sys; sys.prefix = sys.exec_prefix = sys.base_prefix\n"
# Installers start a Python program from a shell when its interpreter path is long.
_SHELL_TRAMPOLINE = (b"#!/bin/sh\n", b"'''exec' ")
_HEADER_BYTES = 4096
# The shell runs the second line. Python reads it as a string, so that
# `python path/to/starter` works like it does for the program itself.
_STARTER = """\
#!/bin/sh
'''exec' {command} "$@"
'''
import sys

__file__ = sys.argv[0] = {program!r}
if sys.path[0] == {starter_directory!r}:
    sys.path[0] = {program_directory!r}
with open(__file__, "rb") as stream:
    exec(compile(stream.read(), __file__, "exec"))
"""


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
    site = _site_packages(python)
    _reject_shared_names(site, _site_packages(prefix / "bin/python"))
    _link_programs(prefix, layer)
    (site / LAYER_STARTUP_FILENAME).write_text(LAYER_STARTUP)
    _verify_layer(layer, prefix=prefix, package_names=package_names)


def _reject_shared_names(site: Path, dependency_site: Path) -> None:
    """Fail when a local package would hide modules that a dependency installed."""
    for entry in site.iterdir():
        installed = dependency_site / entry.name
        if entry.is_dir() and installed.is_dir():
            hidden = _module_files(installed) - _module_files(entry)
            if hidden:
                msg = (
                    f"A local package and a dependency both provide {entry.name}. "
                    f"The local one would hide {min(hidden)}"
                )
                raise ValueError(msg)


def _module_files(folder: Path) -> set[str]:
    return {
        path.relative_to(folder.parent).as_posix()
        for path in folder.rglob("*")
        if path.is_file() and "__pycache__" not in path.parts
    }


def _link_programs(prefix: Path, layer: Path) -> None:
    """Let Python programs installed by dependencies import local packages.

    Each program stays in the dependency prefix, next to any files it needs, and
    the layer starts it with its own interpreter.
    """
    dependency_python = str(prefix / "bin/python").encode()
    for program in (prefix / "bin").iterdir():
        starter = layer / "bin" / program.name
        if starter.exists() or not program.is_file():
            continue
        with program.open("rb") as stream:
            first, second = (stream.readline(_HEADER_BYTES) for _ in range(2))
        shell, trampoline = _SHELL_TRAMPOLINE
        if first == shell and second.startswith(trampoline):
            first = b"#!" + second.removeprefix(trampoline).lstrip(b"\"'")
        if first.startswith(b"#!" + dependency_python):
            starter.write_text(
                _STARTER.format(
                    command=shlex.join([str(layer / "bin/python"), str(program)]),
                    program=str(program),
                    program_directory=str(program.parent),
                    starter_directory=str(starter.parent),
                )
            )
            starter.chmod(0o755)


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
