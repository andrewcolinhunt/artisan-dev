"""Install one fixture module beside Artisan, so that fresh workers import it."""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path
from textwrap import dedent


def install_application(root: Path, name: str) -> Callable[..., str]:
    """Return a function that runs a program where ``fixtures/<name>.py`` is installed."""
    environment = root / "environment"
    venv = [sys.executable, "-m", "venv", "--without-pip", "--system-site-packages"]
    subprocess.run([*venv, str(environment)], check=True)
    (site,) = (environment / "lib").glob("python*/site-packages")
    shutil.copy(Path(__file__).with_name(f"{name}.py"), site)
    metadata = site / f"{name}-1.0.dist-info"
    metadata.mkdir()
    (metadata / "METADATA").write_text(f"Name: {name}\nVersion: 1.0\n")
    (metadata / "RECORD").write_text(f"{name}.py,,\n")

    def run(program: str, root: Path, **variables: str) -> str:
        completed = subprocess.run(
            [str(environment / "bin/python"), "-c", dedent(program), str(root)],
            check=False,
            env={**os.environ, **variables},
            capture_output=True,
            text=True,
            timeout=120,
        )
        assert completed.returncode == 0, completed.stderr
        return completed.stdout

    return run
