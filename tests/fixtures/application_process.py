"""Run source in a fresh interpreter, with or without the test application."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path
from textwrap import dedent

APPLICATION = "integration_registration_application"


def run_application_process(
    source: str, root: Path, *, ambient: str = "", installed: bool = True
) -> str:
    """Run ``source`` with ``root`` as its argument and return its standard output.

    Args:
        source: Python source, dedented before it runs.
        root: Directory passed as the only argument.
        ambient: Modules named by ``ARTISAN_LOAD_MODULES``.
        installed: Whether the application package can be imported.

    Returns:
        Standard output of the process, which must exit successfully.
    """
    repo = Path(__file__).resolve().parents[2]
    paths = [str(repo / "src"), str(repo / "tests")]
    if installed:
        paths.insert(0, str(_install_application(repo, root)))
    environment = {
        **os.environ,
        "PYTHONPATH": os.pathsep.join(paths),
        "ARTISAN_LOAD_MODULES": ambient,
        "POLARS_MAX_THREADS": "2",
        "RAYON_NUM_THREADS": "2",
    }
    result = subprocess.run(
        [sys.executable, "-c", dedent(source), str(root)],
        check=False,
        capture_output=True,
        text=True,
        env=environment,
        cwd=repo,
        timeout=90,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    return result.stdout


def _install_application(repo: Path, root: Path) -> Path:
    site = root / "application-site"
    package = site / APPLICATION
    package.mkdir(parents=True, exist_ok=True)
    (package / "__init__.py").write_bytes(
        (repo / "tests/fixtures/registration_application.py").read_bytes()
    )
    metadata = site / f"{APPLICATION}-1.0.dist-info"
    metadata.mkdir(exist_ok=True)
    (metadata / "METADATA").write_text(f"Name: {APPLICATION}\nVersion: 1.0\n")
    (metadata / "RECORD").write_text(f"{APPLICATION}/__init__.py,,\n")
    return site
