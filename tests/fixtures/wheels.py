"""Write small pure-Python wheels without a build backend."""

from __future__ import annotations

import base64
import csv
import hashlib
import io
from pathlib import Path
from zipfile import ZipFile


def write_wheel(
    path: Path,
    *,
    name: str = "probe",
    version: str = "0.1.0",
    dependency: str = "packaging>=24",
    python: str = ">=3.12",
    extra_files: dict[str, bytes] | None = None,
) -> Path:
    """Write a ``probe`` wheel with one module and one console script."""
    contents = {
        "probe/__init__.py": b"def main():\n    return 0\n",
        "probe-0.1.0.dist-info/METADATA": (
            f"Metadata-Version: 2.4\nName: {name}\nVersion: {version}\nRequires-Dist: {dependency}\nRequires-Python: {python}\n"
        ).encode(),
        "probe-0.1.0.dist-info/entry_points.txt": b"[console_scripts]\nProbeCLI = probe:main\n",
        "probe-0.1.0.dist-info/WHEEL": b"Wheel-Version: 1.0\nRoot-Is-Purelib: true\nTag: py3-none-any\n",
    }
    contents.update(extra_files or {})
    record = "probe-0.1.0.dist-info/RECORD"
    buffer = io.StringIO()
    writer = csv.writer(buffer)
    for relative, content in contents.items():
        checksum = (
            base64.urlsafe_b64encode(hashlib.sha256(content).digest())
            .rstrip(b"=")
            .decode()
        )
        writer.writerow((relative, f"sha256={checksum}", len(content)))
    writer.writerow((record, "", ""))
    contents[record] = buffer.getvalue().encode()
    with ZipFile(path, "w") as archive:
        for relative, content in contents.items():
            archive.writestr(relative, content)
    return path
