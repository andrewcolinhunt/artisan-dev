"""A small store saved by the current format version, and the command that saves it.

Rebuild it after raising ``STORE_VERSION``, from the repository root::

    PYTHONPATH=tests pixi run -e dev python -m fixtures.saved_store
"""

from __future__ import annotations

import getpass
import json
import re
import shutil
import socket
import tarfile
from pathlib import Path

import polars as pl
from integration.conftest import create_native_pipeline

from artisan.operations.curator import Filter, Merge
from artisan.operations.examples import DataGenerator, MetricCalculator
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.storage.core.store_format import STORE_FORMAT_DIGEST, STORE_VERSION
from artisan.storage.io.writer_lock import WRITER_LOCK_PATH

ARCHIVE = Path(__file__).with_suffix(".tar.gz")
FORMAT_FILE = "format.json"
# Commit plans record where results were staged, so build under a neutral path.
BUILD_ROOT = Path("/tmp/artisan-saved-store")


def unpack_saved_store(target: Path) -> Path:
    """Copy the saved store into a directory and return its Delta root."""
    with tarfile.open(ARCHIVE) as archive:
        archive.extractall(target, filter="data")
    return target / "delta"


def read_saved_format() -> dict[str, object]:
    """Return the version and format digest that the saved store was written with."""
    with tarfile.open(ARCHIVE) as archive:
        member = archive.extractfile(FORMAT_FILE)
        assert member is not None
        return json.load(member)


def _write_run(name: str) -> None:
    with create_native_pipeline(
        name=name,
        delta_root=BUILD_ROOT / "delta",
        staging_root=BUILD_ROOT / "staging",
        working_root=BUILD_ROOT / "work",
    ) as manager:
        files = manager.run(DataGenerator, params={"count": 3, "seed": 11})
        metrics = manager.run(
            MetricCalculator,
            inputs={"dataset": files.output("datasets")},
            batch_strategy={"artifacts_per_unit": 1},
        )
        merged = manager.run(
            Merge,
            inputs={
                "files": files.output("datasets"),
                "metrics": metrics.output("metrics"),
            },
        )
        kept = manager.run(Filter, inputs={"passthrough": files.output("datasets")})
    steps = (files, metrics, merged, kept)
    assert {step.status for step in steps} == {StepStatus.SUCCEEDED}


def _stored_text(path: Path) -> str:
    if path.suffix != ".parquet":
        return path.read_text()
    return "\n".join(
        value.decode(errors="replace") if isinstance(value, bytes) else str(value)
        for column in pl.read_parquet(path)
        for value in column
    )


def _require_neutral_content(root: Path) -> None:
    """Refuse to save anything that identifies the machine or its user."""
    names = (str(Path.home()), str(Path.cwd()), getpass.getuser(), socket.gethostname())
    private = re.compile("|".join(rf"(?<!\w){re.escape(name)}(?!\w)" for name in names))
    for path in sorted(item for item in root.rglob("*") if item.is_file()):
        found = private.search(_stored_text(path))
        if found is not None:
            msg = f"{path.relative_to(root)} contains {found.group(0)!r}"
            raise ValueError(msg)


def _anonymous(member: tarfile.TarInfo) -> tarfile.TarInfo:
    member.uid = member.gid = member.mtime = 0
    member.uname = member.gname = ""
    return member


def main() -> None:
    """Save the same two runs, the second of which reuses the first one's results."""
    current = {"version": STORE_VERSION, "digest": STORE_FORMAT_DIGEST}
    if ARCHIVE.exists():
        saved = read_saved_format()
        if saved["version"] == STORE_VERSION and saved != current:
            msg = "The stored format changed, so raise STORE_VERSION first"
            raise SystemExit(msg)
    BUILD_ROOT.mkdir()
    try:
        for name in ("saved", "repeated"):
            _write_run(name)
        # It names this process, which is not part of the store.
        (BUILD_ROOT / "delta" / WRITER_LOCK_PATH).unlink()
        _require_neutral_content(BUILD_ROOT / "delta")
        (BUILD_ROOT / FORMAT_FILE).write_text(json.dumps(current))
        with tarfile.open(ARCHIVE, "w:gz") as archive:
            for name in (FORMAT_FILE, "delta"):
                archive.add(BUILD_ROOT / name, arcname=name, filter=_anonymous)
    finally:
        shutil.rmtree(BUILD_ROOT)


if __name__ == "__main__":
    main()
