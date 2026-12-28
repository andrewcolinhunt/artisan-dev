"""Only code that runs curators, or offers them to users, knows their types."""

from __future__ import annotations

import ast
from collections.abc import Iterator
from pathlib import Path

import artisan

_SOURCE_ROOT = Path(artisan.__file__).parent
_CURATOR_EXECUTION = {
    "execution/assignment.py",
    "execution/curator_unit.py",
    "execution/recording/durable.py",
    "execution/utils.py",
    "operations/base/operation_definition.py",
    "orchestration/engine/source_import.py",
}
_RUNNER_CONTRACT = {"orchestration/runner_api.py"}
_STEP_LAUNCH = {
    "orchestration/engine/pipeline_submission.py",
    "orchestration/pipeline_manager.py",
    "orchestration/replay.py",
}
_PUBLIC_EXPORTS = {
    "schemas/__init__.py",
    "schemas/execution/__init__.py",
    "schemas/specs/__init__.py",
}


def _imported_names(path: Path) -> Iterator[str]:
    for node in ast.walk(ast.parse(path.read_text())):
        if isinstance(node, ast.ImportFrom):
            yield from (f"{node.module}.{alias.name}" for alias in node.names)
        elif isinstance(node, ast.Import):
            yield from (alias.name for alias in node.names)


def test_curator_types_stay_out_of_commit_recovery_and_reading() -> None:
    importers = {
        path.relative_to(_SOURCE_ROOT).as_posix()
        for path in _SOURCE_ROOT.rglob("*.py")
        if any(
            "curator" in name.lower() or name.endswith(".PassthroughResult")
            for name in _imported_names(path)
        )
    }
    operations = {name for name in importers if name.startswith("operations/curator/")}
    assert importers - operations == (
        _CURATOR_EXECUTION | _RUNNER_CONTRACT | _STEP_LAUNCH | _PUBLIC_EXPORTS
    )
