"""A pipeline process that dies just after one selected storage write."""

from __future__ import annotations

import importlib
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any

import polars as pl

from artisan.operations.curator import IngestCSV
from artisan.operations.examples import DataGeneratorWithMetrics
from artisan.orchestration import PipelineManager
from artisan.orchestration.step_future import StepFuture
from artisan.storage.io.retained_commit import RetainedCommitter

INTERRUPTED = 41


def open_pipeline(root: Path, name: str) -> PipelineManager:
    return PipelineManager.create(
        name,
        str(root / "delta"),
        str(root / "staging"),
        working_root=str(root / "working"),
        display=False,
        skip_cache=True,
    )


def submit_source(pipeline: PipelineManager, operation: str, root: Path) -> StepFuture:
    """Submit the step whose equal content is produced by several runs."""
    if operation == "ingest":
        return pipeline.submit(
            IngestCSV, inputs=[str(root / "source.csv")], name="source"
        )
    return pipeline.submit(
        DataGeneratorWithMetrics, params={"count": 2, "seed": 7}, name="source"
    )


def interrupt_pipeline(
    root: Path, operation: str, module: str | None, location: str
) -> tuple[str, str]:
    """Kill a run in its own process and return its run and step identities."""
    (root / "source.csv").write_text("value\n1\n2\n")
    process = subprocess.run(
        [sys.executable, "-m", "fixtures.interrupted_pipeline"],
        input=json.dumps(
            {
                "root": str(root),
                "operation": operation,
                "module": module,
                "location": location,
            }
        ),
        text=True,
        capture_output=True,
        check=False,
        timeout=60,
        env={**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[1])},
    )
    assert process.returncode == INTERRUPTED, process.stderr
    steps = pl.read_delta(str(root / "delta/orchestration/steps"))
    return steps["pipeline_run_id"][0], steps["step_run_id"][0]


def _exit_after_table(module_name: str, table_path: str) -> None:
    module = importlib.import_module(module_name)
    apply = module.apply_table_effect

    def apply_then_exit(plan: Any, table: Any, *args: Any, **kwargs: Any) -> int:
        written = apply(plan, table, *args, **kwargs)
        if table.table_path == table_path:
            os._exit(INTERRUPTED)
        return written

    module.apply_table_effect = apply_then_exit


def _exit_at_boundary(boundary: str) -> None:
    def checkpoint(reached: str, _receipt: Any, _table_path: str | None) -> None:
        if reached == boundary:
            os._exit(INTERRUPTED)

    RetainedCommitter._checkpoint = staticmethod(checkpoint)


def main() -> None:
    request = json.load(sys.stdin)
    root = Path(request["root"])
    if request["module"] is None:
        _exit_at_boundary(request["location"])
    else:
        _exit_after_table(request["module"], request["location"])
    with open_pipeline(root, "interrupted") as pipeline:
        submit_source(pipeline, request["operation"], root).result()
    msg = "Requested interruption was not reached"
    raise RuntimeError(msg)


if __name__ == "__main__":
    main()
