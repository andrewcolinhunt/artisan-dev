"""A pipeline process that dies just after one selected storage write."""

from __future__ import annotations

import importlib
import json
import os
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import polars as pl

from artisan.operations.curator import (
    ConsolidateAppendables,
    Filter,
    IngestCSV,
    Merge,
)
from artisan.operations.examples import (
    AppendableGenerator,
    DataGeneratorWithMetrics,
    DataTransformer,
)
from artisan.orchestration import PipelineManager
from artisan.orchestration.engine.retained_step_results import RetainedStepResults
from artisan.orchestration.runners import LocalRunner
from artisan.orchestration.runners.assignment import AssignmentHandle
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
    if operation == "consolidate":
        params = {"count": 4, "num_files": 2, "seed": 7}
        return pipeline.submit(AppendableGenerator, params=params, name="source")
    return pipeline.submit(
        DataGeneratorWithMetrics, params={"count": 2, "seed": 7}, name="source"
    )


def submit_merge(
    pipeline: PipelineManager, source: StepFuture, role: str
) -> StepFuture:
    """Submit a merge that supplies every artifact of the source twice."""
    inputs = {name: source.output(role) for name in ("left", "right")}
    return pipeline.submit(Merge, inputs=inputs, name="selected")


def submit_filter(pipeline: PipelineManager, source: StepFuture) -> StepFuture:
    """Submit a filter that finds a metric for every dataset and keeps all of them."""
    criterion = {"metric": "mean_score", "operator": "gt", "value": 0.0}
    return pipeline.submit(
        Filter,
        inputs={"passthrough": source.output("datasets")},
        params={"criteria": [criterion]},
        name="selected",
    )


def submit_consolidation(pipeline: PipelineManager, source: StepFuture) -> StepFuture:
    """Submit a curator that writes one file with the records of all others."""
    return pipeline.submit(
        ConsolidateAppendables,
        inputs={"records": source.output("records")},
        name="selected",
    )


def submit_group(pipeline: PipelineManager, source: StepFuture) -> StepFuture:
    """Submit two units whose worker returns only when both can commit together."""
    launch = LocalRunner.launch

    def launch_and_wait(*args: Any, **kwargs: Any) -> tuple[AssignmentHandle, ...]:
        handles = launch(*args, **kwargs)
        while not all(handle.done() for handle in handles):
            time.sleep(0.01)
        return handles

    LocalRunner.launch = launch_and_wait
    try:
        step = pipeline.submit(
            DataTransformer,
            inputs={"dataset": source.output("datasets")},
            batch_strategy={"artifacts_per_unit": 1, "units_per_worker": 2},
            name="group",
        )
        while len(step.dispatched_attempts()) < 2 and not step.done:
            time.sleep(0.01)
    finally:
        LocalRunner.launch = launch
    return step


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
    steps = pl.read_delta(str(root / "delta/orchestration/steps")).filter(
        pl.col("step_name")
        == ("source" if operation in {"generate", "ingest"} else "selected")
    )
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


def _exit_at_boundary(location: str) -> None:
    def checkpoint(reached: str, _receipt: Any, table_path: str | None) -> None:
        if location in (reached, table_path):
            os._exit(INTERRUPTED)

    def step_checkpoint(_results: RetainedStepResults, reached: str) -> None:
        if location == f"step_{reached}":
            os._exit(INTERRUPTED)

    RetainedCommitter._checkpoint = staticmethod(checkpoint)
    RetainedStepResults._checkpoint = step_checkpoint


def main() -> None:
    request = json.load(sys.stdin)
    root = Path(request["root"])
    with open_pipeline(root, "interrupted") as pipeline:
        if request["operation"] not in {"generate", "ingest"}:
            source = submit_source(pipeline, request["operation"], root)
            source.result()
        if request["module"] is None:
            _exit_at_boundary(request["location"])
        else:
            _exit_after_table(request["module"], request["location"])
        if request["operation"] == "merge":
            submit_merge(pipeline, source, "datasets").result()
        elif request["operation"] == "filter":
            submit_filter(pipeline, source).result()
        elif request["operation"] == "consolidate":
            submit_consolidation(pipeline, source).result()
        else:
            submit_source(pipeline, request["operation"], root).result()
    msg = "Requested interruption was not reached"
    raise RuntimeError(msg)


if __name__ == "__main__":
    main()
