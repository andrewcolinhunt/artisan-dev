"""A pipeline process that dies just after one selected storage write."""

from __future__ import annotations

import importlib
import json
import os
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any

import polars as pl

from artisan.operations.curator import (
    ConsolidateAppendables,
    DeclareLineage,
    Filter,
    IngestCSV,
    IngestPipelineStep,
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
from artisan.schemas.enums import GroupByStrategy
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


def submit_declare_lineage(pipeline: PipelineManager, source: StepFuture) -> StepFuture:
    """Submit a curator that declares explicit edges between existing artifacts."""
    return pipeline.submit(
        DeclareLineage,
        inputs={
            "parents": source.output("datasets"),
            "children": source.output("metrics"),
        },
        params={"pairing": GroupByStrategy.ZIP},
        name="selected",
    )


def submit_ingest_pipeline_step(
    pipeline: PipelineManager, source_delta_root: str, source_run_id: str
) -> StepFuture:
    """Submit a curator that imports accepted outputs from another store."""
    return pipeline.submit(
        IngestPipelineStep,
        params={
            "source_delta_root": source_delta_root,
            "source_run_id": source_run_id,
            "source_step": 0,
        },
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
    root: Path,
    operation: str,
    module: str | None,
    location: str,
    *,
    queued_after: int = 0,
    external_source: tuple[str, str] | None = None,
) -> tuple[str, str]:
    """Kill a run in its own process and return its run and step identities."""
    root.mkdir(parents=True, exist_ok=True)
    (root / "source.csv").write_text("value\n1\n2\n")
    process = subprocess.run(
        [sys.executable, "-m", "fixtures.interrupted_pipeline"],
        input=json.dumps(
            {
                "root": str(root),
                "operation": operation,
                "module": module,
                "location": location,
                "queued_after": queued_after,
                "external_source": list(external_source) if external_source else None,
            }
        ),
        text=True,
        capture_output=True,
        check=False,
        timeout=60,
        env={**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[1])},
    )
    assert process.returncode == INTERRUPTED, process.stderr
    target_name = (
        "source"
        if operation in {"generate", "ingest"}
        else ("group" if operation == "group" else "selected")
    )
    steps = pl.read_delta(str(root / "delta/orchestration/steps")).filter(
        pl.col("step_name") == target_name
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


def _exit_at_boundary(location: str, *, ready: threading.Event | None = None) -> None:
    if location == "before_accept":

        def exit_before_accept(self: Any, receipts: Any, **kwargs: Any) -> Any:
            if ready is not None:
                ready.wait(timeout=30)
            os._exit(INTERRUPTED)

        RetainedCommitter.accept_group = exit_before_accept  # type: ignore[method-assign]
        return

    def checkpoint(reached: str, _receipt: Any, table_path: str | None) -> None:
        if location in (reached, table_path):
            if ready is not None:
                ready.wait(timeout=30)
            os._exit(INTERRUPTED)

    def step_checkpoint(_results: RetainedStepResults, reached: str) -> None:
        if location == f"step_{reached}":
            if ready is not None:
                ready.wait(timeout=30)
            os._exit(INTERRUPTED)

    RetainedCommitter._checkpoint = staticmethod(checkpoint)
    RetainedStepResults._checkpoint = step_checkpoint


def main() -> None:
    request = json.load(sys.stdin)
    root = Path(request["root"])
    operation = request["operation"]
    queued_after = int(request.get("queued_after", 0))
    external_source = request.get("external_source")
    ready = threading.Event()
    if queued_after == 0:
        ready.set()
    with open_pipeline(root, "interrupted") as pipeline:
        source: StepFuture | None = None
        if operation not in {
            "generate",
            "ingest",
            "ingest_pipeline_step",
        }:
            source = submit_source(pipeline, operation, root)
            source.result()
        if request["module"] is None:
            _exit_at_boundary(request["location"], ready=ready)
        else:
            _exit_after_table(request["module"], request["location"])
        if operation == "merge":
            assert source is not None
            selected = submit_merge(pipeline, source, "datasets")
        elif operation == "filter":
            assert source is not None
            selected = submit_filter(pipeline, source)
        elif operation == "consolidate":
            assert source is not None
            selected = submit_consolidation(pipeline, source)
        elif operation == "declare_lineage":
            assert source is not None
            selected = submit_declare_lineage(pipeline, source)
        elif operation == "ingest_pipeline_step":
            assert external_source is not None
            selected = submit_ingest_pipeline_step(
                pipeline, external_source[0], external_source[1]
            )
        elif operation == "group":
            assert source is not None
            selected = submit_group(pipeline, source)
        else:
            selected = submit_source(pipeline, operation, root)
        upstream = selected
        for index in range(queued_after):
            role = "dataset" if index > 0 or operation == "group" else "datasets"
            upstream = pipeline.submit(
                DataTransformer,
                inputs={"dataset": upstream.output(role)},
                params={"seed": 100 + index},
                name=f"queued_{index}",
            )
        ready.set()
        selected.result()
    msg = "Requested interruption was not reached"
    raise RuntimeError(msg)


if __name__ == "__main__":
    main()
