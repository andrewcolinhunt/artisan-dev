"""A run killed during a commit stays usable after its content is produced again."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path

import polars as pl
import pytest
from fixtures.interrupted_pipeline import INTERRUPTED, open_pipeline, submit_source
from fsspec.implementations.local import LocalFileSystem

from artisan.inspection.artifact_detail import inspect_artifact_payload
from artisan.operations.curator import Merge
from artisan.orchestration import (
    PipelineManager,
    StepStatus,
    abandon_unfinished_step,
)
from artisan.storage.io.repair import repair_store
from artisan.storage.io.repair_report import RepairItem, RepairReport
from artisan.visualization import (
    OutcomeSelection,
    inspect_metrics,
    read_metric_observations,
    read_metric_schema,
)

pytestmark = pytest.mark.integration

_CREATOR = "artisan.storage.io.retained_commit"
_CURATOR = "artisan.orchestration.engine.retained_curator"
_REGISTRATION = "artisan.storage.io.input_registration"


def _interrupt(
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


def _repair(root: Path) -> RepairReport:
    return repair_store(
        delta_root=str(root / "delta"),
        staging_root=str(root / "staging"),
        fs=LocalFileSystem(),
        apply=True,
    )


def _run_with_merge(pipeline: PipelineManager, operation: str, root: Path) -> None:
    source = submit_source(pipeline, operation, root)
    role = "datasets" if operation == "generate" else "csv"
    inputs = {name: source.output(role) for name in ("left", "right")}
    merged = pipeline.submit(Merge, inputs=inputs, name="merged").result()
    assert merged.status is StepStatus.SUCCEEDED, merged.error


def _read_generated_outputs(delta_root: str, run_id: str) -> None:
    """Exercise the readers that select one physical row for each artifact."""
    schema = read_metric_schema(delta_root, run_id, step_name="source", role="metrics")
    assert schema.observation_count == 2
    observations = read_metric_observations(
        delta_root,
        OutcomeSelection(pipeline_run_id=run_id, step_name="source", role="metrics"),
        [list(field.path) for field in schema.metric_fields],
    )
    assert observations.population_status == "available"
    assert inspect_metrics(delta_root, pipeline_run_id=run_id).height == 2
    for artifact_id in set(
        pl.read_delta(f"{delta_root}/artifacts/csvs")["artifact_id"]
    ):
        payload = inspect_artifact_payload(root=delta_root, artifact_id=artifact_id)
        assert payload["artifact_type"] == "csv"


@pytest.mark.parametrize(
    ("operation", "module", "location"),
    [
        ("generate", None, "planned"),
        ("generate", _CREATOR, "artifacts/csvs"),
        ("generate", _CREATOR, "artifacts/index"),
        ("generate", _CREATOR, "provenance/retained_relations"),
        ("generate", None, "complete"),
        ("ingest", _CURATOR, "artifacts/csvs"),
        ("ingest", _CURATOR, "artifacts/index"),
    ],
)
def test_run_killed_during_commit_recovers_after_a_rerun(
    tmp_path: Path, operation: str, module: str | None, location: str
) -> None:
    run_id, step_run_id = _interrupt(tmp_path, operation, module, location)
    delta_root, staging_root = str(tmp_path / "delta"), str(tmp_path / "staging")

    with open_pipeline(tmp_path, "rerun") as pipeline:
        _run_with_merge(pipeline, operation, tmp_path)
        rerun_id = pipeline.config.pipeline_run_id
    if operation == "generate":
        _read_generated_outputs(delta_root, rerun_id)

    assert not _corrupt_items(_repair(tmp_path))
    for table in ("artifacts/csvs", "artifacts/index"):
        ids = pl.read_delta(f"{delta_root}/{table}")["artifact_id"]
        assert ids.is_unique().all()
    if operation == "generate":
        abandon_unfinished_step(
            delta_root,
            step_run_id=step_run_id,
            staging_root=staging_root,
            confirmed_terminated=True,
            reason="process was killed",
        )
    with PipelineManager.resume(
        delta_root, staging_root, pipeline_run_id=run_id, display=False
    ) as pipeline:
        _run_with_merge(pipeline, operation, tmp_path)
    assert not _corrupt_items(_repair(tmp_path))


def test_run_killed_during_registration_needs_repair_before_a_rerun(
    tmp_path: Path,
) -> None:
    _interrupt(tmp_path, "ingest", _REGISTRATION, "artifacts/file_refs")

    with open_pipeline(tmp_path, "blocked") as pipeline:
        blocked = submit_source(pipeline, "ingest", tmp_path).result()
    assert blocked.status is StepStatus.FAILED
    assert "overlaps an incomplete" in (blocked.error or "")

    assert not _corrupt_items(_repair(tmp_path))
    with open_pipeline(tmp_path, "rerun") as pipeline:
        _run_with_merge(pipeline, "ingest", tmp_path)


def _corrupt_items(report: RepairReport) -> list[RepairItem]:
    return [item for item in report.items if item.classification == "corrupt"]
