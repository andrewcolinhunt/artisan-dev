"""A run killed during a commit stays usable after its content is produced again."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest
from fixtures.interrupted_pipeline import (
    interrupt_pipeline,
    open_pipeline,
    submit_consolidation,
    submit_filter,
    submit_merge,
    submit_source,
)
from fixtures.pipeline_store import pipeline_store
from fixtures.store_sequence import assert_sequence_extends, read_store_sequence
from fsspec.implementations.local import LocalFileSystem

from artisan.inspection.artifact_detail import inspect_artifact_payload
from artisan.orchestration import (
    PipelineManager,
    StepStatus,
    abandon_unfinished_step,
)
from artisan.orchestration.engine.current_outputs import read_current_step_outputs
from artisan.schemas.orchestration.step_result import StepResult
from artisan.storage.core.artifact_store import ArtifactStore
from artisan.storage.core.projection_schemas import PROJECTION_TABLES
from artisan.storage.core.retained_reader import AcceptedArtifact
from artisan.storage.io.repair import repair_store
from artisan.storage.io.repair_report import RepairItem, RepairReport
from artisan.visualization import (
    OutcomeSelection,
    inspect_metrics,
    read_metric_observations,
    read_metric_schema,
)

pytestmark = pytest.mark.integration

_REGISTRATION = "artisan.storage.io.input_registration"


def _repair(root: Path) -> RepairReport:
    return repair_store(
        delta_root=str(root / "delta"),
        staging_root=str(root / "staging"),
        fs=LocalFileSystem(),
        apply=True,
    )


def _run_with_curator(pipeline: PipelineManager, operation: str, root: Path) -> None:
    source = submit_source(pipeline, operation, root)
    role = {"ingest": "csv", "consolidate": "records"}.get(operation, "datasets")
    if operation == "filter":
        selected, output = submit_filter(pipeline, source).result(), "passthrough"
    elif operation == "consolidate":
        selected, output = submit_consolidation(pipeline, source).result(), "records"
    else:
        selected, output = submit_merge(pipeline, source, role).result(), "merged"
    assert selected.status is StepStatus.SUCCEEDED, selected.error
    supplied, returned = (
        [item.artifact.artifact_id for item in _outputs(pipeline, step, name)]
        for step, name in ((source.result(), role), (selected, output))
    )
    assert supplied
    repeats = 1 if operation in {"filter", "consolidate"} else 2
    assert returned == supplied * repeats


def _outputs(
    pipeline: PipelineManager, step: StepResult, role: str
) -> tuple[AcceptedArtifact, ...]:
    outputs = read_current_step_outputs(pipeline_store(pipeline), step.step_run_id)
    return next(group.occurrences for group in outputs if group.role == role)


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
    ("operation", "location"),
    [
        ("generate", "planned"),
        ("generate", "artifacts/csvs"),
        ("generate", "artifacts/index"),
        ("generate", "provenance/retained_relations"),
        ("generate", "complete"),
        *(
            (operation, location)
            for operation in ("merge", "filter", "ingest", "consolidate")
            for location in (
                "claimed",
                "plan",
                "planned",
                *(table.table_path for table in PROJECTION_TABLES),
                "complete",
                "cleanup",
                "step_plan",
                "step_planned",
                "step_terminal",
                "step_complete",
            )
        ),
        ("ingest", "artifacts/csvs"),
        *(
            (operation, f"artifacts/{table}")
            for operation in ("ingest", "consolidate")
            for table in ("index", "locations")
            if (operation, table) != ("ingest", "locations")
        ),
    ],
)
def test_run_killed_during_commit_recovers_after_a_rerun(
    tmp_path: Path, operation: str, location: str
) -> None:
    run_id, step_run_id = interrupt_pipeline(tmp_path, operation, None, location)
    delta_root, staging_root = str(tmp_path / "delta"), str(tmp_path / "staging")
    interrupted = read_store_sequence(delta_root)
    _read_stored_records(tmp_path)

    with open_pipeline(tmp_path, "rerun") as pipeline:
        _run_with_curator(pipeline, operation, tmp_path)
        rerun_id = pipeline.config.pipeline_run_id
    if operation not in {"ingest", "consolidate"}:
        _read_generated_outputs(delta_root, rerun_id)
    rerun = read_store_sequence(delta_root)
    assert_sequence_extends(interrupted, rerun)

    assert not _corrupt_items(_repair(tmp_path))
    assert_sequence_extends(rerun, read_store_sequence(delta_root))
    _read_stored_records(tmp_path)
    content = "appendables" if operation == "consolidate" else "csvs"
    for table in (f"artifacts/{content}", "artifacts/index"):
        ids = pl.read_delta(f"{delta_root}/{table}")["artifact_id"]
        assert ids.is_unique().all()
    if not _finished(delta_root, step_run_id):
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
        _run_with_curator(pipeline, operation, tmp_path)
    assert not _corrupt_items(_repair(tmp_path))


def test_run_killed_during_registration_needs_repair_before_a_rerun(
    tmp_path: Path,
) -> None:
    interrupt_pipeline(tmp_path, "ingest", _REGISTRATION, "artifacts/file_refs")

    with open_pipeline(tmp_path, "blocked") as pipeline:
        blocked = submit_source(pipeline, "ingest", tmp_path).result()
    assert blocked.status is StepStatus.FAILED
    assert "overlaps an incomplete" in (blocked.error or "")

    assert not _corrupt_items(_repair(tmp_path))
    with open_pipeline(tmp_path, "rerun") as pipeline:
        _run_with_curator(pipeline, "ingest", tmp_path)


def _read_stored_records(root: Path) -> None:
    """Load every visible record, which checks a file that holds it."""
    store = ArtifactStore(str(root / "delta"), files_root=str(root / "files"))
    ids = sorted(store.provenance.load_artifact_ids_by_type("appendable"))
    records = store.get_artifacts_by_type(ids, "appendable")
    assert len(records) == len(ids)


def _finished(delta_root: str, step_run_id: str) -> bool:
    """Return whether repair completed the step from its recorded result."""
    steps = pl.read_delta(f"{delta_root}/orchestration/steps")
    states = steps.filter(pl.col("step_run_id") == step_run_id)["status"]
    return StepStatus.SUCCEEDED.value in states


def _corrupt_items(report: RepairReport) -> list[RepairItem]:
    return [item for item in report.items if item.classification == "corrupt"]
