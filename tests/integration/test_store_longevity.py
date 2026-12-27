"""A store stays usable after Delta Lake's 30-day log retention has passed."""

from __future__ import annotations

import os
from datetime import timedelta
from pathlib import Path

import pytest
from deltalake import DeltaTable
from deltalake.exceptions import TableNotFoundError
from fixtures.unmarked_curator import ReadLinks

from artisan.operations.curator import Merge
from artisan.operations.examples import DataGenerator, MetricCalculator
from artisan.orchestration import PipelineManager, list_runs
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.storage.core.artifact_store import ArtifactStore
from artisan.storage.io import delta_files
from artisan.storage.io.retained_store import open_configured_store
from integration.conftest import _SerialNativePipelineRunner, create_native_pipeline

pytestmark = pytest.mark.integration


def _pipeline(root: Path, name: str) -> PipelineManager:
    return create_native_pipeline(
        name=name,
        delta_root=str(root / "delta"),
        staging_root=str(root / "staging"),
        working_root=str(root / "work"),
    )


def _write_old_run(root: Path) -> str:
    """Commit creator and curator steps, one of which records table versions."""
    with _pipeline(root, "old") as manager:
        files = manager.run(DataGenerator, params={"count": 2, "seed": 1})
        manager.run(Merge, inputs={"files": files.output("datasets")})
        manager.run(ReadLinks, inputs={"items": files.output("datasets")})
        return manager.config.pipeline_run_id


def _logs(root: Path) -> list[Path]:
    return sorted((root / "delta").rglob("_delta_log"))


def _write_checkpoints_and_age_the_log(root: Path, age: timedelta) -> None:
    """Reach the state of a busy store that was then left alone.

    Delta Lake writes a checkpoint by itself every 100 commits.
    """
    with _pipeline(root, "busy") as manager:
        files = manager.run(DataGenerator, params={"count": 1, "seed": 2})
        manager.run(MetricCalculator, inputs={"dataset": files.output("datasets")})
    for log in _logs(root):
        DeltaTable(log.parent).create_checkpoint()
        for path in log.iterdir():
            modified = path.stat().st_mtime - age.total_seconds()
            os.utime(path, (modified, modified))


def _start_of_log_deleted(root: Path) -> list[str]:
    return [
        log.parent.name for log in _logs(root) if not (log / f"{0:020d}.json").exists()
    ]


@pytest.mark.parametrize("days", [31, 60])
def test_store_stays_usable_after_the_log_retention_period(
    tmp_path: Path, days: int
) -> None:
    run = _write_old_run(tmp_path)
    _write_checkpoints_and_age_the_log(tmp_path, timedelta(days=days))
    delta = str(tmp_path / "delta")

    assert run in list_runs(delta)["pipeline_run_id"].to_list()
    store = ArtifactStore(delta)
    files = store.provenance.load_artifact_ids_by_type("csv")
    assert all(store.get_artifact(artifact_id).content for artifact_id in files)
    metrics = store.provenance.load_artifact_ids_by_type("metric")

    with _pipeline(tmp_path, "new") as manager:
        merged = manager.get_step(1, pipeline_run_id=run).output("merged")
        measured = manager.run(MetricCalculator, inputs={"dataset": merged})
        again = manager.run(Merge, inputs={"files": merged})
    assert measured.status == again.status == StepStatus.SUCCEEDED
    provenance = ArtifactStore(delta).provenance
    added = set(provenance.load_artifact_ids_by_type("metric")) - set(metrics)
    parents = [provenance.get_ancestor_ids(metric) for metric in added]
    assert len(parents) == 2
    assert all(len(parent) == 1 and parent[0] in files for parent in parents)

    with PipelineManager.resume(
        pipeline_run_id=run,
        delta_root=delta,
        staging_root=str(tmp_path / "staging"),
        default_step_runner=_SerialNativePipelineRunner(open_configured_store(delta)),
    ) as manager:
        assert manager.get_step(1).status == StepStatus.SUCCEEDED
    assert not _start_of_log_deleted(tmp_path)


def test_default_log_cleanup_ends_access_to_a_store_with_table_versions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The aged log above reaches the cleanup that the table property turns off."""
    monkeypatch.setattr(delta_files, "TABLE_CONFIGURATION", {})
    _write_old_run(tmp_path)
    _write_checkpoints_and_age_the_log(tmp_path, timedelta(days=31))
    with (
        pytest.RaisesGroup(TableNotFoundError, TableNotFoundError),
        _pipeline(tmp_path, "new") as manager,
    ):
        manager.run(DataGenerator, params={"count": 1, "seed": 3})
    assert "index" in _start_of_log_deleted(tmp_path)
