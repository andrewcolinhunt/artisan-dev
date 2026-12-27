"""A store saved by the current format version opens and accepts new work."""

from __future__ import annotations

from pathlib import Path

import pytest
from fixtures.saved_store import read_saved_format, unpack_saved_store
from fsspec.implementations.local import LocalFileSystem

from artisan.operations.curator import Merge
from artisan.operations.examples import MetricCalculator
from artisan.orchestration import PipelineManager, list_runs
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.storage.core.artifact_store import ArtifactStore
from artisan.storage.core.store_format import STORE_FORMAT_DIGEST, STORE_VERSION
from artisan.storage.io.repair import repair_store
from artisan.storage.io.retained_store import open_configured_store
from integration.conftest import _SerialNativePipelineRunner, create_native_pipeline

pytestmark = pytest.mark.integration


@pytest.fixture
def saved_store(tmp_path: Path) -> Path:
    return unpack_saved_store(tmp_path / "elsewhere")


def test_saved_store_describes_the_current_format() -> None:
    assert read_saved_format() == {
        "version": STORE_VERSION,
        "digest": STORE_FORMAT_DIGEST,
    }, "Raise STORE_VERSION, then rebuild the saved store with fixtures.saved_store."


def test_saved_store_is_readable(saved_store: Path) -> None:
    runs = list_runs(str(saved_store))
    assert runs["last_status"].to_list() == ["succeeded", "succeeded"]

    store = ArtifactStore(str(saved_store))
    files, metrics = (
        store.provenance.load_artifact_ids_by_type(kind) for kind in ("csv", "metric")
    )
    assert len(files) == len(metrics) == 3
    assert all(store.get_artifact(item) is not None for item in [*files, *metrics])
    parents = [store.provenance.get_ancestor_ids(metric) for metric in metrics]
    assert sorted(parents) == sorted([item] for item in files)


def test_saved_store_passes_repair_and_extends(
    saved_store: Path, tmp_path: Path
) -> None:
    delta, staging = str(saved_store), str(tmp_path / "staging")
    report = repair_store(
        delta_root=delta, staging_root=staging, fs=LocalFileSystem(), apply=True
    )
    assert not report.unresolved

    (run,) = [
        run
        for run in list_runs(delta)["pipeline_run_id"].to_list()
        if run.startswith("saved")
    ]
    with PipelineManager.resume(
        pipeline_run_id=run,
        delta_root=delta,
        staging_root=staging,
        default_step_runner=_SerialNativePipelineRunner(open_configured_store(delta)),
    ) as manager:
        assert manager.get_step(2).status == StepStatus.SUCCEEDED

    with create_native_pipeline(
        name="extended",
        delta_root=delta,
        staging_root=staging,
        working_root=tmp_path / "work",
    ) as manager:
        files = manager.get_step(0, pipeline_run_id=run).output("datasets")
        measured = manager.run(
            MetricCalculator, inputs={"dataset": files}, skip_cache=True
        )
        merged = manager.run(
            Merge, inputs={"old": files, "new": measured.output("metrics")}
        )
    assert measured.status == merged.status == StepStatus.SUCCEEDED
