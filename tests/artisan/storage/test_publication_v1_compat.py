"""Compatibility tests for schema_version=1 and schema_version=2 PublicationExports."""

from __future__ import annotations

import json
import tarfile
from pathlib import Path

import pytest

from artisan.errors import IncompatibleStoreError
from artisan.operations.examples import DataGenerator, MetricCalculator
from artisan.orchestration import PipelineManager, list_runs, run_status
from artisan.provenance import AnchorSpec, project_lineage
from artisan.storage import (
    ArtifactStore,
    PublicationExport,
    export_publication,
    is_publication_export,
)
from artisan.storage.core.artifact_query import query_artifacts
from artisan.visualization import inspect_metrics

_V1_FIXTURE = Path(__file__).resolve().parents[2] / "fixtures" / "publication_v1.tar.gz"


def test_publication_v1_fixture_opens_and_inspects_cleanly(tmp_path: Path) -> None:
    export_dir = tmp_path / "pub_v1"
    export_dir.mkdir()
    with tarfile.open(_V1_FIXTURE, "r:gz") as archive:
        archive.extractall(export_dir, filter="data")

    assert is_publication_export(export_dir)
    manifest_file = export_dir / "inspection.json"
    assert manifest_file.is_file()
    assert json.loads(manifest_file.read_text(encoding="utf-8"))["schema_version"] == 1

    publication = PublicationExport(export_dir)
    metadata = publication.metadata()
    assert metadata.schema_version == 1

    runs = list_runs(publication)
    assert runs.height >= 1
    run_id = runs["pipeline_run_id"][0]
    status = run_status(publication, pipeline_run_id=run_id)
    assert len(status.steps) >= 1

    store = publication.open_store()
    index = publication.artifact_index()
    assert index.height == 4

    edges = store.provenance.load_edges_df(0, 10)
    assert "source_artifact_id" in edges.columns
    assert "target_artifact_id" in edges.columns

    with publication.artifacts() as artifacts:
        assert set(artifacts) == set(index["artifact_id"].to_list())

    for artifact_id in index["artifact_id"].to_list():
        artifact = store.get_artifact(artifact_id)
        assert artifact is not None
        assert artifact.artifact_id == artifact_id

    projected = project_lineage(
        store, anchor=AnchorSpec(pipeline_run_id=run_id, step_number=0)
    )
    assert projected.height >= 1

    # Read-only publication bundles refuse live-store mutation/inspection openers.
    with pytest.raises(IncompatibleStoreError):
        inspect_metrics(str(export_dir))


def test_publication_v2_export_and_reopen_roundtrip(tmp_path: Path) -> None:
    delta_root = tmp_path / "delta"
    staging_root = tmp_path / "staging"
    working_root = tmp_path / "working"

    pipeline = PipelineManager.create(
        "pub_v2_roundtrip",
        str(delta_root),
        str(staging_root),
        working_root=str(working_root),
        display=False,
    )
    gen = pipeline.submit(DataGenerator, params={"count": 2, "seed": 11}, name="gen")
    metrics = pipeline.submit(
        MetricCalculator, inputs={"dataset": gen.output("datasets")}, name="score"
    )
    assert gen.result().succeeded_count == 1
    assert metrics.result().succeeded_count == 1
    run_id = pipeline.config.pipeline_run_id
    pipeline.finalize()

    live_store = ArtifactStore(str(delta_root))
    dest = tmp_path / "export_v2"
    export_publication(live_store, dest, redact=())

    assert is_publication_export(dest)
    manifest_file = dest / "inspection.json"
    assert manifest_file.is_file()
    assert json.loads(manifest_file.read_text(encoding="utf-8"))["schema_version"] == 2

    reopened = PublicationExport(dest)
    assert reopened.metadata().schema_version == 2

    assert list_runs(reopened).equals(list_runs(str(delta_root)))
    assert len(run_status(reopened, pipeline_run_id=run_id).steps) == 2

    live_refs = query_artifacts(str(delta_root))
    assert len(live_refs) == 4

    pub_store = reopened.open_store()
    for ref in live_refs:
        artifact = pub_store.get_artifact(ref.artifact_id)
        assert artifact is not None
        assert artifact.artifact_type == ref.artifact_type
    assert pub_store.provenance.load_edges_df(0, 10).height >= 2
    projected = project_lineage(
        pub_store, anchor=AnchorSpec(pipeline_run_id=run_id, step_number=1)
    )
    assert projected.height == 2
    with pytest.raises(IncompatibleStoreError):
        inspect_metrics(str(dest))
