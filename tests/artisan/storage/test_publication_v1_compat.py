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
from artisan.visualization import inspect_metrics, inspect_pipeline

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

    # inspect_metrics reads portable publication bundles directly.
    metrics_df = inspect_metrics(export_dir)
    assert metrics_df.equals(inspect_metrics(publication))
    assert metrics_df.equals(inspect_metrics(str(export_dir)))

    # Read-only publication bundles still refuse live-store-only openers.
    with pytest.raises(IncompatibleStoreError):
        inspect_pipeline(str(export_dir))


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
    expected_metrics = inspect_metrics(delta_root, pipeline_run_id=run_id)
    assert inspect_metrics(dest, pipeline_run_id=run_id).equals(expected_metrics)
    assert inspect_metrics(reopened, pipeline_run_id=run_id).equals(expected_metrics)
    assert inspect_metrics(str(dest)).equals(inspect_metrics(str(delta_root)))
    with pytest.raises(IncompatibleStoreError):
        inspect_pipeline(str(dest))


def test_publication_v1_legacy_curator_bundle_decodes_cleanly(tmp_path: Path) -> None:
    """Legacy pre-unified v1 bundles with curator_sources and no store_sequence open cleanly."""
    from datetime import UTC, datetime

    import polars as pl

    from artisan.schemas.enums import TablePath
    from artisan.storage._publication_v1 import (
        V1_ARTIFACT_INDEX_SCHEMA,
        V1_CURATOR_ARTIFACT_EDGES_SCHEMA,
        V1_STEPS_SCHEMA_LEGACY,
        _v1_inspection_digest,
    )
    from artisan.utils.hashing import canonical_json_bytes, compute_stream_digest

    export_dir = tmp_path / "pub_v1_curator"
    export_dir.mkdir()

    def write_table(
        filename: str, table_path: str, frame: pl.DataFrame
    ) -> dict[str, object]:
        path = export_dir / filename
        frame.write_parquet(path)
        with path.open("rb") as stream:
            digest, size = compute_stream_digest(stream)
        return {
            "table_path": table_path,
            "filename": filename,
            "digest": digest,
            "size_bytes": size,
            "row_count": frame.height,
        }

    src_id = "1" * 32
    tgt_id = "2" * 32
    step_run_id = "a" * 32
    exec_run_id = "b" * 32
    plan_digest = "c" * 32
    adm_digest = "d" * 32
    run_id = "legacy-curator-run"
    now = datetime(2026, 1, 1, tzinfo=UTC)

    index_meta = write_table(
        "artifact-index.parquet",
        TablePath.ARTIFACT_INDEX.value,
        pl.DataFrame(
            [
                {
                    "artifact_id": src_id,
                    "artifact_type": "metric",
                    "origin_step_number": 0,
                    "metadata": "{}",
                },
                {
                    "artifact_id": tgt_id,
                    "artifact_type": "metric",
                    "origin_step_number": 1,
                    "metadata": "{}",
                },
            ],
            schema=V1_ARTIFACT_INDEX_SCHEMA,
        ),
    )
    edges_meta = write_table(
        "curator-artifact-edges.parquet",
        "provenance/artifact_edges",
        pl.DataFrame(
            [
                {
                    "execution_run_id": exec_run_id,
                    "source_artifact_id": src_id,
                    "target_artifact_id": tgt_id,
                    "source_artifact_type": "metric",
                    "target_artifact_type": "metric",
                    "source_role": "source",
                    "target_role": "target",
                    "group_id": None,
                    "step_boundary": True,
                }
            ],
            schema=V1_CURATOR_ARTIFACT_EDGES_SCHEMA,
        ),
    )
    lifecycle_meta = write_table(
        "run-lifecycle.parquet",
        TablePath.STEPS.value,
        pl.DataFrame(
            [
                {
                    "step_run_id": step_run_id,
                    "step_spec_id": "e" * 32,
                    "pipeline_run_id": run_id,
                    "replay_of_execution_run_id": None,
                    "step_number": 0,
                    "step_name": "curator_step",
                    "status": "succeeded",
                    "state_sequence": 0,
                    "disposition": "executed",
                    "cancellation_status": None,
                    "operation_class": "demo.CuratorOp",
                    "params_json": "{}",
                    "input_refs_json": "{}",
                    "compute_backend": "local",
                    "compute_options_json": "{}",
                    "output_roles_json": '["target"]',
                    "output_types_json": '{"target": "metric"}',
                    "total_count": 1,
                    "succeeded_count": 1,
                    "failed_count": 0,
                    "timestamp": now,
                    "duration_seconds": 0.1,
                    "error": None,
                    "metadata": "{}",
                }
            ],
            schema=V1_STEPS_SCHEMA_LEGACY,
        ),
    )

    payload: dict[str, object] = {
        "domain": "artisan.retained-inspection",
        "schema_version": 1,
        "purpose": "sanitized_inspection",
        "sources": [],
        "curator_sources": [
            {
                "step_run_id": step_run_id,
                "execution_run_id": exec_run_id,
                "plan_digest": plan_digest,
                "admission_digest": adm_digest,
                "operation_name": "curator_step",
                "operation_version": "1",
                "definition": None,
                "software_digest": None,
                "inputs": [
                    {
                        "role": "source",
                        "members": [
                            {
                                "artifact_id": src_id,
                                "artifact_type": "metric",
                                "producers": [
                                    {
                                        "step_run_id": step_run_id,
                                        "plan_digest": plan_digest,
                                        "address": {
                                            "invocation_id": step_run_id,
                                            "role": "content",
                                            "index": 0,
                                        },
                                    }
                                ],
                            }
                        ],
                    }
                ],
                "associations": [],
                "view": {},
                "projection": {
                    "domain": "artisan.curator-projection",
                    "occurrences": [
                        {
                            "occurrence": {
                                "address": {
                                    "invocation_id": step_run_id,
                                    "role": "content",
                                    "index": 0,
                                },
                                "artifact_id": tgt_id,
                                "artifact_type": "metric",
                            },
                            "sources": [],
                        }
                    ],
                    "outputs": [
                        {
                            "role": "target",
                            "occurrences": [
                                {
                                    "invocation_id": step_run_id,
                                    "role": "content",
                                    "index": 0,
                                }
                            ],
                        }
                    ],
                    "queries": [],
                    "references": [],
                    "lineage": [],
                },
                "success": True,
                "replay_of_execution_run_id": None,
                "omitted_fields": ["step_record"],
            }
        ],
        "registration_sources": [],
        "artifact_index": index_meta,
        "curator_artifact_edges": edges_meta,
        "runs": {
            "lifecycle": lifecycle_meta,
            "selections": [
                {
                    "step_run_id": step_run_id,
                    "plan_digest": plan_digest,
                    "result": {
                        "step_name": "curator_step",
                        "step_number": 0,
                        "status": "succeeded",
                        "disposition": "executed",
                        "cancellation_status": None,
                        "output_roles": ["target"],
                        "output_types": {"target": "metric"},
                        "total_count": 1,
                        "succeeded_count": 1,
                        "failed_count": 0,
                        "duration_seconds": 0.1,
                        "error": None,
                        "metadata": {},
                        "step_run_id": step_run_id,
                    },
                    "selection": {
                        "kind": "curator",
                        "source_step_run_id": step_run_id,
                        "source_plan_digest": plan_digest,
                        "execution_run_id": exec_run_id,
                    },
                }
            ],
            "failed_sources": [],
            "redactions": [],
        },
        "tables": [],
        "carriers": [],
        "external_bindings": [],
    }
    full = {**payload, "inspection_digest": _v1_inspection_digest(payload)}
    (export_dir / "inspection.json").write_bytes(canonical_json_bytes(full))

    publication = PublicationExport(export_dir)
    assert publication.metadata().schema_version == 1
    assert list_runs(publication)["pipeline_run_id"].to_list() == [run_id]
    status = run_status(publication, pipeline_run_id=run_id)
    assert len(status.steps) == 1
    assert status.steps[0].step_name == "curator_step"
    store = publication.open_store()
    assert store.provenance.load_edges_df(0, 10).height == 1
    with store._read_scope.activate():
        assert store._read_scope.view.accepted_membership_df(pipeline_run_id=run_id)[
            "artifact_id"
        ].to_list() == [tgt_id]
        assert store._read_scope.view.execution_edges().collect().height == 2
