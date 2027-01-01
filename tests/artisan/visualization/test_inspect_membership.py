"""Tests for ``inspect_membership`` across live stores and publication exports."""

from __future__ import annotations

import json
from pathlib import Path

import polars as pl
import pytest
from fixtures.retained_cache_isolation_store import build_cache_isolation_store
from fixtures.retained_inspection import commit_inspection_attempt, inspection_store

from artisan.errors import OutcomeSelectionError
from artisan.schemas import CSVArtifact, MetricArtifact
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.storage import ArtifactStore, export_publication
from artisan.storage.core.accepted_membership import ACCEPTED_MEMBERSHIP_SCHEMA
from artisan.visualization import inspect_membership


def _csv(
    value: int, *, step: int = 0, name: str = "data.csv", meta: dict | None = None
) -> CSVArtifact:
    return CSVArtifact.draft(
        f"value\n{value}\n".encode(), name, step, metadata=meta or {}
    ).finalize()


def _metric(
    values: dict[str, object],
    *,
    step: int = 0,
    name: str = "m.json",
    meta: dict | None = None,
) -> MetricArtifact:
    return MetricArtifact.draft(values, name, step, metadata=meta or {}).finalize()


def test_inspect_membership_live_and_publication_export_parity(tmp_path: Path) -> None:
    delta_root = tmp_path / "delta"
    c1 = _csv(1, name="one.csv", meta={"tag": "alpha"})
    m1 = _metric({"score": 0.75}, step=1, name="one_metrics.json", meta={"tag": "beta"})
    commit_inspection_attempt(
        delta_root, run_id="run-old", number=0, name="gen", outputs={"data": [_csv(9)]}
    )
    step0_id, _ = commit_inspection_attempt(
        delta_root, run_id="run-latest", number=0, name="gen", outputs={"data": [c1]}
    )
    step1_id, _ = commit_inspection_attempt(
        delta_root,
        run_id="run-latest",
        number=1,
        name="score",
        outputs={"metrics": [m1]},
    )

    store = ArtifactStore(str(delta_root))
    publication = export_publication(store, tmp_path / "bundle", redact=())

    expected_cols = list(ACCEPTED_MEMBERSHIP_SCHEMA)
    live_path_df = inspect_membership(delta_root)
    assert dict(live_path_df.schema) == ACCEPTED_MEMBERSHIP_SCHEMA
    assert live_path_df.columns == expected_cols
    assert live_path_df["pipeline_run_id"].unique().to_list() == ["run-latest"]
    assert live_path_df["artifact_id"].to_list() == [c1.artifact_id, m1.artifact_id]
    assert live_path_df["step_run_id"].to_list() == [step0_id, step1_id]

    for source in (
        str(delta_root),
        store,
        publication,
        publication.directory,
        str(publication.directory),
        f"file://{publication.directory}",
        publication.open_store(),
    ):
        df = inspect_membership(source)
        assert df.equals(live_path_df)

    # Filter combinations
    filtered = inspect_membership(
        publication.directory,
        pipeline_run_id="run-latest",
        step_name="score",
        step_number=1,
        role="metrics",
        artifact_type="metric",
    )
    assert filtered["artifact_id"].to_list() == [m1.artifact_id]

    # include_metadata=True on both live store and PublicationExport
    live_meta = inspect_membership(delta_root, include_metadata=True)
    pub_meta = inspect_membership(publication, include_metadata=True)
    assert live_meta.schema["metadata"] == pl.String
    assert live_meta.equals(pub_meta)
    meta_by_id = dict(zip(live_meta["artifact_id"], live_meta["metadata"], strict=True))
    assert json.loads(meta_by_id[c1.artifact_id]) == {"tag": "alpha"}
    assert json.loads(meta_by_id[m1.artifact_id]) == {"tag": "beta"}

    # Empty result preserves schema including metadata column
    empty_meta = inspect_membership(
        publication, pipeline_run_id="missing-run", include_metadata=True
    )
    assert empty_meta.is_empty()
    assert empty_meta.columns == [*expected_cols, "metadata"]
    assert empty_meta.schema["metadata"] == pl.String


def test_inspect_membership_preserves_shifted_step_vs_origin_step(
    tmp_path: Path,
) -> None:
    store = build_cache_isolation_store(tmp_path)
    df = inspect_membership(
        store.root, pipeline_run_id=store.current_run, artifact_type="metric"
    )
    assert df.height == 1
    row = df.row(0, named=True)
    assert row["step_number"] == 5
    assert row["origin_step_number"] == 1


def test_inspect_membership_step_run_id_resolves_historical_live_and_rejects_historical_publication(
    tmp_path: Path,
) -> None:
    delta_root = tmp_path / "delta"
    old_csv = _csv(1, name="old.csv", meta={"gen": 1})
    new_csv = _csv(2, name="new.csv", meta={"gen": 2})
    old_attempt, _ = commit_inspection_attempt(
        delta_root, run_id="run-1", number=0, name="gen", outputs={"data": [old_csv]}
    )
    new_attempt, _ = commit_inspection_attempt(
        delta_root, run_id="run-1", number=0, name="gen", outputs={"data": [new_csv]}
    )

    # Live store resolves overwritten historical attempt with or without pipeline_run_id
    hist = inspect_membership(
        delta_root, step_run_id=old_attempt, include_metadata=True
    )
    assert hist["artifact_id"].to_list() == [old_csv.artifact_id]
    assert hist["step_run_id"].to_list() == [old_attempt]
    assert json.loads(hist["metadata"][0]) == {"gen": 1}

    curr = inspect_membership(delta_root, step_run_id=new_attempt)
    assert curr["artifact_id"].to_list() == [new_csv.artifact_id]

    # PublicationExport resolves current attempt and rejects historical/unknown attempts
    publication = export_publication(
        ArtifactStore(str(delta_root)), tmp_path / "bundle", redact=()
    )
    pub_curr = inspect_membership(
        publication, step_run_id=new_attempt, include_metadata=True
    )
    assert pub_curr["artifact_id"].to_list() == [new_csv.artifact_id]
    assert json.loads(pub_curr["metadata"][0]) == {"gen": 2}

    with pytest.raises(OutcomeSelectionError, match="Historical step attempt"):
        inspect_membership(publication, step_run_id=old_attempt)
    with pytest.raises(OutcomeSelectionError, match="step_run_id"):
        inspect_membership(publication, step_run_id="a" * 32)
    with pytest.raises(OutcomeSelectionError, match="step_run_id"):
        inspect_membership(delta_root, step_run_id="a" * 32)


def test_inspect_membership_validation_errors(tmp_path: Path) -> None:
    delta_root = tmp_path / "delta"
    inspection_store(delta_root)
    store = ArtifactStore(str(delta_root))

    with pytest.raises(ValueError, match="cannot be combined"):
        inspect_membership(store, storage=StorageConfig())
    with pytest.raises(ValueError, match="cannot be combined"):
        inspect_membership(store, files_root=str(tmp_path / "files"))
    with pytest.raises(ValueError, match="Remote pipeline store"):
        inspect_membership("s3://bucket/delta")
    with pytest.raises(ValueError, match="all_steps=True"):
        inspect_membership(delta_root, all_steps=True, step_number=0)
    with pytest.raises(ValueError, match="all_steps=True"):
        inspect_membership(delta_root, all_steps=True, step_run_id="a" * 32)
    with pytest.raises(ValueError, match="all_steps=True"):
        inspect_membership(delta_root, step_name="gen", all_steps=True, step_number=0)


def test_inspect_membership_repeated_step_name_defaults_to_highest_and_no_fallback(
    tmp_path: Path,
) -> None:
    delta_root = tmp_path / "delta"
    c1 = _csv(1, step=1, name="step1.csv")
    c2 = _csv(2, step=2, name="step2.csv")

    # Run 1: step 1 succeeded, step 2 succeeded with same step_name
    commit_inspection_attempt(
        delta_root, run_id="run-ok", number=1, name="transform", outputs={"data": [c1]}
    )
    commit_inspection_attempt(
        delta_root, run_id="run-ok", number=2, name="transform", outputs={"data": [c2]}
    )
    # Run 2: step 1 succeeded, step 2 FAILED with same step_name (must not fall back!)
    commit_inspection_attempt(
        delta_root,
        run_id="run-fail-retry",
        number=1,
        name="transform",
        outputs={"data": [c1]},
    )
    commit_inspection_attempt(
        delta_root,
        run_id="run-fail-retry",
        number=2,
        name="transform",
        status="failed",
        error="retry boom",
    )

    store = ArtifactStore(str(delta_root))
    publication = export_publication(store, tmp_path / "bundle", redact=())

    for source in (delta_root, store, publication):
        latest_only = inspect_membership(
            source, pipeline_run_id="run-ok", step_name="transform"
        )
        assert latest_only["step_number"].to_list() == [2]
        assert latest_only["artifact_id"].to_list() == [c2.artifact_id]

        all_matching = inspect_membership(
            source, pipeline_run_id="run-ok", step_name="transform", all_steps=True
        )
        assert all_matching["step_number"].to_list() == [1, 2]
        assert all_matching["artifact_id"].to_list() == [c1.artifact_id, c2.artifact_id]

        failed_retry = inspect_membership(
            source,
            pipeline_run_id="run-fail-retry",
            step_name="transform",
            include_metadata=True,
        )
        assert failed_retry.is_empty()
        assert failed_retry.columns == [*list(ACCEPTED_MEMBERSHIP_SCHEMA), "metadata"]

        failed_retry_all = inspect_membership(
            source,
            pipeline_run_id="run-fail-retry",
            step_name="transform",
            all_steps=True,
        )
        assert failed_retry_all["step_number"].to_list() == [1]
        assert failed_retry_all["artifact_id"].to_list() == [c1.artifact_id]
