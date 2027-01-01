"""Store-bound curator reads keep their admitted complete-owner visibility."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest
from fixtures.candidate_outputs import prepare_scientific, publish_prepared_step
from fixtures.retained_acceptance import commit_receipt, open_committer
from fixtures.retained_readers import Backend, admit_read_case
from fixtures.retained_results import (
    RetainedCase,
    _derive,
    boundary_artifact,
    retained_case,
)

from artisan.errors import StoreIntegrityError
from artisan.execution.lineage.graph import OccurrenceGraph
from artisan.schemas.artifact.metric import MetricArtifact
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.store_snapshot import StoreSnapshot
from artisan.schemas.specs.output_spec import OutputSpec
from artisan.storage.core.artifact_store import ArtifactStore
from artisan.storage.core.fixed_store_view import FixedStoreView, capture_store_snapshot
from artisan.storage.io.retained_commit import RetainedCommitter


def _store(committer: RetainedCommitter) -> ArtifactStore:
    return ArtifactStore(
        committer.delta_root,
        fs=committer.fs,
        storage_options=committer.storage_options,
        files_root=committer.files_root,
        _view=FixedStoreView(committer, capture_store_snapshot(committer)),
    )


def _measurement_case(field: str, *, hidden: bool = False) -> RetainedCase:
    graph = OccurrenceGraph(boundary_invocation=f"input-{field}")
    artifact = boundary_artifact()
    source = graph.add_input("data", artifact)
    parent = _derive(graph, f"hidden-{field}", artifact, [source]) if hidden else source
    metric = MetricArtifact.draft({field: 1}, f"{field}.json", 7).finalize()
    measured = _derive(graph, f"measure-{field}", metric, [parent])
    projection = graph.project(
        {"data": [source], "metric": [measured]},
        {"data": OutputSpec(), "metric": OutputSpec()},
    )
    return RetainedCase(projection, {source: artifact}, {measured: metric})


def test_curator_associations_include_metrics_of_equal_content_producers(
    raw_backend_fs: Backend,
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    first = _measurement_case("score_a")
    _, receipt = admit_read_case(committer, first, step_run_id="a" * 32)
    commit_receipt(committer, receipt)
    second = _measurement_case("score_b")
    _, receipt = admit_read_case(committer, second, step_run_id="b" * 32)
    commit_receipt(committer, receipt)
    current = _store(committer)
    primary = next(iter(first.boundary.values())).artifact_id
    assert primary == next(iter(second.boundary.values())).artifact_id
    expected = {
        item.artifact_id for case in (first, second) for item in case.artifacts.values()
    }
    direct = current.provenance.get_direct_descendants_map({primary}, "metric")
    assert set(direct[primary]) == expected
    assert (
        set(
            current.provenance.get_direct_descendants(
                primary, target_artifact_type="metric"
            )
        )
        == expected
    )


def test_curator_direct_queries_exclude_collapsed_parent_shortcuts(
    raw_backend_fs: Backend,
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    case = _measurement_case("hidden_score", hidden=True)
    _, receipt = admit_read_case(committer, case, step_run_id="a" * 32)
    commit_receipt(committer, receipt)
    store = _store(committer)
    primary = next(iter(case.boundary.values())).artifact_id
    metric = next(iter(case.artifacts.values())).artifact_id
    assert store.provenance.get_direct_descendants_map({primary}, "metric") == {}
    assert (
        store.provenance.get_direct_descendants(primary, target_artifact_type="metric")
        == []
    )
    assert store.provenance.get_direct_ancestors(metric) == []
    assert store.provenance.get_descendant_ids(primary) == [metric]


def test_curator_view_excludes_later_complete_content(
    raw_backend_fs: Backend, tmp_path: Path
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    empty = capture_store_snapshot(committer)
    case = _measurement_case("first")
    _, receipt = admit_read_case(committer, case, step_run_id="a" * 32)
    commit_receipt(committer, receipt)
    populated = capture_store_snapshot(committer)
    assert empty != populated
    assert (
        FixedStoreView(committer, empty)
        .scan(TablePath.ARTIFACT_INDEX)
        .collect()
        .is_empty()
    )
    first_metric_id = next(iter(case.artifacts.values())).artifact_id
    assert first_metric_id is not None
    assert (
        first_metric_id
        in FixedStoreView(committer, populated)
        .scan(TablePath.ARTIFACT_INDEX)
        .collect()["artifact_id"]
        .to_list()
    )
    reopened = StoreSnapshot.model_validate_json(populated.model_dump_json())
    assert reopened == populated

    later = retained_case(tmp_path / "later", kind="file")
    _, second = admit_read_case(committer, later, step_run_id="b" * 32)
    commit_receipt(committer, second)
    frozen_ids = (
        FixedStoreView(committer, reopened)
        .scan(TablePath.ARTIFACT_INDEX)
        .select("artifact_id")
        .collect()["artifact_id"]
        .to_list()
    )
    assert first_metric_id in frozen_ids
    later_ids = {item.artifact_id for item in later.artifacts.values()}
    assert not (later_ids & set(frozen_ids))
    assert FixedStoreView(committer, capture_store_snapshot(committer)).scan(
        TablePath.ARTIFACT_INDEX
    ).collect().height > len(frozen_ids)


def test_curator_view_hides_uncommitted_phase2_rows_and_rejects_bad_schema(
    raw_backend_fs: Backend,
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    # Write a stray Phase-2 artifact_index row without a settled unit in orchestration/units.
    stray = pl.DataFrame(
        [
            {
                "artifact_id": "f" * 32,
                "artifact_type": "csv",
                "origin_step_number": 1,
                "metadata": None,
            }
        ],
        schema={
            "artifact_id": pl.String,
            "artifact_type": pl.String,
            "origin_step_number": pl.Int32,
            "metadata": pl.String,
        },
    )
    committer.append_dataframe(
        TablePath.ARTIFACT_INDEX.value, stray, dict(stray.schema)
    )
    view = FixedStoreView(committer, capture_store_snapshot(committer))
    assert view.scan(TablePath.ARTIFACT_INDEX).collect().is_empty()

    # Unexpected physical schema in a pinned table raises StoreIntegrityError.
    path = f"{committer.delta_root}/{TablePath.UNITS.value}"
    pl.DataFrame(schema={"wrong": pl.String}).write_delta(
        path,
        mode="overwrite",
        delta_write_options={"schema_mode": "overwrite"},
        storage_options=storage.delta_storage_options(),
    )
    committer.invalidate_handles()
    bad_view = FixedStoreView(committer, capture_store_snapshot(committer))
    with pytest.raises(StoreIntegrityError, match="unexpected schema"):
        bad_view.scan_raw(TablePath.UNITS).collect()


def test_curator_step_names_keep_captured_absence(
    raw_backend_fs: Backend, tmp_path: Path
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    fs.rm(f"{committer.delta_root}/{TablePath.STEPS.value}", recursive=True)
    committer.invalidate_handles()
    before = capture_store_snapshot(committer)
    assert before.table(TablePath.STEPS.value) is None
    committer.initialize()

    results, admitted, receipts = prepare_scientific(
        committer, retained_case(tmp_path, kind="alias")
    )
    commit_receipt(committer, receipts[0])
    publish_prepared_step(results, admitted)
    after = capture_store_snapshot(committer)

    assert FixedStoreView(committer, before).step_names(None) == {}
    assert FixedStoreView(committer, after).step_names(None) == {7: "produce"}
