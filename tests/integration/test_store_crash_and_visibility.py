"""Integration tests for flat-store crash recovery, visibility, GC, and compaction."""

from __future__ import annotations

import shutil
from contextlib import closing
from pathlib import Path

import polars as pl
import pytest
from deltalake import DeltaTable
from fixtures.interrupted_pipeline import (
    interrupt_pipeline,
    open_pipeline,
    submit_source,
)
from fsspec.implementations.local import LocalFileSystem

from artisan.operations.curator import IngestCSV
from artisan.operations.examples import (
    DataGenerator,
    DataGeneratorWithMetrics,
    MetricCalculator,
)
from artisan.orchestration import (
    PipelineManager,
    StepStatus,
    abandon_unfinished_step,
    replay_execution,
)
from artisan.provenance import AnchorSpec, project_lineage
from artisan.schemas.artifact.csv import CSVArtifact
from artisan.schemas.enums import FailurePolicy, TablePath
from artisan.schemas.provenance.occurrence import OccurrenceAddress
from artisan.schemas.provenance.projection import (
    BoundaryInputAttribution,
    BoundaryProjection,
    FrozenAssociation,
    FrozenBoundaryContext,
    ProjectedOccurrence,
    RoleOccurrences,
)
from artisan.storage import ArtifactStore
from artisan.storage.core.artifact_query import query_artifacts
from artisan.storage.core.fixed_store_view import FixedStoreView
from artisan.storage.core.provenance_rows import projection_to_frames
from artisan.storage.io.repair import gc_store
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_store import open_configured_store
from artisan.visualization import (
    build_micro_graph,
    inspect_arrays,
    inspect_csv,
    inspect_metrics,
    inspect_step,
)

pytestmark = pytest.mark.integration


def _commit_baseline_step(root: Path) -> tuple[str, str]:
    """Commit one clean DataGeneratorWithMetrics step and return (dataset_id, metric_id)."""
    pipeline = PipelineManager.create(
        "baseline",
        str(root / "delta"),
        str(root / "staging"),
        working_root=str(root / "working"),
        display=False,
    )
    step = pipeline.submit(
        DataGeneratorWithMetrics, params={"count": 1, "seed": 1}, name="baseline"
    )
    assert step.result().status == StepStatus.SUCCEEDED
    pipeline.finalize()

    store = ArtifactStore(str(root / "delta"))
    refs = query_artifacts(str(root / "delta"))
    csv_id = next(r.artifact_id for r in refs if r.artifact_type == "csv")
    metric_id = next(r.artifact_id for r in refs if r.artifact_type == "metric")
    assert store.artifact_exists(csv_id)
    assert store.artifact_exists(metric_id)
    return csv_id, metric_id


def test_crash_after_phase2_unscoped_visibility_matrix_and_gc(tmp_path: Path) -> None:
    """Leftover Phase-2 artifacts are invisible across all unscoped readers and swept by GC."""
    committed_csv, committed_metric = _commit_baseline_step(tmp_path)

    # Crash a second run right after phase2_index writes new artifacts (seed=7).
    _, crashed_step_id = interrupt_pipeline(tmp_path, "generate", None, "phase2_index")

    delta_root = tmp_path / "delta"
    raw_index = pl.read_delta(str(delta_root / "artifacts/index"))
    raw_ids = set(raw_index["artifact_id"].to_list())
    orphan_csvs = [
        row["artifact_id"]
        for row in raw_index.iter_rows(named=True)
        if row["artifact_type"] == "csv" and row["artifact_id"] != committed_csv
    ]
    orphan_metrics = [
        row["artifact_id"]
        for row in raw_index.iter_rows(named=True)
        if row["artifact_type"] == "metric" and row["artifact_id"] != committed_metric
    ]
    assert orphan_csvs, "Expected leftover Phase-2 CSV artifact in raw index"
    assert orphan_metrics, "Expected leftover Phase-2 metric artifact in raw index"
    orphan_csv = orphan_csvs[0]
    orphan_metric = orphan_metrics[0]
    assert orphan_csv in raw_ids
    assert orphan_metric in raw_ids

    # 1. query_artifacts (unscoped)
    unscoped_ids = {r.artifact_id for r in query_artifacts(str(delta_root))}
    assert committed_csv in unscoped_ids
    assert committed_metric in unscoped_ids
    assert orphan_csv not in unscoped_ids
    assert orphan_metric not in unscoped_ids

    # 2. Unscoped inspect_metrics / inspect_step / inspect_csv / inspect_arrays
    metrics_df = inspect_metrics(str(delta_root))
    assert set(metrics_df["artifact_id"].to_list()) == {committed_metric}
    step_df = inspect_step(str(delta_root), 0)
    assert step_df.height == 2
    assert set(step_df["artifact_type"].to_list()) == {"csv", "metric"}
    csv_df = inspect_csv(str(delta_root))
    assert csv_df.height == 10
    assert set(csv_df["_source"].to_list()) == {"dataset_00000"}
    arrays_df = inspect_arrays(str(delta_root))
    assert arrays_df.is_empty()

    # 3. ProvenanceStore unscoped scans
    store = ArtifactStore(str(delta_root))
    assert store.provenance.load_artifact_ids_by_type("csv") == {committed_csv}
    assert store.provenance.load_artifact_ids_by_type("metric") == {committed_metric}
    type_map = store.provenance.load_type_map(None)
    assert committed_csv in type_map
    assert committed_metric in type_map
    assert orphan_csv not in type_map
    assert orphan_metric not in type_map
    step_map = store.provenance.load_step_map(None)
    assert committed_csv in step_map
    assert committed_metric in step_map
    assert orphan_csv not in step_map
    assert orphan_metric not in step_map

    # 4. build_micro_graph (max_step=None and max_step=1)
    for max_step in (None, 1):
        graph = build_micro_graph(str(delta_root), max_step=max_step)
        assert f"art_{committed_csv}" in graph.source
        assert f"art_{orphan_csv}" not in graph.source
        assert f"art_{orphan_metric}" not in graph.source

    # 5. Unscoped project_lineage
    projected_csv = project_lineage(store, anchor=AnchorSpec(artifact_type="csv"))
    assert set(projected_csv["artifact_id"].to_list()) == {committed_csv}
    projected_metric = project_lineage(store, anchor=AnchorSpec(artifact_type="metric"))
    assert set(projected_metric["artifact_id"].to_list()) == {committed_metric}

    # 6. ArtifactStore.artifact_exists and get_artifact
    assert store.artifact_exists(committed_csv) is True
    assert store.get_artifact(committed_csv) is not None
    assert store.artifact_exists(orphan_csv) is False
    assert store.get_artifact(orphan_csv) is None
    assert store.artifact_exists(orphan_metric) is False
    assert store.get_artifact(orphan_metric) is None

    # Remove staging before abandon so abandon does not adopt done.json, then GC.
    shutil.rmtree(tmp_path / "staging", ignore_errors=True)
    (tmp_path / "staging").mkdir()
    abandon_unfinished_step(
        str(delta_root),
        step_run_id=crashed_step_id,
        staging_root=str(tmp_path / "staging"),
        confirmed_terminated=True,
        reason="confirmed terminated for gc verification",
        verify_remote=False,
    )
    report = gc_store(delta_root=str(delta_root), fs=LocalFileSystem())
    assert report.removed_artifact_rows >= 2
    remaining_ids = set(
        pl.read_delta(str(delta_root / "artifacts/index"))["artifact_id"].to_list()
    )
    assert remaining_ids == {committed_csv, committed_metric}


def test_crash_between_content_and_index_heals_on_retry_without_duplicates(
    tmp_path: Path,
) -> None:
    """A crash between artifacts/<type> and artifacts/index heals cleanly on retry."""
    _, crashed_step_id = interrupt_pipeline(
        tmp_path, "generate", None, "artifacts/csvs"
    )
    delta_root = tmp_path / "delta"
    raw_csvs = pl.read_delta(str(delta_root / "artifacts/csvs"))
    assert raw_csvs.height == 2
    assert query_artifacts(str(delta_root)) == []

    shutil.rmtree(tmp_path / "staging", ignore_errors=True)
    (tmp_path / "staging").mkdir()
    abandon_unfinished_step(
        str(delta_root),
        step_run_id=crashed_step_id,
        staging_root=str(tmp_path / "staging"),
        confirmed_terminated=True,
        reason="retry after content-table crash",
        verify_remote=False,
    )

    # Re-run producing identical content; independent per-table dedup heals index.
    pipeline = open_pipeline(tmp_path, "healed")
    step = submit_source(pipeline, "generate", tmp_path)
    assert step.result().status == StepStatus.SUCCEEDED
    pipeline.finalize()

    csvs = pl.read_delta(str(delta_root / "artifacts/csvs"))
    index = pl.read_delta(str(delta_root / "artifacts/index"))
    assert csvs.height == csvs["artifact_id"].n_unique() == 2
    assert index.height == index["artifact_id"].n_unique() == 4
    assert len(query_artifacts(str(delta_root))) == 4


def test_raw_input_crash_and_failed_unit_replay_and_gc_preservation(
    tmp_path: Path,
) -> None:
    """Raw inputs stay invisible until settled; failed unit inputs stay replayable across GC."""
    # Part 1: Crash before IngestCSV settles -> raw FileRef invisible externally.
    _, crashed_ingest_id = interrupt_pipeline(tmp_path, "ingest", None, "phase2_index")
    delta_root = tmp_path / "delta"
    assert query_artifacts(str(delta_root)) == []
    raw_before = set(
        pl.read_delta(str(delta_root / "artifacts/index"))["artifact_id"].to_list()
    )
    assert len(raw_before) >= 1
    store = ArtifactStore(str(delta_root))
    for aid in raw_before:
        assert store.artifact_exists(aid) is False

    shutil.rmtree(tmp_path / "staging", ignore_errors=True)
    (tmp_path / "staging").mkdir()
    abandon_unfinished_step(
        str(delta_root),
        step_run_id=crashed_ingest_id,
        staging_root=str(tmp_path / "staging"),
        confirmed_terminated=True,
        reason="abandon crashed ingest",
        verify_remote=False,
    )

    # Retry IngestCSV -> now visible.
    retry = PipelineManager.create(
        "retry_ingest",
        str(delta_root),
        str(tmp_path / "staging"),
        working_root=str(tmp_path / "working"),
        display=False,
    )
    ingested = retry.submit(
        IngestCSV, inputs=[str(tmp_path / "source.csv")], name="ingest"
    )
    assert ingested.result().status == StepStatus.SUCCEEDED
    retry.finalize()
    visible_after_ingest = {r.artifact_id for r in query_artifacts(str(delta_root))}
    assert len(visible_after_ingest) >= 1

    # Part 2: Run a failing step with a literal raw CSV input (not from any succeeded step).
    raw_literal = CSVArtifact.draft(
        b"score\nnot_a_float\n", "failed_only.csv", 0
    ).finalize()
    assert raw_literal.artifact_id is not None

    fail_pipe = PipelineManager.create(
        "fail_literal",
        str(delta_root),
        str(tmp_path / "staging"),
        working_root=str(tmp_path / "working"),
        failure_policy=FailurePolicy.CONTINUE,
        display=False,
    )
    failed_step = fail_pipe.submit(
        MetricCalculator,
        inputs={"dataset": [raw_literal]},
        name="failing",
    )
    failed_result = failed_step.result()
    assert failed_result.status == StepStatus.FAILED
    fail_pipe.finalize()

    # Failed-unit raw input is excluded from unscoped query_artifacts.
    assert raw_literal.artifact_id not in {
        r.artifact_id for r in query_artifacts(str(delta_root))
    }

    # GC must preserve the failed unit's raw input so replay still works.
    gc_store(delta_root=str(delta_root), fs=LocalFileSystem())
    units_df = pl.read_delta(str(delta_root / "orchestration/units"))
    failed_unit_id = units_df.filter(
        pl.col("step_run_id") == failed_result.step_run_id
    )["unit_id"][0]

    replay = replay_execution(
        failed_unit_id,
        delta_root=str(delta_root),
        staging_root=str(tmp_path / "staging"),
        working_root=tmp_path / "working",
    )
    assert replay.step_result.status == StepStatus.FAILED
    assert replay.step_result.error is not None


def test_top_down_fixed_store_view_pinned_after_checkpoint_and_compaction(
    tmp_path: Path,
) -> None:
    """Pinned FixedStoreView versions stay readable after create_checkpoint and compact."""
    delta_root = tmp_path / "delta"
    staging_root = tmp_path / "staging"
    working_root = tmp_path / "working"

    p1 = PipelineManager.create(
        "pin_v1",
        str(delta_root),
        str(staging_root),
        working_root=str(working_root),
        display=False,
    )
    s1 = p1.submit(DataGenerator, params={"count": 2, "seed": 1}, name="first")
    assert s1.result().status == StepStatus.SUCCEEDED
    p1.finalize()

    committer = open_configured_store(str(delta_root))
    with closing(committer):
        pinned_snapshot = committer.capture_snapshot()

    p2 = PipelineManager.create(
        "pin_v2",
        str(delta_root),
        str(staging_root),
        working_root=str(working_root),
        display=False,
    )
    s2 = p2.submit(DataGenerator, params={"count": 3, "seed": 2}, name="second")
    assert s2.result().status == StepStatus.SUCCEEDED
    p2.finalize()

    # Force explicit checkpoint + compaction (without VACUUM) across framework tables.
    for rel in (
        TablePath.STEPS.value,
        TablePath.UNITS.value,
        TablePath.ARTIFACT_INDEX.value,
        TablePath.PROVENANCE_OCCURRENCES.value,
    ):
        dt = DeltaTable(str(delta_root / rel))
        dt.optimize.compact()
        dt.update_incremental()
        dt.create_checkpoint()

    # Historical pinned view must still read the exact 2 artifacts from p1.
    committer2 = open_configured_store(str(delta_root))
    with closing(committer2):
        old_view = FixedStoreView(committer2, pinned_snapshot)
        old_index = old_view.scan(TablePath.ARTIFACT_INDEX).collect()
        assert old_index.height == 2
        latest_view = FixedStoreView(committer2, committer2.capture_snapshot())
        latest_index = latest_view.scan(TablePath.ARTIFACT_INDEX).collect()
        assert latest_index.height == 5


def test_50k_association_context_rows_commit_and_scan(tmp_path: Path) -> None:
    """Flat provenance/context handles 50,000 association rows cleanly."""
    delta_root = tmp_path / "delta"
    files_root = delta_root / "files"
    committer = RetainedCommitter(
        str(delta_root), str(files_root), fs=LocalFileSystem()
    )
    with closing(committer):
        committer.initialize()
        count = 50_000
        primary = OccurrenceAddress(invocation_id="assign-big", role="in", index=0)
        members = tuple(
            OccurrenceAddress(invocation_id="up", role="m", index=i)
            for i in range(count)
        )
        occurrences = (
            ProjectedOccurrence(
                address=primary, artifact_id="a" * 32, artifact_type="csv"
            ),
            *(
                ProjectedOccurrence(
                    address=addr, artifact_id=f"{i:032x}", artifact_type="metric"
                )
                for i, addr in enumerate(members)
            ),
        )
        projection = BoundaryProjection(
            boundary_inputs=(RoleOccurrences(role="in", occurrences=(primary,)),),
            input_attribution=(
                BoundaryInputAttribution(boundary=primary, producer=None),
                *(
                    BoundaryInputAttribution(boundary=addr, producer=None)
                    for addr in members
                ),
            ),
            occurrences=occurrences,
            exports=(),
            support=(),
            parents=(),
            associations=(),
            references=(),
            frozen_context=FrozenBoundaryContext(
                associations=(
                    FrozenAssociation(
                        primary=primary, artifact_type="metric", members=members
                    ),
                )
            ),
        )
        _, _, ctx_df = projection_to_frames(
            projection,
            unit_id="u-50k",
            step_run_id="s-50k",
            assignment_id="assign-big",
        )
        assert ctx_df.height == count
        written = committer.append_dataframe(
            TablePath.PROVENANCE_CONTEXT.value,
            ctx_df,
            dict(ctx_df.schema),
        )
        assert written == count
        loaded = committer.scan_table(TablePath.PROVENANCE_CONTEXT).collect()
        assert loaded.height == count
