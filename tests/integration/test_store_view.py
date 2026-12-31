"""A view shows the same rows after the store has changed."""

from __future__ import annotations

from contextlib import closing
from pathlib import Path

import polars as pl
import pytest
from fixtures.interrupted_pipeline import (
    interrupt_pipeline,
    open_pipeline,
    submit_filter,
    submit_merge,
    submit_source,
)
from fsspec.implementations.local import LocalFileSystem

from artisan.operations.curator import Filter, IngestCSV
from artisan.orchestration import (
    PipelineManager,
    StepStatus,
    abandon_unfinished_step,
    replay_execution,
)
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.store_view import StoreView
from artisan.storage.core.accepted_membership import ACCEPTED_STEP_VIEW
from artisan.storage.core.fixed_store_view import capture_store_view, open_store_view
from artisan.storage.core.table_schemas import FRAMEWORK_SCHEMAS
from artisan.storage.io.repair import repair_store
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_store import open_configured_store

pytestmark = pytest.mark.integration


def _store(root: Path) -> RetainedCommitter:
    return open_configured_store(str(root / "delta"), fs=LocalFileSystem())


def _take_view(root: Path) -> StoreView:
    with closing(_store(root)) as store:
        return capture_store_view(store)


def _rows(root: Path, view: StoreView, run_ids: list[str]) -> dict[str, list[str]]:
    """Read every table, and what each run accepted, through one view."""
    with closing(_store(root)) as store:
        opened = open_store_view(store, view)
        table_paths = sorted(
            {
                *store._discover_content_tables(),
                *(item.value for item in FRAMEWORK_SCHEMAS),
            }
        )
        frames = {path: opened.scan(path).collect() for path in table_paths}
        frames["direct edges"] = opened.artifact_edges(direct=True).collect()
        for run_id in run_ids:
            frames[f"accepted {run_id}"] = opened.accepted_membership_df(
                pipeline_run_id=run_id
            )
            frames[f"names {run_id}"] = pl.DataFrame(
                list(opened.step_names(run_id).items()), orient="row"
            )
        frames["accepted latest"] = opened.scan(ACCEPTED_STEP_VIEW).collect()
    return {name: sorted(map(str, frame.rows())) for name, frame in frames.items()}


def _finished(root: Path, step_run_id: str) -> bool:
    steps = pl.read_delta(str(root / "delta/orchestration/steps"))
    statuses = steps.filter(pl.col("step_run_id") == step_run_id)["status"].to_list()
    return StepStatus.SUCCEEDED.value in statuses


@pytest.mark.parametrize(
    "location", ["before_accept", "artifacts/csvs", "phase3_provenance", "phase4_units"]
)
def test_a_view_does_not_change_when_the_store_does(
    tmp_path: Path, location: str
) -> None:
    (tmp_path / "other.csv").write_text("value\n3\n")
    with open_pipeline(tmp_path, "earlier") as pipeline:
        source = submit_source(pipeline, "generate", tmp_path)
        submit_merge(pipeline, source, "datasets").result()
        earlier = pipeline.config.pipeline_run_id
        ingested = pipeline.run(IngestCSV, inputs=[str(tmp_path / "other.csv")])
        assert ingested.status is StepStatus.SUCCEEDED, ingested.error
    operation = "generate" if location == "artifacts/csvs" else "merge"
    interrupted, step_run_id = interrupt_pipeline(tmp_path, operation, None, location)
    runs = [earlier, interrupted]

    view = _take_view(tmp_path)
    before = _rows(tmp_path, view, runs)
    for table in ("orchestration/steps", "artifacts/index", f"accepted {earlier}"):
        assert before[table]

    report = repair_store(
        delta_root=str(tmp_path / "delta"),
        staging_root=str(tmp_path / "staging"),
        fs=LocalFileSystem(),
        apply=True,
    )
    assert not [item for item in report.items if item.classification == "corrupt"]
    assert _rows(tmp_path, view, runs) == before
    if not _finished(tmp_path, step_run_id):
        abandon_unfinished_step(
            str(tmp_path / "delta"),
            step_run_id=step_run_id,
            staging_root=str(tmp_path / "staging"),
            confirmed_terminated=True,
            reason="process was killed",
        )
    for run_id in runs:
        with PipelineManager.resume(
            str(tmp_path / "delta"),
            str(tmp_path / "staging"),
            pipeline_run_id=run_id,
            working_root=str(tmp_path / "working"),
            skip_cache=True,
        ) as pipeline:
            retried = submit_source(pipeline, "generate", tmp_path)
            merged = submit_merge(pipeline, retried, "datasets").result()
            assert merged.status is StepStatus.SUCCEEDED, merged.error
    assert _rows(tmp_path, view, runs) == before
    assert _rows(tmp_path, _take_view(tmp_path), runs) != before


def test_fixed_view_hides_uncommitted_phase2_artifacts_until_units_settle(
    tmp_path: Path,
) -> None:
    """Crash after phase2_index leaves index rows invisible via committed_index()."""
    interrupt_pipeline(tmp_path, "generate", None, "phase2_index")
    raw_index = pl.read_delta(str(tmp_path / "delta/artifacts/index"))
    assert raw_index.height > 0

    view = _take_view(tmp_path)
    with closing(_store(tmp_path)) as store:
        opened = open_store_view(store, view)
        visible = opened.scan(TablePath.ARTIFACT_INDEX).collect()
        assert visible.is_empty()

    report = repair_store(
        delta_root=str(tmp_path / "delta"),
        staging_root=str(tmp_path / "staging"),
        fs=LocalFileSystem(),
        apply=True,
    )
    assert not report.blocking
    # Earlier pinned view stays empty; a fresh view now sees the settled artifacts.
    with closing(_store(tmp_path)) as store:
        assert (
            open_store_view(store, view)
            .scan(TablePath.ARTIFACT_INDEX)
            .collect()
            .is_empty()
        )
        fresh = open_store_view(store, capture_store_view(store))
        assert fresh.scan(TablePath.ARTIFACT_INDEX).collect().height == raw_index.height


def test_a_worker_process_reads_the_view_of_its_run(tmp_path: Path) -> None:
    with open_pipeline(tmp_path, "view") as pipeline:
        made = submit_source(pipeline, "generate", tmp_path)
        step = submit_filter(pipeline, made).result()
    assert step.error is None, step.error
    diagnostics = step.metadata["diagnostics"]
    assert diagnostics["total_passed"] == 2

    with closing(_store(tmp_path)) as store:
        (source,) = (
            store.scan_table(TablePath.UNITS)
            .filter(pl.col("step_run_id") == step.step_run_id)
            .select("unit_id")
            .collect()["unit_id"]
            .to_list()
        )
    again = replay_execution(
        source,
        delta_root=str(tmp_path / "delta"),
        operation=Filter,
        working_root=tmp_path / "replay",
    )
    assert again.step_result.error is None, again.step_result.error
    assert again.step_result.metadata["diagnostics"] == diagnostics
