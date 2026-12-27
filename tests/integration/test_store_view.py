"""A view shows the same rows after the store has changed."""

from __future__ import annotations

from contextlib import closing
from pathlib import Path

import polars as pl
import pytest
from deltalake import DeltaTable
from fixtures.installed_application import install_application
from fixtures.interrupted_pipeline import (
    interrupt_pipeline,
    open_pipeline,
    submit_merge,
    submit_source,
)
from fsspec.implementations.local import LocalFileSystem

from artisan.errors import StoreIntegrityError
from artisan.operations.curator import IngestCSV
from artisan.orchestration import (
    PipelineManager,
    StepStatus,
    abandon_unfinished_step,
)
from artisan.schemas.execution.store_view import StoreView
from artisan.storage.core.curator_membership import ACCEPTED_STEP_VIEW
from artisan.storage.core.curator_view import capture_store_view, open_store_view
from artisan.storage.core.table_schemas import FRAMEWORK_SCHEMAS
from artisan.storage.io.repair import repair_store
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_plan import retained_table_paths
from artisan.storage.io.retained_store import open_configured_store

pytestmark = pytest.mark.integration


def _store(root: Path) -> RetainedCommitter:
    return open_configured_store(str(root / "delta"), fs=LocalFileSystem())


def _commit_states(root: Path) -> list[str]:
    controls = pl.read_delta(str(root / "delta/orchestration/logical_commits"))
    return controls["state"].to_list()


def _take_view(root: Path) -> StoreView:
    with closing(_store(root)) as store, store._read_snapshot() as read:
        return capture_store_view(read)


def _rows(root: Path, view: StoreView, run_ids: list[str]) -> dict[str, list[str]]:
    """Read every table, and what each run accepted, through one view."""
    with closing(_store(root)) as store:
        opened = open_store_view(store, view)
        frames = {
            path: opened.scan(path).collect()
            for path in sorted(
                {*retained_table_paths(), *(item.value for item in FRAMEWORK_SCHEMAS)}
            )
        }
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


@pytest.mark.parametrize("location", ["planned", "artifacts/csvs", "step_terminal"])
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
    assert "planned" in _commit_states(tmp_path)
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
    if location != "step_terminal":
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
    assert "planned" not in _commit_states(tmp_path)
    assert _rows(tmp_path, view, runs) == before
    assert _rows(tmp_path, _take_view(tmp_path), runs) != before


@pytest.mark.parametrize("change", ["removed", "replaced", "renumbered"])
def test_a_view_of_a_missing_commit_is_an_error(tmp_path: Path, change: str) -> None:
    with open_pipeline(tmp_path, "run") as pipeline:
        submit_source(pipeline, "generate", tmp_path).result()
    view = _take_view(tmp_path)
    controls = DeltaTable(str(tmp_path / "delta/orchestration/logical_commits"))
    first = "store_sequence = 3"
    if change == "removed":
        controls.delete(first)
    elif change == "replaced":
        view = StoreView(sequence=view.sequence, commits_digest="0" * 32)
    else:
        controls.update(
            predicate=first, updates={"store_sequence": str(view.sequence + 1)}
        )
    with closing(_store(tmp_path)) as store, pytest.raises(StoreIntegrityError):
        open_store_view(store, view)


_SELECT_AND_REPLAY = """
import sys
from pathlib import Path

from viewing_application import ViewingFilter

from artisan.operations.curator import Filter
from artisan.operations.examples import DataGeneratorWithMetrics
from artisan.orchestration import PipelineManager, replay_execution
from artisan.storage.io.retained_store import open_configured_store
from artisan.storage.io.retained_plan import RetainedCommitPlan
from fsspec.implementations.local import LocalFileSystem


def main():
    root = Path(sys.argv[1])
    delta = str(root / "delta")
    criteria = [{"metric": "mean_score", "operator": "gt", "value": 0.0}]
    with PipelineManager.create(
        "view", delta, str(root / "staging"), working_root=str(root / "work")
    ) as pipeline:
        made = pipeline.run(DataGeneratorWithMetrics, params={"count": 3, "seed": 42})
        steps = [
            pipeline.run(
                operation,
                inputs={"passthrough": made.output("datasets")},
                params={"criteria": criteria},
            )
            for operation in (Filter, ViewingFilter)
        ]
    for step in steps:
        assert step.error is None, step.error
    old, new = (step.metadata["diagnostics"] for step in steps)
    assert old == new
    assert new["total_passed"] == 3

    store = open_configured_store(delta, fs=LocalFileSystem())
    with store._read_snapshot() as read:
        (source,) = [
            plan.receipt.delivery.delivery_id
            for plan in read.control_plans()
            if isinstance(plan, RetainedCommitPlan)
            and plan.step_run_id == steps[1].step_run_id
        ]
    again = replay_execution(
        source, delta_root=delta, operation=ViewingFilter, working_root=root / "replay"
    )
    assert again.step_result.error is None, again.step_result.error
    assert again.step_result.metadata["diagnostics"] == new


if __name__ == "__main__":
    main()
"""


def test_a_worker_process_reads_the_view_of_its_run(tmp_path: Path) -> None:
    run = install_application(tmp_path, "viewing_application")
    run(_SELECT_AND_REPLAY, tmp_path)
