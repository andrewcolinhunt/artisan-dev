"""Integration tests for same-pipeline done.json adoption, resume, and abandon."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from contextlib import closing
from pathlib import Path

import polars as pl
import pytest
from fixtures.interrupted_pipeline import interrupt_pipeline
from fixtures.retained_pipeline import NativePipelineRunner

from artisan.errors import PersistenceIntegrityError, StoreIntegrityError
from artisan.operations.examples import DataGenerator, DataTransformer
from artisan.orchestration import (
    PipelineManager,
    StepStatus,
    abandon_unfinished_step,
    run_status,
)
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.schemas.enums import CachePolicy
from artisan.schemas.orchestration.step_lifecycle import (
    CancellationAcknowledgement,
    CancellationStatus,
)
from artisan.storage.io.retained_seal import DONE_FILENAME
from artisan.storage.io.retained_store import open_configured_store

pytestmark = pytest.mark.integration


def test_resume_adopts_all_done_units_closes_step_and_skips_queued_pending(
    tmp_path: Path,
) -> None:
    """When every unit has a valid done.json, resume adopts them, closes step, skips pending."""
    run_id, step_run_id = interrupt_pipeline(
        tmp_path, "generate", None, "before_accept", queued_after=1
    )
    delta_root = tmp_path / "delta"
    staging_root = tmp_path / "staging"
    done_files = list(staging_root.rglob(DONE_FILENAME))
    assert len(done_files) >= 1

    resumed = PipelineManager.resume(
        str(delta_root),
        str(staging_root),
        pipeline_run_id=run_id,
        working_root=str(tmp_path / "working"),
        display=False,
    )
    resumed.finalize()

    status = run_status(str(delta_root), pipeline_run_id=run_id)
    by_step = {step.step_number: step.status for step in status.steps}
    assert by_step[0] == StepStatus.SUCCEEDED
    assert by_step[1] == StepStatus.SKIPPED

    steps_df = pl.read_delta(str(delta_root / "orchestration/steps"))
    skipped_meta = json.loads(
        steps_df.filter(
            (pl.col("pipeline_run_id") == run_id)
            & (pl.col("step_number") == 1)
            & (pl.col("status") == StepStatus.SKIPPED.value)
        )["metadata"][0]
    )
    assert skipped_meta.get("skip_reason") == "controller_interrupted"
    assert not list((staging_root / run_id / step_run_id).rglob(DONE_FILENAME))


def test_resume_fails_closed_on_truncated_staged_file_matching_done_json(
    tmp_path: Path,
) -> None:
    """Corrupting a staged Parquet file referenced by done.json fails resume closed."""
    run_id, _ = interrupt_pipeline(tmp_path, "generate", None, "before_accept")
    staging_root = tmp_path / "staging"
    done_path = next(staging_root.rglob(DONE_FILENAME))
    marker = json.loads(done_path.read_text(encoding="utf-8"))
    target_parquet = done_path.parent / marker["tables"][0]["filename"]
    assert target_parquet.exists()
    target_parquet.write_bytes(b"corrupt")

    with pytest.raises(StoreIntegrityError):
        PipelineManager.resume(
            str(tmp_path / "delta"),
            str(staging_root),
            pipeline_run_id=run_id,
            working_root=str(tmp_path / "working"),
            display=False,
        )


def _interrupt_cacheable_group(root: Path) -> tuple[str, str]:
    """Kill a NativePipelineRunner 2-unit step right before commit so done.json is cacheable."""
    script = (
        "import os, time\n"
        "from pathlib import Path\n"
        "from fixtures.retained_pipeline import NativePipelineRunner\n"
        "from artisan.operations.examples import DataGenerator, DataTransformer\n"
        "from artisan.orchestration import PipelineManager\n"
        "from artisan.storage.io.retained_commit import RetainedCommitter\n"
        "root = Path(os.environ['ARTISAN_TEST_ROOT'])\n"
        "p = PipelineManager.create(\n"
        "    'cacheable_crash', str(root / 'delta'), str(root / 'staging'),\n"
        "    working_root=str(root / 'working'),\n"
        "    default_step_runner=NativePipelineRunner(), display=False,\n"
        ")\n"
        "src = p.submit(DataGenerator, params={'count': 2, 'seed': 5}, name='src')\n"
        "assert src.result().succeeded_count == 1\n"
        "def crash_before_commit(self, batch, **kwargs):\n"
        "    if len(batch) >= 2:\n"
        "        os._exit(41)\n"
        "RetainedCommitter.commit_completed_batch = crash_before_commit\n"
        "p.submit(\n"
        "    DataTransformer, inputs={'dataset': src.output('datasets')},\n"
        "    batch_strategy={'artifacts_per_unit': 1, 'units_per_worker': 2},\n"
        "    name='group',\n"
        ").result()\n"
    )
    proc = subprocess.run(
        [sys.executable, "-c", script],
        env={
            **os.environ,
            "ARTISAN_TEST_ROOT": str(root),
            "PYTHONPATH": str(Path(__file__).resolve().parents[1]),
        },
        capture_output=True,
        text=True,
        check=False,
        timeout=60,
    )
    assert proc.returncode == 41, proc.stderr
    steps = pl.read_delta(str(root / "delta/orchestration/steps")).filter(
        pl.col("step_name") == "group"
    )
    return steps["pipeline_run_id"][0], steps["step_run_id"][0]


def test_resume_fails_closed_with_unsettled_units_and_abandon_enables_cache_retry(
    tmp_path: Path,
) -> None:
    """Unsettled units block resume; abandon adopts done.json so retry hits unit cache."""
    run_id, step_run_id = _interrupt_cacheable_group(tmp_path)
    delta_root = tmp_path / "delta"
    staging_root = tmp_path / "staging"
    done_files = sorted(staging_root.rglob(DONE_FILENAME))
    assert len(done_files) == 2

    # Remove unit_1's done.json to simulate a remote worker still executing.
    done_files[1].unlink()

    with pytest.raises(PersistenceIntegrityError):
        PipelineManager.resume(
            str(delta_root),
            str(staging_root),
            pipeline_run_id=run_id,
            working_root=str(tmp_path / "working"),
            default_step_runner=NativePipelineRunner(),
            display=False,
        )

    outcome = abandon_unfinished_step(
        str(delta_root),
        step_run_id=step_run_id,
        staging_root=str(staging_root),
        confirmed_terminated=True,
        reason="confirmed remote worker terminated",
        verify_remote=False,
    )
    assert outcome.adopted_units + outcome.preserved_units == 1
    assert outcome.fenced_units == 1

    # Resume and retry the transformer step -> adopted unit hits unit cache!
    resumed = PipelineManager.resume(
        str(delta_root),
        str(staging_root),
        pipeline_run_id=run_id,
        working_root=str(tmp_path / "working"),
        default_step_runner=NativePipelineRunner(),
        cache_policy=CachePolicy.ALL_SUCCEEDED,
        display=False,
    )
    retry_step = resumed.submit(
        DataTransformer,
        inputs={"dataset": resumed[0].output("datasets")},
        batch_strategy={"artifacts_per_unit": 1, "units_per_worker": 1},
        name="group_retry",
    )
    result = retry_step.result()
    assert result.status == StepStatus.SUCCEEDED
    retry_units = pl.read_delta(str(delta_root / "orchestration/units")).filter(
        pl.col("step_run_id") == result.step_run_id
    )
    assert sorted(retry_units["status"].to_list()) == ["completed", "reused"]
    resumed.finalize()


def test_unrelated_pipeline_sharing_staging_root_never_adopts_foreign_done_json(
    tmp_path: Path,
) -> None:
    """A different pipeline sharing staging_root ignores foreign done.json and raw folders."""
    run_a, step_a = interrupt_pipeline(tmp_path, "generate", None, "before_accept")
    delta_root = tmp_path / "delta"
    staging_root = tmp_path / "staging"
    foreign_done = next((staging_root / run_a / step_a).rglob(DONE_FILENAME))
    assert foreign_done.is_file()

    # Drop an incomplete staging folder (no done.json) under staging_root.
    stray_dir = staging_root / "stray_run" / "stray_step" / "unit_0"
    stray_dir.mkdir(parents=True)
    (stray_dir / "partial.parquet").write_bytes(b"incomplete")

    pipe_b = PipelineManager.create(
        "unrelated_b",
        str(delta_root),
        str(staging_root),
        working_root=str(tmp_path / "working"),
        display=False,
    )
    step_b = pipe_b.submit(DataGenerator, params={"count": 1, "seed": 99}, name="b")
    assert step_b.result().status == StepStatus.SUCCEEDED
    pipe_b.finalize()

    # Pipeline A's done.json and step status were never touched by Pipeline B.
    assert foreign_done.is_file()
    units_a = pl.read_delta(str(delta_root / "orchestration/units")).filter(
        pl.col("step_run_id") == step_a
    )
    assert units_a.is_empty()


def test_cancelled_step_skips_done_json_adoption(tmp_path: Path) -> None:
    """A step already marked cancellation_status=REQUESTED never adopts done.json."""
    run_id, step_run_id = interrupt_pipeline(
        tmp_path, "generate", None, "before_accept"
    )
    delta_root = tmp_path / "delta"
    staging_root = tmp_path / "staging"
    assert list(staging_root.rglob(DONE_FILENAME))

    # Mark cancellation_status=REQUESTED on the running step before abandonment.
    committer = open_configured_store(str(delta_root), writer="test cancel marker")
    with closing(committer):
        tracker = RetainedStepTracker(committer, run_id)
        tracker.record_cancellation(
            step_run_id,
            CancellationAcknowledgement(CancellationStatus.REQUESTED),
        )

    outcome = abandon_unfinished_step(
        str(delta_root),
        step_run_id=step_run_id,
        staging_root=str(staging_root),
        confirmed_terminated=True,
        reason="confirmed cancelled worker stopped",
        verify_remote=False,
    )
    assert outcome.adopted_units == 0
    assert outcome.new_status == StepStatus.CANCELLED
    assert outcome.cancellation_status == CancellationStatus.CONFIRMED
    shutil.rmtree(staging_root, ignore_errors=True)
