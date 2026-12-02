"""Open persisted evidence using a pipeline's configured store roots."""

from __future__ import annotations

import polars as pl

from artisan.orchestration import PipelineManager
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.storage.core.step_history import read_step_attempt
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_store import open_configured_store


def pipeline_store(manager: PipelineManager) -> RetainedCommitter:
    config = manager.config
    return open_configured_store(
        config.delta_root, files_root=config.files_root, storage=config.storage
    )


def pipeline_tracker(manager: PipelineManager) -> RetainedStepTracker:
    return RetainedStepTracker(pipeline_store(manager), manager.config.pipeline_run_id)


def recorded_step(manager: PipelineManager, step_run_id: str) -> StepStartRecord:
    with pipeline_store(manager)._read_snapshot() as read:
        rows = read_step_attempt(read, step_run_id).rows
    pending = rows.filter(pl.col("state_sequence") == 0).row(0, named=True)
    return StepStartRecord.model_validate(pending)
