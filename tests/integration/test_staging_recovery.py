"""Finished worker staging cannot override cancellation before selection."""

from __future__ import annotations

import hashlib
from collections.abc import Sequence
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from fixtures.pipeline_store import pipeline_store, pipeline_tracker

from artisan.operations.examples import DataGenerator
from artisan.orchestration import PipelineManager, StepStatus
from artisan.orchestration._unit_step import UnitStep
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.assignment import StagedDelivery
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.execution.worker_ownership import OwnershipState
from artisan.storage.core.execution_source import read_execution_source
from artisan.storage.io.repair import repair_store
from artisan.storage.io.retained_commit import RetainedCommitter

pytestmark = pytest.mark.integration


def _cancel_before_selection(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    *,
    delta_root: str,
    staging_root: str,
    files_root: str,
    storage: StorageConfig,
    preserve: bool,
) -> None:
    manager = PipelineManager.create(
        "cancelled-source",
        delta_root=delta_root,
        staging_root=staging_root,
        working_root=str(tmp_path / "worker"),
        files_root=files_root,
        storage=storage,
        preserve_staging=preserve,
    )
    receipts: list[StagedDelivery] = []
    original_commit = UnitStep._commit_staged_batch

    def cancel(
        step: UnitStep,
        batch: Sequence[tuple[StagedDelivery, Any]],
        failures: Any,
        unit_metadata: Any,
    ) -> None:
        receipts.extend(receipt for receipt, _ in batch)
        manager.cancel()
        original_commit(step, batch, failures, unit_metadata)

    with monkeypatch.context() as patch, manager:
        patch.setattr(UnitStep, "_commit_staged_batch", cancel)
        result = manager.run(DataGenerator, params={"count": 1, "seed": 91})
    assert result.status is StepStatus.CANCELLED, result.error
    assert manager.ownership_state() is OwnershipState.CLOSED
    assert len(receipts) == 1
    receipt = receipts[0]
    committer = pipeline_store(manager)
    assignment = receipt.delivery.attempt.assignment

    def unit_statuses(store: RetainedCommitter) -> list[str]:
        return (
            store.scan_table(TablePath.UNITS)
            .filter(
                (pl.col("step_run_id") == assignment.step_run_id)
                & (pl.col("unit_index") == assignment.unit_index)
            )
            .collect()["status"]
            .to_list()
        )

    assert unit_statuses(committer) == ["cancelled"]
    assert committer.fs.exists(receipt.done_uri)
    assert read_execution_source(committer, receipt.delivery.delivery_id) is None
    evidence = _inventory(committer, staging_root)
    assert evidence
    report = repair_store(
        delta_root=delta_root,
        staging_root=staging_root,
        files_root=files_root,
        fs=committer.fs,
        storage_options=committer.storage_options,
        apply=True,
        preserve_staging=preserve,
    )
    assert not report.blocking
    assert unit_statuses(committer) == ["cancelled"]
    assert _inventory(committer, staging_root) == evidence
    with PipelineManager.create(
        "reopened",
        delta_root=delta_root,
        staging_root=staging_root,
        working_root=str(tmp_path / "reopened-worker"),
        files_root=files_root,
        storage=storage,
    ) as reopened:
        assert unit_statuses(pipeline_store(reopened)) == ["cancelled"]
        assert (
            read_execution_source(
                pipeline_store(reopened), receipt.delivery.delivery_id
            )
            is None
        )
    assert _inventory(committer, staging_root) == evidence
    assert (
        pipeline_tracker(manager).current_state(result.step_run_id).status
        is StepStatus.CANCELLED
    )


def _inventory(committer: RetainedCommitter, root: str) -> dict[str, str]:
    return {
        path: hashlib.sha256(committer.fs.cat_file(path)).hexdigest()
        for path in committer.fs.find(root)
    }


@pytest.mark.parametrize("preserve", [False, True])
def test_repair_and_new_pipeline_preserve_cancelled_unclaimed_worker(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, preserve: bool
) -> None:
    _cancel_before_selection(
        tmp_path,
        monkeypatch,
        delta_root=str(tmp_path / "delta"),
        staging_root=str(tmp_path / "staging"),
        files_root=str(tmp_path / "files"),
        storage=StorageConfig(),
        preserve=preserve,
    )
