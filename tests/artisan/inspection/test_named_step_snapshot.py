"""Named step evidence remains bound to the selected attempt."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest
from fixtures.inspection_curator import commit_curator_record
from fixtures.retained_inspection import commit_inspection_attempt

from artisan.inspection import inspect_evidence
from artisan.schemas import MetricArtifact
from artisan.schemas.enums import TablePath
from artisan.storage.io.delta_files import DeltaSnapshot
from artisan.storage.io.retained_read import RetainedReadSnapshot
from artisan.utils.log_paths import failure_log_relative_path


@pytest.mark.parametrize("capability", ["get_step_result", "get_step_logs"])
def test_named_request_keeps_its_original_step(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capability: str
) -> None:
    root = tmp_path / "delta"
    args = {"pipeline_run_id": "sample", "step_name": "original"}
    if capability == "get_step_result":
        metric = MetricArtifact.draft({"value": 42}, "original.json", 1).finalize()
        commit_inspection_attempt(
            root,
            run_id="sample",
            number=1,
            name="original",
            outputs={"metric": [metric]},
        )
        key = "items"
    else:
        timestamp = datetime(2024, 1, 1, tzinfo=UTC)
        execution = commit_curator_record(
            root, run_id="sample", number=1, name="original", timestamp=timestamp
        )
        log = (
            tmp_path
            / "logs"
            / "failures"
            / failure_log_relative_path(execution, timestamp)
        )
        log.parent.mkdir(parents=True, exist_ok=True)
        log.write_text("original diagnostic\n")
        key = "lines"
    original = inspect_evidence(capability, args, delta_root=str(root)).model_dump()[
        key
    ]
    assert original
    snapshot = RetainedReadSnapshot.snapshot
    changed = False

    def capture_then_retry(
        self: RetainedReadSnapshot, table_path: str, *, version: int | None = None
    ) -> DeltaSnapshot:
        nonlocal changed
        captured = snapshot(self, table_path, version=version)
        if not changed and table_path == TablePath.STEPS.value:
            changed = True
            commit_inspection_attempt(
                root, run_id="sample", number=1, name="renamed", status="pending"
            )
        return captured

    monkeypatch.setattr(RetainedReadSnapshot, "snapshot", capture_then_retry)
    before = inspect_evidence(capability, args, delta_root=str(root)).model_dump()
    assert changed
    assert before[key] == original
    assert (
        inspect_evidence(capability, args, delta_root=str(root)).model_dump()[key] == []
    )
