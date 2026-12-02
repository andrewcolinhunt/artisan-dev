"""Named step evidence remains bound to the selected attempt."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest
from fixtures.inspection_curator import commit_curator_record
from fixtures.retained_inspection import commit_inspection_attempt

from artisan.inspection import inspect_evidence
from artisan.orchestration.run_status import resolve_step_number
from artisan.schemas import MetricArtifact
from artisan.schemas.enums import TablePath
from artisan.storage.io.delta_files import DeltaSnapshot
from artisan.storage.io.retained_read import RetainedReadSnapshot
from artisan.utils.log_paths import failure_log_relative_path


def test_named_artifacts_page_the_highest_current_position(tmp_path: Path) -> None:
    root = tmp_path / "delta"
    root_path = str(root)
    low, high = 2, 5
    high_metrics = [
        MetricArtifact.draft({"value": value}, f"{value}.json", high).finalize()
        for value in (10, 11)
    ]
    low_metric = MetricArtifact.draft({"value": 1}, "low.json", low).finalize()
    commit_inspection_attempt(
        root,
        run_id="sample",
        number=high,
        name="score",
        outputs={"metrics": high_metrics},
    )
    commit_inspection_attempt(
        root,
        run_id="sample",
        number=low,
        name="score",
        outputs={"metrics": [low_metric]},
    )
    args = {"pipeline_run_id": "sample", "step_name": "score", "limit": 1}
    first = inspect_evidence("get_step_result", args, delta_root=root_path).model_dump()
    assert first["total_items"] == 2
    assert first["follow_up"]["capability"] == "get_step_result"
    second = inspect_evidence(
        "get_step_result", first["follow_up"]["arguments"], delta_root=root_path
    ).model_dump()
    rows = first["items"] + second["items"]
    assert {row["current_step_number"] for row in rows} == {high}
    assert {row["artifact_id"] for row in rows} == {
        metric.artifact_id for metric in high_metrics
    }
    assert not second["has_more"]

    for status in ("pending", "failed"):
        commit_inspection_attempt(
            root, run_id="sample", number=high, name="score", status=status
        )
        assert resolve_step_number(root_path, "sample", "score") == high
        assert (
            inspect_evidence(
                "get_step_result", args, delta_root=root_path
            ).model_dump()["items"]
            == []
        )

    commit_inspection_attempt(
        root, run_id="sample", number=high, name="renamed", status="pending"
    )
    assert resolve_step_number(root_path, "sample", "score") == low
    renamed = inspect_evidence(
        "get_step_result", args, delta_root=root_path
    ).model_dump()
    assert [row["artifact_id"] for row in renamed["items"]] == [low_metric.artifact_id]


def test_named_logs_read_only_the_highest_current_position(tmp_path: Path) -> None:
    root = tmp_path / "delta"
    root_path = str(root)
    args = {"pipeline_run_id": "sample", "step_name": "score"}
    for number, day, label in ((5, 1, "higher position"), (2, 2, "later failure")):
        timestamp = datetime(2024, 1, day, tzinfo=UTC)
        execution = commit_curator_record(
            root, run_id="sample", number=number, name="score", timestamp=timestamp
        )
        log = (
            tmp_path
            / "logs"
            / "failures"
            / failure_log_relative_path(execution, timestamp)
        )
        log.parent.mkdir(parents=True, exist_ok=True)
        log.write_bytes(f"{label}\n".encode())

    before = inspect_evidence("get_step_logs", args, delta_root=root_path).model_dump()
    assert before["lines"] == ["higher position"]

    commit_inspection_attempt(
        root, run_id="sample", number=5, name="score", status="pending"
    )
    pending = inspect_evidence("get_step_logs", args, delta_root=root_path).model_dump()
    assert pending["lines"] == []

    commit_inspection_attempt(
        root, run_id="sample", number=5, name="renamed", status="pending"
    )
    renamed = inspect_evidence("get_step_logs", args, delta_root=root_path).model_dump()
    assert renamed["lines"] == ["later failure"]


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
