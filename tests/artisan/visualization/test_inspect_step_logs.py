"""Tests for ``inspect_step_logs`` untruncated and tailed failure-log reader."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import polars as pl
import pytest
from fixtures.retained_inspection import (
    commit_inspection_attempt,
    commit_observed_execution,
    inspection_store,
)

from artisan.errors import OutcomeSelectionError
from artisan.utils.log_paths import failure_log_relative_path
from artisan.visualization import inspect_step_logs


def _write_failure_log(
    delta_root: Path, execution_run_id: str, timestamp: datetime, content: str
) -> str:
    relative = failure_log_relative_path(execution_run_id, timestamp)
    path = delta_root.parent / "logs" / "failures" / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")
    return relative


def test_inspect_step_logs_full_and_tailed_in_oldest_first_order(
    tmp_path: Path,
) -> None:
    root = tmp_path / "delta"
    t1 = datetime(2026, 2, 1, 10, 0, 0, tzinfo=UTC)
    t2 = t1 + timedelta(seconds=10)

    # Commit two failures in separate steps and one step with a multi-line log.
    exec1 = commit_observed_execution(
        root, run_id="run-logs", number=0, name="step_a", success=False, timestamp=t1
    )
    rel1 = _write_failure_log(root, exec1, t1, "line 1\nline 2\nline 3\nline 4\n")

    exec2 = commit_observed_execution(
        root, run_id="run-logs", number=1, name="step_b", success=False, timestamp=t2
    )
    rel2 = _write_failure_log(root, exec2, t2, "err a\nerr b\n")

    full = inspect_step_logs(root, "run-logs", step_name="step_a")
    assert full == {rel1: "line 1\nline 2\nline 3\nline 4\n"}

    tailed = inspect_step_logs(root, "run-logs", step_number=0, tail_lines=2)
    assert tailed == {rel1: "line 3\nline 4\n"}

    assert inspect_step_logs(root, "run-logs", step_name="step_b") == {
        rel2: "err a\nerr b\n"
    }

    # Successful or missing step returns empty dict
    commit_inspection_attempt(
        root, run_id="run-logs", number=2, name="ok_step", status="succeeded"
    )
    assert inspect_step_logs(root, "run-logs", step_name="ok_step") == {}
    assert inspect_step_logs(root, "run-logs", step_name="nonexistent") == {}


def test_inspect_step_logs_preserves_oldest_first_order_and_blocks_traversal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from artisan.visualization import retained_inspect

    root = tmp_path / "delta"
    inspection_store(root)
    logs_dir = tmp_path / "logs" / "failures"
    logs_dir.mkdir(parents=True)
    (logs_dir / "first.log").write_text("first failure\n")
    (logs_dir / "second.log").write_text("second failure\n")
    secret = tmp_path / "outside.log"
    secret.write_text("secret data\n")
    symlink_log = logs_dir / "escape.log"
    symlink_log.symlink_to(secret)

    fake_failures = pl.DataFrame(
        {
            "step": [0, 0, 0, 0, 0],
            "log": [
                "first.log",
                None,
                "../../outside.log",
                "escape.log",
                "second.log",
            ],
        }
    )
    monkeypatch.setattr(
        retained_inspect,
        "retained_step_failures",
        lambda *args, **kwargs: fake_failures,
    )

    logs = inspect_step_logs(root, "run-1", step_number=0)
    assert list(logs.keys()) == ["first.log", "second.log"]
    assert logs["first.log"] == "first failure\n"
    assert logs["second.log"] == "second failure\n"


def test_inspect_step_logs_validates_selectors_and_tail_lines(tmp_path: Path) -> None:
    root = tmp_path / "delta"
    inspection_store(root)

    with pytest.raises(OutcomeSelectionError, match="step_name"):
        inspect_step_logs(root, "run-1")
    with pytest.raises(OutcomeSelectionError, match="pipeline_run_id"):
        inspect_step_logs(root, "", step_number=0)
    with pytest.raises(OutcomeSelectionError, match="step_run_id"):
        inspect_step_logs(root, "run-1", step_run_id="a" * 32)

    for bad_tail in (0, -5, True, False):
        with pytest.raises(ValueError, match="tail_lines"):
            inspect_step_logs(
                root,
                "run-1",
                step_number=0,
                tail_lines=bad_tail,  # type: ignore[arg-type]
            )
