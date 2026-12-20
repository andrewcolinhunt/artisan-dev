"""Unit tests for the bounded Layer B in-unit diagnostic progress contract."""

from __future__ import annotations

import json
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from fsspec.implementations.local import LocalFileSystem

from artisan.execution.compute.prepared import freeze_runtime_injections
from artisan.execution.environments.observed_worker import observe_current_worker
from artisan.execution.progress import (
    MAX_PROGRESS_BYTES,
    PROGRESS_FILE_ENV,
    active_progress_file,
    progress_file_scope,
    report_progress,
    validate_progress_payload,
)
from artisan.execution.recording.progress_diagnostics import (
    parse_progress_bytes,
    progress_path,
    read_step_progress,
    write_unit_progress,
)
from artisan.orchestration._run_display import StepProgress
from artisan.schemas.execution.progress import UnitProgress
from artisan.schemas.orchestration.step_start_record import StepStartRecord


def test_report_progress_noop_when_unset(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(PROGRESS_FILE_ENV, raising=False)
    assert active_progress_file() is None
    assert report_progress("execute", current=1, total=5) is False


def test_report_progress_writes_bounded_atomic_json(tmp_path: Path) -> None:
    target = tmp_path / "command-runtime" / "progress.json"
    with progress_file_scope(target):
        assert active_progress_file() == target
        assert os.environ[PROGRESS_FILE_ENV] == str(target)
        assert (
            report_progress(
                "checkpoint",
                message="Evaluating candidates",
                current=40,
                total=60,
                unit="denoise_step",
                metrics={"seed": 42, "score": 0.875, "ok": True, "label": "beam"},
            )
            is True
        )
        first = json.loads(target.read_bytes())
        assert first["schema_version"] == 1
        assert first["phase"] == "checkpoint"
        assert first["current"] == 40
        assert first["total"] == 60
        assert first["unit"] == "denoise_step"
        assert first["metrics"] == {
            "seed": 42,
            "score": 0.875,
            "ok": True,
            "label": "beam",
        }
        assert len(target.read_bytes()) <= MAX_PROGRESS_BYTES

        assert report_progress("exporting") is True
        second = json.loads(target.read_bytes())
        assert second["sequence"] > first["sequence"]
        assert second["phase"] == "exporting"

    assert active_progress_file() is None
    assert PROGRESS_FILE_ENV not in os.environ


def test_validate_progress_payload_rejects_malformed_and_oversized() -> None:
    valid = {
        "schema_version": 1,
        "sequence": 1,
        "updated_at": "2026-12-20T05:00:00Z",
        "phase": "execute",
        "message": "working",
        "current": 1,
        "total": 10,
        "unit": "item",
        "metrics": {"x": 1.5, "ok": True},
    }
    assert validate_progress_payload(json.dumps(valid).encode()) is not None

    # Oversized > 4096 bytes
    assert validate_progress_payload(b" " * (MAX_PROGRESS_BYTES + 1)) is None
    # Non-finite float
    assert (
        validate_progress_payload(
            json.dumps({**valid, "metrics": {"bad": float("nan")}}).encode()
        )
        is None
    )
    assert (
        validate_progress_payload(
            json.dumps({**valid, "metrics": {"bad": float("inf")}}).encode()
        )
        is None
    )
    # Nested metrics container
    assert (
        validate_progress_payload(
            json.dumps({**valid, "metrics": {"nested": {"a": 1}}}).encode()
        )
        is None
    )
    assert (
        validate_progress_payload(
            json.dumps({**valid, "metrics": {"nested": [1, 2]}}).encode()
        )
        is None
    )
    # Too many metrics (> 16)
    assert (
        validate_progress_payload(
            json.dumps({**valid, "metrics": {f"k{i}": i for i in range(17)}}).encode()
        )
        is None
    )
    # Extra unknown top-level field
    assert (
        validate_progress_payload(json.dumps({**valid, "unexpected": "nope"}).encode())
        is None
    )
    # Naive datetime
    assert (
        validate_progress_payload(
            json.dumps({**valid, "updated_at": "2026-12-20T05:00:00"}).encode()
        )
        is None
    )
    # Phase / message / unit length bounds
    assert (
        validate_progress_payload(json.dumps({**valid, "phase": "p" * 65}).encode())
        is None
    )
    assert (
        validate_progress_payload(json.dumps({**valid, "message": "m" * 257}).encode())
        is None
    )
    assert (
        validate_progress_payload(json.dumps({**valid, "unit": "u" * 33}).encode())
        is None
    )
    # Bool disguised as int for current / sequence
    assert (
        validate_progress_payload(json.dumps({**valid, "current": True}).encode())
        is None
    )
    # Wrong schema version
    assert (
        validate_progress_payload(json.dumps({**valid, "schema_version": 2}).encode())
        is None
    )


def test_parse_progress_bytes_redacts_sensitive_values() -> None:
    secret = "super-secret-api-token-99"
    raw = json.dumps(
        {
            "schema_version": 1,
            "sequence": 3,
            "updated_at": "2026-12-20T05:00:00Z",
            "phase": "execute",
            "message": f"Authenticated with {secret}",
            "metrics": {"endpoint": f"https://host/{secret}"},
        }
    ).encode("utf-8")
    parsed = parse_progress_bytes(raw, sensitive_values=(secret,))
    assert parsed is not None
    assert secret not in (parsed.message or "")
    assert "<redacted>" in (parsed.message or "")
    assert secret not in str(parsed.metrics["endpoint"])
    assert "<redacted>" in str(parsed.metrics["endpoint"])


def test_write_and_read_step_progress_retains_valid_and_caps_at_five(
    tmp_path: Path,
) -> None:
    fs = LocalFileSystem()
    delta_root = str(tmp_path)
    step_run_id = "a" * 32
    now = datetime(2026, 12, 20, 6, 0, 10, tzinfo=UTC)
    updated = (now - timedelta(seconds=4)).isoformat().replace("+00:00", "Z")

    for unit_index in range(7):
        payload = json.dumps(
            {
                "schema_version": 1,
                "sequence": 1,
                "updated_at": updated,
                "phase": f"phase_{unit_index}",
                "current": unit_index,
                "total": 10,
            }
        ).encode("utf-8")
        assert (
            write_unit_progress(delta_root, step_run_id, unit_index, payload, fs=fs)
            is not None
        )

    # Malformed overwrite must be rejected silently, preserving unit 0's prior valid snapshot.
    assert (
        write_unit_progress(delta_root, step_run_id, 0, b"{not valid json", fs=fs)
        is None
    )
    assert Path(progress_path(delta_root, step_run_id, 0)).is_file()

    # Cap at 5 active units when 7 unsettled exist.
    items, omitted = read_step_progress(
        delta_root,
        step_run_id,
        fs=fs,
        now=now,
        unsettled_unit_indices=set(range(7)),
        limit=5,
    )
    assert [item.unit_index for item in items] == [0, 1, 2, 3, 4]
    assert items[0].phase == "phase_0"
    assert items[0].age_seconds == pytest.approx(4.0, abs=0.01)
    assert omitted == 2

    # Filtering to unsettled subset excludes already-finished units.
    filtered, filtered_omitted = read_step_progress(
        delta_root,
        step_run_id,
        fs=fs,
        now=now,
        unsettled_unit_indices={5, 6},
        limit=5,
    )
    assert [item.unit_index for item in filtered] == [5, 6]
    assert filtered_omitted == 0


def test_freeze_runtime_injections_reserves_progress_env() -> None:
    with pytest.raises(ValueError, match="Runtime injections cannot replace"):
        freeze_runtime_injections({PROGRESS_FILE_ENV: "/tmp/progress.json"})


def test_observed_worker_digest_ignores_progress_env(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.delenv(PROGRESS_FILE_ENV, raising=False)
    baseline = observe_current_worker(None).digest
    monkeypatch.setenv(PROGRESS_FILE_ENV, str(tmp_path / "progress.json"))
    with_env = observe_current_worker(None).digest
    assert with_env == baseline


def test_step_progress_row_appends_active_unit_heartbeat() -> None:
    record = StepStartRecord(
        step_run_id="b" * 32,
        step_number=0,
        step_name="generate",
        operation_class="test.Op",
        params_json="{}",
        input_refs_json="{}",
        compute_backend="local",
        compute_options_json="{}",
        output_roles_json="[]",
        output_types_json="{}",
    )

    class _DummyOutput:
        def start(self, _fn: object) -> None:
            pass

        def notice(self, _msg: str) -> None:
            pass

        def settled(self, _row: object) -> None:
            pass

    progress = StepProgress(record, _DummyOutput(), "run-1")  # type: ignore[arg-type]
    progress.total = 1
    progress.activity = "running"
    progress.observe_progress(
        0,
        UnitProgress(
            updated_at="2026-12-20T05:00:00Z",
            phase="beam_checkpoint_40",
            current=40,
            total=60,
        ),
    )
    row = progress.row()
    assert "0 / 1 units finished" in row.detail
    assert "beam_checkpoint_40 (40/60)" in row.detail

    progress.observe(0, "accepted")
    row_done = progress.row()
    assert "1 / 1 units finished" in row_done.detail
    assert "beam_checkpoint_40" not in row_done.detail
