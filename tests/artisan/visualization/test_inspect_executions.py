"""Tests for ``inspect_executions`` outer execution membership reader."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest
from fixtures.candidate_outputs import prepare_scientific
from fixtures.retained_inspection import commit_inspection_attempt, inspection_store
from fixtures.retained_readers import lookup_step_hit
from fixtures.retained_results import retained_case

from artisan.errors import OutcomeSelectionError
from artisan.execution.recording.delivery_diagnostics import (
    publish_delivery_diagnostics,
)
from artisan.schemas.enums import CachePolicy
from artisan.schemas.execution.assignment import DeliveryIdentity
from artisan.schemas.execution.delivery_diagnostics import (
    DeliveryDiagnostics,
    ExecutionResourcesObservation,
)
from artisan.schemas.execution.gpu import ObservedGPUHost
from artisan.storage.io.step_result_plan import StepUnitFailure
from artisan.visualization import inspect_executions


def test_inspect_executions_covers_succeeded_failed_cached_and_telemetry(
    tmp_path: Path,
) -> None:
    root = tmp_path / "delta"
    committer = inspection_store(root)
    case = retained_case(tmp_path, kind="alias")
    source, admission, receipts = prepare_scientific(committer, case, count=3)
    committer.accept(receipts[0])
    failed = DeliveryIdentity.new(admission.assignments[1].attempt)
    source.publish_step_result(
        admission.step_run_id,
        failures={
            1: StepUnitFailure(error="scientific failure", failed_delivery=failed),
            2: StepUnitFailure(error="crashed without delivery"),
        },
    )

    gpu_host = ObservedGPUHost(
        device_count=1,
        driver_version="550.90.07",
        device_models=("NVIDIA H100-80GB",),
        libcuda_sha256="1" * 64,
        nvidia_smi_sha256="2" * 64,
        ptxjit_sha256="3" * 64,
        shell_sha256="4" * 64,
    )
    resources = ExecutionResourcesObservation(
        provider="modal",
        milli_cpu=4000,
        memory_mb=16384,
        gpu_count=1,
        gpu_type="H100",
        timeout_seconds=3600,
        image_id="im-abc123",
    )
    publish_delivery_diagnostics(
        DeliveryDiagnostics(
            delivery=receipts[0].delivery,
            timestamp_start=datetime(2026, 1, 1, tzinfo=UTC),
            seal_digest=receipts[0].seal_digest,
            outcome="success",
            cleanup="closed",
            duration_seconds=2.5,
            invocations=(),
            omitted_invocations=0,
            phase=None,
            call_path=(),
            error=None,
            gpu_host=gpu_host,
            execution_resources=resources,
        ),
        delta_root=committer.delta_root,
        fs=committer.fs,
    )

    df = inspect_executions(root, pipeline_run_id="synthetic-pipeline")
    assert df.height == 2
    ok_row, fail_row = df.to_dicts()
    assert ok_row["execution_run_id"] == receipts[0].delivery.delivery_id
    assert ok_row["status"] == "succeeded"
    assert ok_row["cache_hit"] is False
    assert ok_row["unit_index"] == 0
    assert ok_row["outcome"] == "success"
    assert ok_row["duration_seconds"] == 2.5
    assert ok_row["diagnostics_status"] == "complete"
    assert ok_row["gpu_host"]["driver_version"] == "550.90.07"
    assert ok_row["gpu_host"]["device_models"] == ["NVIDIA H100-80GB"]
    assert ok_row["execution_resources"]["gpu_type"] == "H100"

    assert fail_row["execution_run_id"] == failed.delivery_id
    assert fail_row["status"] == "failed"
    assert fail_row["cache_hit"] is False
    assert fail_row["unit_index"] == 1
    assert fail_row["outcome"] == "science"
    assert fail_row["diagnostics_status"] == "unavailable"
    assert fail_row["gpu_host"] is None
    assert fail_row["execution_resources"] is None

    # Whole-step reuse preserves both succeeded and failed outer executions with cache_hit=True
    reused_tracker, reused_admission, _ = prepare_scientific(
        committer, case, step_run_id="b" * 32, count=3
    )
    hit = lookup_step_hit(
        reused_tracker, reused_admission.step_run_id, CachePolicy.STEP_COMPLETED
    )
    assert hit is not None
    reused_tracker.reuse(hit)

    reused_df = inspect_executions(root, pipeline_run_id="synthetic-pipeline")
    assert reused_df["execution_run_id"].to_list() == [
        receipts[0].delivery.delivery_id,
        failed.delivery_id,
    ]
    assert reused_df["status"].to_list() == ["succeeded", "failed"]
    assert reused_df["cache_hit"].to_list() == [True, True]


def test_inspect_executions_selectors_and_errors(tmp_path: Path) -> None:
    root = tmp_path / "delta"
    inspection_store(root)

    empty = inspect_executions(root)
    assert empty.is_empty()
    assert "execution_run_id" in empty.columns
    assert "gpu_host" in empty.columns
    assert "execution_resources" in empty.columns

    old_step, old_exec = commit_inspection_attempt(
        root, run_id="run-1", number=0, name="gen", status="succeeded"
    )
    _, new_exec = commit_inspection_attempt(
        root, run_id="run-1", number=0, name="gen", status="succeeded"
    )
    _, step1_exec = commit_inspection_attempt(
        root, run_id="run-1", number=1, name="score", status="failed"
    )

    # Latest run default & step filtering
    assert inspect_executions(root)["execution_run_id"].to_list() == [
        new_exec,
        step1_exec,
    ]
    assert inspect_executions(root, step_name="score")[
        "execution_run_id"
    ].to_list() == [step1_exec]
    assert inspect_executions(root, step_number=0)["execution_run_id"].to_list() == [
        new_exec
    ]
    assert inspect_executions(root, step_run_id=old_step)[
        "execution_run_id"
    ].to_list() == [old_exec]
    assert inspect_executions(
        root, pipeline_run_id="run-1", step_name="missing"
    ).is_empty()

    with pytest.raises(ValueError, match="nonempty"):
        inspect_executions(root, pipeline_run_id="")
    with pytest.raises(OutcomeSelectionError, match="step_run_id"):
        inspect_executions(root, step_run_id="a" * 32)
