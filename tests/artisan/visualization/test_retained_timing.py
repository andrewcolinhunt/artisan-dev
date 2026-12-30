"""Timing observes exact outer membership without inventing child executions."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

import polars as pl
import pytest
from fixtures.candidate_outputs import (
    external_case,
    lookup_prepared_step_hit,
    prepare_scientific,
    publish_prepared_step,
    reuse_prepared_step,
)
from fixtures.pipeline_store import pipeline_store
from fixtures.retained_acceptance import commit_receipt
from fixtures.retained_results import retained_case

from artisan.errors import StoreIntegrityError
from artisan.execution.recording.delivery_diagnostics import (
    _path,
    publish_delivery_diagnostics,
)
from artisan.operations.curator import Merge
from artisan.operations.examples import DataGenerator, DataTransformer
from artisan.orchestration import PipelineManager
from artisan.orchestration.engine.retained_step_results import StepUnitFailure
from artisan.schemas.enums import CachePolicy, FailurePolicy, TablePath
from artisan.schemas.execution.assignment import StagedDelivery
from artisan.schemas.execution.command_record import CommandRecording
from artisan.schemas.execution.delivery_diagnostics import (
    DeliveryDiagnostics,
    InvocationDiagnostic,
)
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.execution.store_snapshot import StoreSnapshot
from artisan.storage.io.retained_commit import RetainedCommitter, ReusedUnitCommit
from artisan.storage.io.retained_store import create_retained_store
from artisan.utils.hashing import canonical_json_bytes
from artisan.utils.path import uri_join
from artisan.visualization import retained_timing
from artisan.visualization.retained_timing import read_retained_timings
from artisan.visualization.timing import PipelineTimings

_STATS = ("phase", "mean", "std", "min", "max", "observed_count", "total_count")


@pytest.fixture
def committer(tmp_path: Path) -> RetainedCommitter:
    return create_retained_store(
        str(tmp_path / "store"),
        str(tmp_path / "files"),
        fs=StorageConfig().filesystem(),
    )


def _accepted(committer: RetainedCommitter, scratch: Path) -> StagedDelivery:
    results, admission, receipts = prepare_scientific(committer, external_case(scratch))
    commit_receipt(committer, receipts[0])
    publish_prepared_step(results, admission)
    return receipts[0]


def _invocation(identity: str) -> InvocationDiagnostic:
    recording = CommandRecording.model_validate(
        {
            "status": "complete",
            "missing_invocations": [],
            "omitted_commands": 0,
            "omitted_missing_invocations": 0,
            "unavailable_reason": None,
            "commands": [
                {
                    "invocation": 0,
                    "sequence": 0,
                    "location": "local",
                    "requested_argv": ["tool"],
                    "argv": ["tool"],
                    "cwd": "/work",
                    "tool": None,
                    "environment": {
                        "type": "native",
                        "identity": {},
                        "variable_names": [],
                    },
                    "outcome": "succeeded",
                    "returncode": 0,
                    "redacted_fields": [],
                    "required_environment": [],
                    "launch_seconds": 0.123456789,
                }
            ],
        }
    )
    return InvocationDiagnostic(
        invocation_id=identity,
        call_path=(identity,),
        operation_name="leaf",
        operation_version="1",
        succeeded=True,
        cleanup="closed",
        duration_seconds=0.25,
        timings={"execute": 0.2},
        command_recording=recording,
        tool_output=None,
        phase=None,
        error=None,
    )


def _diagnostic(
    receipt: StagedDelivery,
    *,
    groups: tuple[InvocationDiagnostic, ...] = (),
    omitted: int = 0,
) -> DeliveryDiagnostics:
    return DeliveryDiagnostics(
        timestamp_start=datetime(2024, 1, 1, tzinfo=UTC),
        delivery=receipt.delivery,
        outcome="success",
        cleanup="closed",
        duration_seconds=0.75,
        invocations=groups,
        omitted_invocations=omitted,
        phase=None,
        call_path=(),
        error=None,
    )


def _publish(committer: RetainedCommitter, diagnostic: DeliveryDiagnostics) -> None:
    publish_delivery_diagnostics(
        diagnostic, delta_root=committer.delta_root, fs=committer.fs
    )


def test_absent_and_observed_empty_timings_keep_outer_identity_and_nullable_values(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    receipt = _accepted(committer, tmp_path)
    absent = read_retained_timings(committer, pipeline_run_id="synthetic-pipeline")
    frame = absent.execution_timings(7)
    assert frame["execution_run_id"].to_list() == [receipt.delivery.delivery_id]
    assert frame["duration_seconds"].to_list() == [None]
    assert frame["diagnostics_status"].to_list() == ["unavailable"]
    assert absent.execution_stats(7).is_empty()
    commands = absent.command_timings(7)
    assert commands["entry_type"].to_list() == ["delivery_coverage"]
    assert commands["coverage_status"].to_list() == ["unavailable"]
    assert commands["omitted_invocations"].to_list() == [None]
    _publish(committer, _diagnostic(receipt))
    present = read_retained_timings(committer)
    assert present.execution_timings(7)["duration_seconds"].to_list() == [0.75]
    assert present.command_timings(7)["coverage_status"].to_list() == ["complete"]
    assert present.command_timings(7)["omitted_invocations"].to_list() == [0]
    assert present.data["steps"][0]["executions"][0]["invocations"] == []


def _stats(timings: PipelineTimings) -> list[dict[str, Any]]:
    return [
        {"step_number": step["step_number"], **row}
        for step in timings.data["steps"]
        if step["executions"]
        for row in timings.execution_stats(step["step_number"])
        .select(_STATS)
        .sort("phase")
        .to_dicts()
    ]


def test_a_stored_creator_and_curator_have_phases_stats_and_bars(
    tmp_path: Path,
) -> None:
    with PipelineManager.create(
        "timed",
        str(tmp_path / "store"),
        str(tmp_path / "staging"),
        working_root=str(tmp_path / "work"),
    ) as pipeline:
        source = pipeline.run(DataGenerator, params={"count": 2, "seed": 1})
        rescaled = pipeline.run(
            DataTransformer,
            inputs={"dataset": source.output("datasets")},
            batch_strategy={"artifacts_per_unit": 1},
        )
        pipeline.run(
            Merge, inputs=[source.output("datasets"), rescaled.output("dataset")]
        )
        store = pipeline_store(pipeline)

    timings = PipelineTimings.from_delta(store.delta_root)
    creator, curator = timings.execution_timings(1), timings.execution_timings(2)
    assert creator.height == 2
    assert curator.height == 1
    phases = {"setup", "preprocess", "execute", "postprocess"}
    assert phases <= set(creator.columns)
    assert phases & set(curator.columns) == {"execute"}
    assert {row["step_number"] for row in _stats(timings)} == {0, 1, 2}
    assert timings.command_timings(2)["entry_type"].to_list() == ["empty_recording"]

    axes = timings.plot_execution_stats().axes[0]
    assert not axes.texts
    ends = [0.0] * 3
    for bars in axes.containers:
        ends = [end + bar.get_width() for end, bar in zip(ends, bars, strict=True)]
    assert all(end > 0 for end in ends)


def test_plot_marks_a_step_whose_executions_miss_a_phase(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    results, admission, receipts = prepare_scientific(
        committer, retained_case(tmp_path, kind="alias"), count=2
    )
    for receipt in receipts:
        commit_receipt(committer, receipt)
    publish_prepared_step(results, admission)
    _publish(committer, _diagnostic(receipts[0], groups=(_invocation("only"),)))
    timings = read_retained_timings(committer)
    (row,) = _stats(timings)
    assert (row["observed_count"], row["total_count"]) == (1, 2)
    axes = timings.plot_execution_stats().axes[0]
    assert [text.get_text() for text in axes.texts] == ["Timing unavailable"]


def test_phases_sum_nested_invocations_that_keep_their_groups_and_commands(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    receipt = _accepted(committer, tmp_path)
    _publish(
        committer,
        _diagnostic(
            receipt, groups=(_invocation("second"), _invocation("first")), omitted=1
        ),
    )
    carriers = [
        path for path in Path(committer.files_root).rglob("*") if path.is_file()
    ]
    assert len(carriers) == 1
    carriers[0].unlink()
    result = read_retained_timings(committer)
    frame = result.execution_timings(7)
    assert frame.height == 1
    assert frame["execute"].to_list() == [0.4]
    assert result.execution_stats(7)["mean"].to_list() == [0.4]
    invocations = result.data["steps"][0]["executions"][0]["invocations"]
    assert [item["invocation_id"] for item in invocations] == ["second", "first"]
    assert [item["timings"] for item in invocations] == [{"execute": 0.2}] * 2
    commands = result.command_timings(7)
    assert commands["invocation_id"].to_list() == ["second", "first", None]
    assert commands["sequence"].to_list() == [0, 0, None]
    assert commands["invocation"].to_list() == [0, 0, None]
    assert commands["entry_type"].to_list() == [
        "command",
        "command",
        "delivery_coverage",
    ]
    assert commands["launch_seconds"].to_list() == [0.123456789, 0.123456789, None]
    assert commands["omitted_invocations"].to_list() == [1, 1, 1]
    assert "argv" not in commands.columns


@pytest.mark.parametrize("whole", [False, True])
def test_cache_selection_never_adds_historical_worker_duration(
    committer: RetainedCommitter, tmp_path: Path, whole: bool
) -> None:
    case = retained_case(tmp_path, kind="alias")
    results, admission, receipts = prepare_scientific(committer, case, count=2)
    commit_receipt(committer, receipts[0])
    publish_prepared_step(
        results, admission, failures={1: StepUnitFailure(error="failed sibling")}
    )
    _publish(committer, _diagnostic(receipts[0], groups=(_invocation("only"),)))
    first = read_retained_timings(committer)
    assert first.execution_timings(7)["execute"].to_list() == [0.2]
    current, admitted, _ = prepare_scientific(
        committer, case, step_run_id="b" * 32, count=2 if whole else 1
    )
    if whole:
        hit = lookup_prepared_step_hit(current, admitted, CachePolicy.STEP_COMPLETED)
        assert hit is not None
        reuse_prepared_step(current, admitted, hit)
    else:
        attempt = admitted.assignments[0].attempt
        unit = admitted.units[0]
        committer.commit_reused_batch(
            [
                ReusedUnitCommit(
                    unit_id=uuid4().hex,
                    pipeline_run_id=admitted.pipeline_run_id,
                    step_run_id=admitted.step_run_id,
                    step_number=admitted.step_number,
                    unit_index=0,
                    match_key=attempt.match_key,
                    recipe_digest=attempt.recipe_digest,
                    software_digest=attempt.software_digest,
                    software_cacheable=attempt.software_cacheable,
                    source_unit_id=receipts[0].delivery.delivery_id,
                    target_boundary=unit.boundary,
                    assignment_id=attempt.assignment.assignment_id,
                    input_roles=tuple(g.role for g in unit.boundary.boundary_inputs),
                    output_roles=tuple(o.role for o in admitted.recipe.outputs),
                )
            ]
        )
        publish_prepared_step(current, admitted)
    timing = read_retained_timings(committer)
    assert timing.execution_timings(7).is_empty()
    assert timing.command_timings(7).is_empty()
    assert _stats(timing) == []


def test_pending_retry_masks_timing_without_reading_older_diagnostics(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    _accepted(committer, tmp_path)
    prepare_scientific(
        committer,
        retained_case(tmp_path, kind="alias"),
        step_run_id="b" * 32,
        admit=False,
    )
    with pytest.raises(ValueError, match="No usable terminal"):
        read_retained_timings(committer)


def test_failed_outer_step_excludes_its_successful_unit_observation(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    results, admission, receipts = prepare_scientific(
        committer,
        retained_case(tmp_path, kind="alias"),
        count=2,
        failure_policy=FailurePolicy.FAIL_FAST,
    )
    commit_receipt(committer, receipts[0])
    publish_prepared_step(
        results,
        admission,
        failures={1: StepUnitFailure(error="failed sibling")},
    )
    _publish(committer, _diagnostic(receipts[0]))

    with pytest.raises(ValueError, match="No usable terminal"):
        read_retained_timings(committer)


def test_timing_lifecycle_and_sources_use_one_proof_and_next_call_is_fresh(
    committer: RetainedCommitter, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    receipt = _accepted(committer, tmp_path)
    capture = committer.capture_snapshot
    calls = 0

    def counted() -> StoreSnapshot:
        nonlocal calls
        calls += 1
        return capture()

    monkeypatch.setattr(committer, "capture_snapshot", counted)
    observations = retained_timing._observations
    appended = False

    def append_pending(
        store: RetainedCommitter, member: retained_timing.ExecutionMembership
    ) -> dict[str, Any]:
        nonlocal appended
        observed = observations(store, member)
        if not appended:
            appended = True
            path = uri_join(store.delta_root, TablePath.STEPS.value)
            pending = (
                pl.read_delta(path)
                .filter(pl.col("state_sequence") == 0)
                .with_columns(
                    pl.lit("b" * 32).alias("step_run_id"),
                    pl.lit(datetime.now(UTC)).alias("timestamp"),
                )
            )
            pending.write_delta(path, mode="append")
        return observed

    monkeypatch.setattr(retained_timing, "_observations", append_pending)
    result = read_retained_timings(committer)
    assert result.execution_timings(7)["execution_run_id"].to_list() == [
        receipt.delivery.delivery_id
    ]
    assert calls == 1
    with pytest.raises(ValueError, match="No usable terminal"):
        read_retained_timings(committer)
    assert calls == 2


@pytest.mark.parametrize("tamper", ["owner", "malformed"])
def test_present_diagnostics_must_match_exact_source(
    committer: RetainedCommitter, tmp_path: Path, tamper: str
) -> None:
    receipt = _accepted(committer, tmp_path)
    diagnostic = _diagnostic(receipt)
    _publish(committer, diagnostic)
    if tamper == "owner":
        diagnostic = diagnostic.model_copy(
            update={
                "delivery": diagnostic.delivery.model_copy(
                    update={"delivery_id": "e" * 32}
                )
            }
        )
    committer.fs.pipe_file(
        _path(committer.delta_root, receipt.delivery),
        b"sensitive malformed bytes"
        if tamper == "malformed"
        else canonical_json_bytes(diagnostic.model_dump(mode="json")),
    )
    with pytest.raises(StoreIntegrityError) as error:
        read_retained_timings(committer)
    assert "sensitive" not in str(error.value)


def test_accepted_source_keeps_postseal_infrastructure_timing(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    receipt = _accepted(committer, tmp_path)
    observed = _diagnostic(receipt).model_copy(
        update={"outcome": "infrastructure", "error": "reply transport failed"}
    )
    _publish(committer, observed)
    timing = read_retained_timings(committer)
    assert timing.execution_timings(7)["duration_seconds"].to_list() == [0.75]
