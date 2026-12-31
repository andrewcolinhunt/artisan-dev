"""Store inspection stays read-only while explicit repair adopts staged results."""

from __future__ import annotations

import hashlib
from pathlib import Path
from unittest.mock import Mock

import polars as pl
import pytest
from fixtures.candidate_outputs import (
    lookup_prepared_step_hit,
    prepare_scientific,
    publish_prepared_step,
    reuse_prepared_step,
)
from fixtures.curator_steps import DynamicCurator, run_curator
from fixtures.retained_acceptance import commit_receipt
from fixtures.retained_results import retained_case

from artisan.errors import StoreIntegrityError
from artisan.orchestration.engine.retained_step_results import StepUnitFailure
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.schemas.enums import CachePolicy, TablePath
from artisan.schemas.orchestration.step_lifecycle import (
    CancellationAcknowledgement,
    CancellationStatus,
    StepDisposition,
    StepStatus,
)
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.storage.io.repair import (
    RepairReport,
    gc_store,
    inspect_retained_store,
    repair_store,
)
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_store import create_retained_store


@pytest.fixture
def committer(raw_backend_fs) -> RetainedCommitter:
    fs, storage, root = raw_backend_fs
    store = create_retained_store(
        f"{root}/store",
        f"{root}/store/files",
        fs=fs,
        storage_options=storage.delta_storage_options(),
        writer="repair-test",
    )
    try:
        yield store
    finally:
        store.close()


def _inventory(committer: RetainedCommitter) -> dict[str, str]:
    return {
        path: hashlib.sha256(committer.fs.cat_file(path)).hexdigest()
        for path in committer.fs.find(committer.delta_root)
        if not path.endswith("/writer.lock")
    }


def _inspect(committer: RetainedCommitter) -> RepairReport:
    return inspect_retained_store(
        committer, staging_root=f"{committer.delta_root}/staging"
    )


def _step_start(step_run_id: str, step_number: int = 1) -> StepStartRecord:
    return StepStartRecord(
        step_run_id=step_run_id,
        step_number=step_number,
        step_name="produce",
        operation_class="synthetic.Operation",
        params_json="{}",
        input_refs_json="{}",
        compute_backend="local",
        compute_options_json="{}",
        output_roles_json="[]",
        output_types_json="{}",
    )


def test_empty_store_inventory_is_read_only(committer: RetainedCommitter) -> None:
    before = _inventory(committer)
    report = _inspect(committer)
    assert not report.items
    assert not report.blocking
    assert not report.unresolved
    assert _inventory(committer) == before


def test_completed_scientific_reuse_and_curator_steps_report_clean(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    case = retained_case(tmp_path, kind="file")
    results, prepared, receipts = prepare_scientific(committer, case, count=2)
    commit_receipt(committer, receipts[0])
    publish_prepared_step(
        results, prepared, failures={1: StepUnitFailure(error="tool failed")}
    )

    current, second, _ = prepare_scientific(
        committer, case, step_run_id="b" * 32, count=2
    )
    hit = lookup_prepared_step_hit(current, second, CachePolicy.STEP_COMPLETED)
    assert hit is not None
    reuse_prepared_step(current, second, hit)

    run_curator(committer, DynamicCurator)
    reused = run_curator(committer, DynamicCurator, step_number=9, skip_cache=False)
    assert reused.result.disposition == StepDisposition.CACHE_HIT

    before = _inventory(committer)
    report = _inspect(committer)
    assert not report.items
    assert not report.blocking
    assert not report.unresolved
    assert _inventory(committer) == before


def test_running_step_with_all_staged_markers_is_recoverable_and_repaired_on_apply(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    case = retained_case(tmp_path, kind="file")
    _, prepared, _ = prepare_scientific(committer, case, count=2)
    before = _inventory(committer)

    # Dry-run inspection is strictly read-only and marks the step recoverable.
    report = _inspect(committer)
    assert [(item.evidence_id, item.classification) for item in report.items] == [
        (prepared.step_run_id, "recoverable")
    ]
    assert not report.blocking
    assert report.unresolved
    assert _inventory(committer) == before

    # Release writer lock so repair_store(apply=True) can acquire it.
    committer.close()
    repaired = repair_store(
        delta_root=committer.delta_root,
        files_root=committer.files_root,
        staging_root=f"{committer.delta_root}/staging",
        fs=committer.fs,
        storage_options=committer.storage_options,
        apply=True,
    )
    assert not repaired.items
    assert not repaired.unresolved


def test_running_step_with_missing_unit_stays_incomplete_and_fails_closed(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    case = retained_case(tmp_path, kind="file")
    _, prepared, receipts = prepare_scientific(committer, case, count=2)
    # Remove staged marker for unit 1 so unit 1 cannot be adopted.
    Path(receipts[1].done_uri).unlink()

    report = _inspect(committer)
    assert [(item.evidence_id, item.classification) for item in report.items] == [
        (prepared.step_run_id, "incomplete")
    ]
    assert not report.blocking
    assert report.unresolved

    committer.close()
    after = repair_store(
        delta_root=committer.delta_root,
        files_root=committer.files_root,
        staging_root=f"{committer.delta_root}/staging",
        fs=committer.fs,
        storage_options=committer.storage_options,
        apply=True,
    )
    # Unit 0 is adopted, but the step remains non-terminal because unit 1 is unsettled.
    assert [(item.evidence_id, item.classification) for item in after.items] == [
        (prepared.step_run_id, "incomplete")
    ]


def test_corrupt_staged_marker_blocks_repair_without_mutation(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    case = retained_case(tmp_path, kind="file")
    _, prepared, receipts = prepare_scientific(committer, case, count=1)
    Path(receipts[0].done_uri).write_bytes(b"corrupt-json")

    before = _inventory(committer)
    report = _inspect(committer)
    assert report.blocking
    assert [(item.evidence_id, item.classification) for item in report.items] == [
        (prepared.step_run_id, "corrupt")
    ]
    assert _inventory(committer) == before

    committer.close()
    with pytest.raises(StoreIntegrityError, match="blocking findings"):
        repair_store(
            delta_root=committer.delta_root,
            files_root=committer.files_root,
            staging_root=f"{committer.delta_root}/staging",
            fs=committer.fs,
            storage_options=committer.storage_options,
            apply=True,
        )
    assert _inventory(committer) == before


def test_pending_and_unknown_cancellation_ownership_findings(
    committer: RetainedCommitter,
) -> None:
    tracker = RetainedStepTracker(committer, "synthetic-run")
    first = _step_start("a" * 32, step_number=1)
    second = _step_start("b" * 32, step_number=2)
    tracker.create_attempt(first)
    tracker.transition(first.step_run_id, StepStatus.PENDING, StepStatus.RUNNING)
    tracker.record_cancellation(
        first.step_run_id, CancellationAcknowledgement(CancellationStatus.REQUESTED)
    )
    tracker.record_cancellation(
        first.step_run_id, CancellationAcknowledgement(CancellationStatus.UNKNOWN)
    )
    tracker.transition(first.step_run_id, StepStatus.RUNNING, StepStatus.CANCELLED)
    tracker.create_attempt(second)

    before = _inventory(committer)
    report = _inspect(committer)
    assert report.unresolved
    assert {(item.evidence_id, item.classification) for item in report.items} == {
        (first.step_run_id, "unknown_owner"),
        (second.step_run_id, "incomplete"),
    }
    assert _inventory(committer) == before


def test_malformed_lifecycle_history_raises_store_integrity_error(
    committer: RetainedCommitter,
) -> None:
    tracker = RetainedStepTracker(committer, "synthetic-run")
    record = _step_start("a" * 32)
    tracker.create_attempt(record)
    tracker.transition(record.step_run_id, StepStatus.PENDING, StepStatus.RUNNING)
    path = f"{committer.delta_root}/{TablePath.STEPS.value}"
    rows = pl.read_delta(path, storage_options=committer.storage_options)
    rows.with_columns(pl.lit(7).cast(pl.UInt32).alias("state_sequence")).write_delta(
        path, mode="overwrite", storage_options=committer.storage_options
    )
    before = _inventory(committer)
    with pytest.raises(StoreIntegrityError, match="repeats a state_sequence"):
        _inspect(committer)
    assert _inventory(committer) == before


def test_gc_store_sweeps_orphan_carrier_files(
    committer: RetainedCommitter,
) -> None:
    stray_carrier = Path(committer.files_root) / "carriers" / "aa" / ("a" * 32 + ".bin")
    stray_carrier.parent.mkdir(parents=True, exist_ok=True)
    stray_carrier.write_bytes(b"orphaned")
    committer.close()

    report = gc_store(
        delta_root=committer.delta_root,
        files_root=committer.files_root,
        fs=committer.fs,
        storage_options=committer.storage_options,
    )
    assert report.removed_carrier_files == 1
    assert not stray_carrier.exists()


def test_public_inspection_does_not_modify_supported_store(
    committer: RetainedCommitter,
) -> None:
    before = _inventory(committer)
    report = repair_store(
        delta_root=committer.delta_root,
        files_root=committer.files_root,
        staging_root=f"{committer.delta_root}/staging",
        fs=committer.fs,
        storage_options=committer.storage_options,
    )
    assert not report.items
    assert _inventory(committer) == before


@pytest.mark.parametrize("unsupported", ["abandon", "reason", "recover_staging"])
def test_removed_repair_actions_reject_before_storage_access(
    unsupported: str,
    tmp_path: Path,
) -> None:
    fs = Mock()
    with pytest.raises(TypeError, match="unexpected keyword argument"):
        repair_store(
            delta_root=str(tmp_path / "store"),
            staging_root=str(tmp_path / "staging"),
            fs=fs,
            **{unsupported: "unsupported"},
        )
    assert not fs.mock_calls
