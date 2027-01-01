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


def test_gc_dry_run_previews_cascading_removals_without_mutation(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    from fixtures.retained_results import RetainedCase, _derive, boundary_artifact

    from artisan.execution.lineage.graph import OccurrenceGraph
    from artisan.schemas import FileRefArtifact, MetricArtifact, OutputSpec
    from artisan.storage.io.retained_commit import StagedUnitCommit
    from artisan.storage.io.retained_seal import load_done_marker
    from artisan.utils.hashing import compute_content_digest

    # Commit one valid settled unit (protected).
    kept_case = retained_case(tmp_path / "kept", kind="file")
    results, prepared, receipts = prepare_scientific(committer, kept_case, count=1)
    commit_receipt(committer, receipts[0])
    publish_prepared_step(results, prepared)

    # Build a distinct orphan case with unique file + metric bytes not shared by kept_case.
    orphan_file = tmp_path / "orphan_unique.bin"
    orphan_bytes = b"orphan-only-carrier-bytes"
    orphan_file.write_bytes(orphan_bytes)
    graph = OccurrenceGraph()
    seed = graph.add_input("data", boundary_artifact())
    orphan_ref = _derive(
        graph,
        "file",
        FileRefArtifact.draft(
            str(orphan_file),
            compute_content_digest(orphan_bytes),
            len(orphan_bytes),
            8,
            original_name="orphan_unique",
            extension=".bin",
        ).finalize(),
        [seed],
    )
    orphan_metric = _derive(
        graph,
        "metric",
        MetricArtifact.draft({"orphan_only": 99}, "orphan.json", 8).finalize(),
        [seed],
    )
    orphan_projection = graph.project(
        {"file": [orphan_ref], "metric": [orphan_metric]},
        {"file": OutputSpec(), "metric": OutputSpec()},
    )
    orphan_case = RetainedCase(
        orphan_projection,
        {seed: graph.nodes[seed].artifact},
        {
            item.address: graph.nodes[item.address].artifact
            for item in orphan_projection.occurrences
            if item.address != seed
        },
    )
    _, orphan_prepared, orphan_receipts = prepare_scientific(
        committer, orphan_case, step_run_id="c" * 32, step_number=8, count=1
    )

    # Stop right before Phase 4 so orphan provenance, artifact rows, and carrier exist
    # without a settled row in orchestration/units.
    def stop_before_units(stage: str, _table_path: str | None) -> None:
        if stage == "phase3_provenance":
            msg = "simulated crash before units"
            raise RuntimeError(msg)

    committer._checkpoint = stop_before_units
    try:
        marker = load_done_marker(orphan_receipts[0].done_uri)
        with pytest.raises(RuntimeError, match="simulated crash before units"):
            committer.commit_completed_batch(
                [
                    StagedUnitCommit(
                        done_uri=orphan_receipts[0].done_uri,
                        marker=marker,
                        boundary_artifacts=orphan_case.boundary,
                    )
                ]
            )
    finally:
        committer._checkpoint = None

    # Mark the orphan step terminal (failed) so GC is permitted to run.
    RetainedStepTracker(committer, "synthetic-pipeline").transition(
        orphan_prepared.step_run_id,
        StepStatus.RUNNING,
        StepStatus.FAILED,
    )

    # Add a stray carrier file and stray temp files (both outside and inside carriers/).
    stray_carrier = Path(committer.files_root) / "carriers" / "bb" / ("b" * 32 + ".bin")
    stray_carrier.parent.mkdir(parents=True, exist_ok=True)
    stray_carrier.write_bytes(b"stray-carrier")
    stray_tmp_root = Path(committer.files_root) / ".tmp-root-artifact"
    stray_tmp_root.write_bytes(b"temp-1")
    stray_tmp_carriers = Path(committer.files_root) / "carriers" / ".tmp-carrier"
    stray_tmp_carriers.write_bytes(b"temp-2")

    delta_root = Path(committer.delta_root)
    files_root = Path(committer.files_root)
    fs = committer.fs
    storage_options = committer.storage_options
    committer.close()

    def _snapshot_tree(root: Path) -> dict[str, str]:
        return {
            str(p.relative_to(root)): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sorted(root.rglob("*"))
            if p.is_file()
        }

    before_delta = _snapshot_tree(delta_root)
    before_files = _snapshot_tree(files_root)

    preview = gc_store(
        delta_root=delta_root,
        files_root=files_root,
        fs=fs,
        storage_options=storage_options,
        vacuum=True,
        dry_run=True,
    )
    assert preview.removed_provenance_rows > 0
    assert preview.removed_artifact_rows > 0
    assert preview.removed_carrier_files == 2  # orphan carrier + stray carrier
    assert preview.removed_temp_files == 2
    assert preview.vacuumed_tables == ()
    assert _snapshot_tree(delta_root) == before_delta
    assert _snapshot_tree(files_root) == before_files
    assert stray_carrier.exists()
    assert stray_tmp_root.exists()
    assert stray_tmp_carriers.exists()

    actual = gc_store(
        delta_root=delta_root,
        files_root=files_root,
        fs=fs,
        storage_options=storage_options,
        vacuum=False,
        dry_run=False,
    )
    assert actual == preview
    assert not stray_carrier.exists()
    assert not stray_tmp_root.exists()
    assert not stray_tmp_carriers.exists()

    after_preview = gc_store(
        delta_root=delta_root,
        files_root=files_root,
        fs=fs,
        storage_options=storage_options,
        dry_run=True,
    )
    assert after_preview.removed_provenance_rows == 0
    assert after_preview.removed_artifact_rows == 0
    assert after_preview.removed_carrier_files == 0
    assert after_preview.removed_temp_files == 0


def test_gc_dry_run_still_refuses_active_steps(committer: RetainedCommitter) -> None:
    tracker = RetainedStepTracker(committer, "synthetic-run")
    tracker.create_attempt(_step_start("e" * 32, step_number=1))
    with pytest.raises(StoreIntegrityError, match="pending or running"):
        committer.gc(dry_run=True)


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
