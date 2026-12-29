"""Unit tests for staged seal scanning, location checks, and adoption."""

from __future__ import annotations

import errno
import fcntl
import os
import shutil
from pathlib import Path

import pytest
from fixtures.candidate_outputs import external_case, prepare_scientific
from fixtures.retained_acceptance import open_committer
from fixtures.retained_results import retained_case
from fsspec.implementations.local import LocalFileSystem

from artisan.errors import StoreIntegrityError
from artisan.schemas.execution.assignment import (
    DeliveryIdentity,
    SealedDelivery,
    SuccessfulDelivery,
)
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_seal import (
    RETAINED_SEAL_FILENAME,
    normalize_local_staging_root,
    stage_retained_result,
    validate_staged_delivery_location,
)
from artisan.storage.io.retained_store import create_retained_store, open_retained_store
from artisan.storage.io.seal_adoption import (
    adopt_step_seals,
    reconstruct_infrastructure_error,
    scan_staging_seals,
    summarize_step_units,
)
from artisan.storage.io.step_infrastructure_error import (
    publish_step_infrastructure_error,
    read_step_infrastructure_error,
)
from artisan.utils.hashing import compute_content_digest
from artisan.utils.path import uri_join


def _locked_committer(tmp_path: Path) -> RetainedCommitter:
    fs = LocalFileSystem()
    return create_retained_store(
        str(tmp_path / "delta"),
        str(tmp_path / "files"),
        fs=fs,
        writer="test writer",
    )


def _stage_into(
    committer: RetainedCommitter,
    staging_root: Path,
    case,
    attempt,
) -> SealedDelivery:
    return stage_retained_result(
        str(staging_root),
        SuccessfulDelivery(
            delivery=DeliveryIdentity.new(attempt),
            computation_complete=True,
            cleanup_complete=True,
            read_beyond_inputs=False,
        ),
        case.projection,
        case.artifacts,
        fs=committer.fs,
    )


def test_validate_staged_delivery_location_rejects_mismatches_and_symlinks(
    tmp_path: Path,
) -> None:
    committer = _locked_committer(tmp_path)
    try:
        staging = tmp_path / "staging"
        case = retained_case(tmp_path / "case", kind="alias")
        _, admission, _ = prepare_scientific(committer, case, count=1)
        receipt = _stage_into(
            committer, staging, case, admission.assignments[0].attempt
        )
        normalized = normalize_local_staging_root(str(staging), committer.fs)

        # Valid location passes.
        validate_staged_delivery_location(receipt, normalized)

        # Wrong seal URI fails.
        wrong_uri = receipt.model_copy(
            update={"seal_uri": str(staging / "other" / RETAINED_SEAL_FILENAME)}
        )
        with pytest.raises(ValueError, match="outside the configured staging root"):
            validate_staged_delivery_location(wrong_uri, normalized)

        # Symlinked delivery folder fails.
        outside = tmp_path / "outside"
        delivery_id = receipt.delivery.delivery_id
        shutil.move(str(staging / delivery_id), str(outside))
        os.symlink(outside, staging / delivery_id)
        with pytest.raises(ValueError, match="outside the configured staging root"):
            validate_staged_delivery_location(receipt, normalized)

        # Symlinked seal file fails.
        (staging / delivery_id).unlink()
        shutil.move(str(outside), str(staging / delivery_id))
        real_seal = tmp_path / "real-seal.json"
        shutil.move(str(staging / delivery_id / RETAINED_SEAL_FILENAME), str(real_seal))
        os.symlink(real_seal, staging / delivery_id / RETAINED_SEAL_FILENAME)
        with pytest.raises(ValueError, match="outside the configured staging root"):
            validate_staged_delivery_location(receipt, normalized)
    finally:
        committer.close()


def test_scan_staging_seals_scans_one_level_and_handles_missing_root(
    tmp_path: Path,
) -> None:
    fs = LocalFileSystem()
    missing = tmp_path / "does-not-exist"
    empty = scan_staging_seals(str(missing), fs=fs)
    assert not empty.by_attempt
    assert not empty.invalid_by_step
    assert not empty.unreadable

    committer = _locked_committer(tmp_path)
    try:
        staging = tmp_path / "staging"
        case = retained_case(tmp_path / "case", kind="alias")
        _, admission, _ = prepare_scientific(committer, case, count=1)
        receipt = _stage_into(
            committer, staging, case, admission.assignments[0].attempt
        )
        # Put another seal two levels deep; 1-level scan must ignore it.
        nested = staging / "nested" / "deep"
        shutil.copytree(staging / receipt.delivery.delivery_id, nested)
        index = scan_staging_seals(str(staging), fs=fs)
        matches = index.by_attempt[admission.assignments[0].attempt]
        assert len(matches) == 1
        assert matches[0].seal_uri == receipt.seal_uri
    finally:
        committer.close()


def test_adopt_step_seals_refuses_without_real_writer_lock(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fs = LocalFileSystem()
    storage = StorageConfig()
    # Read-only committer (writer=None) has holds_writer_lock == False.
    unlocked = open_committer(str(tmp_path / "delta"), fs, storage, initialize=True)
    assert not unlocked.holds_writer_lock
    staging = tmp_path / "staging"
    case = retained_case(tmp_path / "case", kind="alias")
    _, admission, _ = prepare_scientific(unlocked, case, count=1)
    _stage_into(unlocked, staging, case, admission.assignments[0].attempt)
    result = adopt_step_seals(unlocked, admission, str(staging))
    assert result.adopted_units == 0
    assert result.refused_seals == ()
    state = unlocked.journal.state(admission.assignments[0].attempt.assignment)
    assert state is not None
    assert state.winner is None

    # Unsupported flock also leaves holds_writer_lock == False and refuses adoption.
    def reject_flock(*_args: object) -> None:
        raise OSError(errno.ENOLCK, os.strerror(errno.ENOLCK))

    monkeypatch.setattr(fcntl, "flock", reject_flock)
    no_lock = open_retained_store(
        unlocked.delta_root, unlocked.files_root, fs=fs, writer="no-flock"
    )
    try:
        assert no_lock.writer is not None
        assert not no_lock.writer.lock_held
        assert not no_lock.holds_writer_lock
        result = adopt_step_seals(no_lock, admission, str(staging))
        assert result.adopted_units == 0
        state = no_lock.journal.state(admission.assignments[0].attempt.assignment)
        assert state is not None
        assert state.winner is None
    finally:
        no_lock.close()


def test_adopt_step_seals_catches_copied_seal_in_second_folder_as_duplicate(
    tmp_path: Path,
) -> None:
    committer = _locked_committer(tmp_path)
    try:
        staging = tmp_path / "staging"
        case = retained_case(tmp_path / "case", kind="alias")
        _, admission, _ = prepare_scientific(committer, case, count=1)
        receipt = _stage_into(
            committer, staging, case, admission.assignments[0].attempt
        )
        # Copy seal into a second folder whose name does NOT match delivery_id.
        copied_dir = staging / "copied-folder"
        shutil.copytree(staging / receipt.delivery.delivery_id, copied_dir)

        result = adopt_step_seals(committer, admission, str(staging))
        assert result.adopted_units == 0
        assert len(result.refused_seals) == 2
        joined = " ".join(result.refused_seals)
        assert receipt.delivery.delivery_id in joined
        assert "copied-folder" in joined
        state = committer.journal.state(admission.assignments[0].attempt.assignment)
        assert state is not None
        assert state.winner is None
    finally:
        committer.close()


def test_adopt_step_seals_refuses_damaged_file_damaged_manifest_and_damaged_input(
    tmp_path: Path,
) -> None:
    committer = _locked_committer(tmp_path)
    try:
        staging = tmp_path / "staging"
        case = external_case(tmp_path / "case")
        _, admission, _ = prepare_scientific(committer, case, count=3)

        # Unit 0: valid seal
        r0 = _stage_into(committer, staging, case, admission.assignments[0].attempt)
        # Unit 1: damaged staged carrier file
        r1 = _stage_into(committer, staging, case, admission.assignments[1].attempt)
        d1_dir = staging / r1.delivery.delivery_id
        for item in d1_dir.iterdir():
            if item.name != RETAINED_SEAL_FILENAME and item.suffix != ".parquet":
                item.write_bytes(b"tampered-carrier-bytes")
                break
        # Unit 2: damaged retained-result.json manifest
        r2 = _stage_into(committer, staging, case, admission.assignments[2].attempt)
        (staging / r2.delivery.delivery_id / RETAINED_SEAL_FILENAME).write_bytes(
            b"not-valid-json"
        )

        result = adopt_step_seals(committer, admission, str(staging))
        assert result.adopted_units == 1
        assert len(result.refused_seals) == 2
        joined = " ".join(result.refused_seals)
        assert r1.delivery.delivery_id in joined
        assert r2.delivery.delivery_id in joined
        assert committer.journal.state(
            admission.assignments[0].attempt.assignment
        ).winner == (committer.journal.require_winner(r0))
        assert (
            committer.journal.state(admission.assignments[1].attempt.assignment).winner
            is None
        )
        assert (
            committer.journal.state(admission.assignments[2].attempt.assignment).winner
            is None
        )

        # Unit 3 (separate step with inputs_by_reference=True): damaged stored input!
        from fixtures.retained_acceptance import boundary_projection
        from fixtures.retained_results import RetainedCase, _derive

        from artisan.execution.lineage.graph import OccurrenceGraph
        from artisan.schemas.artifact.metric import MetricArtifact
        from artisan.schemas.execution.assignment import (
            AssignmentAttempt,
            AssignmentIdentity,
        )
        from artisan.schemas.execution.step_admission import StepAdmission
        from artisan.schemas.specs.output_spec import OutputSpec
        from artisan.storage.core.fixed_store_view import capture_store_view
        from artisan.storage.io.admission import publish_reference_admission

        stored_file_ref = next(iter(case.artifacts.values()))
        derived_metric = MetricArtifact.draft({"score": 1.0}, "derived", 8).finalize()
        ref_graph = OccurrenceGraph()
        ref_in = ref_graph.add_input("data", stored_file_ref)
        ref_out = _derive(ref_graph, "produce", derived_metric, [ref_in])
        ref_case = RetainedCase(
            ref_graph.project({"data": [ref_out]}, {"data": OutputSpec()}),
            {ref_in: stored_file_ref},
            {ref_out: derived_metric},
        )
        ref_boundary = boundary_projection(ref_case)
        ref_recipe = ref_case.recipe.model_copy(
            update={
                "definition": ref_case.recipe.definition.model_copy(
                    update={"kind": "curator"}
                )
            }
        )
        ref_step_id = "b" * 32
        ref_attempt = AssignmentAttempt(
            assignment=AssignmentIdentity(step_run_id=ref_step_id, unit_index=0),
            attempt=0,
            generation=0,
            recipe_digest=ref_recipe.digest,
            software_digest="c" * 64,
            software_cacheable=True,
            input_context_digest=ref_boundary.input_context_digest,
        )
        with committer._read_snapshot() as read:
            ref_admission_ref = publish_reference_admission(
                ref_attempt,
                ref_recipe,
                ref_boundary,
                step_number=8,
                delta_root=committer.delta_root,
                fs=committer.fs,
                verify_stored=read.require_stored,
                view=capture_store_view(read),
            )
        committer.journal.admit(
            ref_attempt, admission_digest=ref_admission_ref.record_digest
        )
        ref_step_admission = StepAdmission(
            step_run_id=ref_step_id,
            step_number=8,
            recipe=ref_recipe,
            software_digest="c" * 64,
            assignments=(ref_admission_ref,),
        )
        ref_receipt = _stage_into(committer, staging, ref_case, ref_attempt)
        managed_files = sorted(
            path for path in (tmp_path / "files").rglob("*") if path.is_file()
        )
        assert managed_files
        managed_files[0].write_bytes(b"corrupted-stored-input")
        ref_result = adopt_step_seals(committer, ref_step_admission, str(staging))
        assert ref_result.adopted_units == 0
        assert any(
            ref_receipt.delivery.delivery_id in item
            and "Selected full carrier changed" in item
            for item in ref_result.refused_seals
        )
        ref_state = committer.journal.state(ref_attempt.assignment)
        assert ref_state is not None
        assert ref_state.winner is None
    finally:
        committer.close()


def test_adopt_step_seals_clears_cached_proofs_before_reading_journal(
    tmp_path: Path,
) -> None:
    committer = _locked_committer(tmp_path)
    try:
        staging = tmp_path / "staging"
        case = retained_case(tmp_path / "case", kind="alias")
        _, admission, _ = prepare_scientific(committer, case, count=1)
        attempt = admission.assignments[0].attempt
        _stage_into(committer, staging, case, attempt)
        # Warm committer's journal watermark before an external writer cancels the unit.
        assert (
            committer.journal.state(attempt.assignment, use_watermark=True) is not None
        )
        assert committer.journal._verified_journal is not None

        # Simulate another committer instance cancelling the unit on disk.
        other = open_committer(
            committer.delta_root,
            committer.fs,
            StorageConfig(),
            initialize=False,
        )
        other.journal.cancel(attempt, reason="cancelled externally", kind="failure")

        # adopt_step_seals must clear proofs and observe the cancellation instead of adopting.
        result = adopt_step_seals(committer, admission, str(staging))
        assert result.adopted_units == 0
        state = committer.journal.state(attempt.assignment)
        assert state is not None
        assert state.cancelled
        assert state.winner is None
    finally:
        committer.close()


def test_summarize_step_units_prefers_winner_over_later_fence(tmp_path: Path) -> None:
    committer = _locked_committer(tmp_path)
    try:
        staging = tmp_path / "staging"
        case = retained_case(tmp_path / "case", kind="alias")
        _, admission, _ = prepare_scientific(committer, case, count=2)
        r0 = _stage_into(committer, staging, case, admission.assignments[0].attempt)
        committer.accept(r0)
        # Post-winner fence (e.g. from _cancel_live) must not turn unit 0 into a failure.
        committer.journal.cancel_many(
            [ref.attempt for ref in admission.assignments],
            reason="Stopped after sibling unit failed",
            kind="failure",
        )
        summary = summarize_step_units(committer, admission)
        assert summary.preserved_units == 1
        assert summary.unsettled_units == ()
        assert set(summary.failures) == {1}
        assert summary.failures[1].error == "Stopped after sibling unit failed"
        assert summary.unit_infrastructure_error is None
    finally:
        committer.close()


def test_step_infrastructure_error_first_write_wins_and_detects_corruption(
    tmp_path: Path,
) -> None:
    committer = _locked_committer(tmp_path)
    try:
        step_id = "a" * 32
        assert (
            read_step_infrastructure_error(committer.delta_root, step_id, committer.fs)
            is None
        )
        first = publish_step_infrastructure_error(
            step_id,
            "3 worker crashes in a row stopped dispatch",
            delta_root=committer.delta_root,
            fs=committer.fs,
        )
        second = publish_step_infrastructure_error(
            step_id,
            "later secondary error",
            delta_root=committer.delta_root,
            fs=committer.fs,
        )
        assert second == first
        loaded = read_step_infrastructure_error(
            committer.delta_root, step_id, committer.fs
        )
        assert loaded == first

        # Verify reconstruct_infrastructure_error prefers durable step error.
        case = retained_case(tmp_path / "case", kind="alias")
        _, admission, _ = prepare_scientific(
            committer, case, step_run_id=step_id, count=1
        )
        committer.journal.cancel(
            admission.assignments[0].attempt,
            reason="not started: 3 worker crashes in a row stopped dispatch",
            kind="infrastructure",
        )
        summary = summarize_step_units(committer, admission)
        assert (
            reconstruct_infrastructure_error(committer, step_id, summary)
            == "3 worker crashes in a row stopped dispatch"
        )

        # Corrupting the file raises StoreIntegrityError.
        path = uri_join(
            committer.delta_root, "_artisan", "step-errors", f"{step_id}.json"
        )
        committer.fs.pipe_file(path, b'{"corrupt":true}')
        with pytest.raises(StoreIntegrityError, match="malformed"):
            read_step_infrastructure_error(committer.delta_root, step_id, committer.fs)
    finally:
        committer.close()


def test_adopt_step_seals_rejects_non_canonical_seal_and_stale_attempt_ignored(
    tmp_path: Path,
) -> None:
    committer = _locked_committer(tmp_path)
    try:
        staging = tmp_path / "staging"
        case = retained_case(tmp_path / "case", kind="alias")
        _, admission, _ = prepare_scientific(committer, case, count=1)
        receipt = _stage_into(
            committer, staging, case, admission.assignments[0].attempt
        )
        seal_file = staging / receipt.delivery.delivery_id / RETAINED_SEAL_FILENAME
        # Add trailing newline -> noncanonical JSON bytes!
        original = seal_file.read_bytes()
        assert compute_content_digest(original) == receipt.seal_digest
        seal_file.write_bytes(original + b"\n")

        result = adopt_step_seals(committer, admission, str(staging))
        assert result.adopted_units == 0
        assert len(result.refused_seals) == 1
        assert "not canonical" in result.refused_seals[0]
    finally:
        committer.close()


def test_malformed_step_seal_without_unit_index_blocks_all_unsettled_units(
    tmp_path: Path,
) -> None:
    committer = _locked_committer(tmp_path)
    try:
        staging = tmp_path / "staging"
        case = retained_case(tmp_path / "case", kind="alias")
        _, admission, _ = prepare_scientific(committer, case, count=2)
        _stage_into(committer, staging, case, admission.assignments[0].attempt)
        _stage_into(committer, staging, case, admission.assignments[1].attempt)

        bad_dir = staging / "malformed-step-seal"
        bad_dir.mkdir(parents=True)
        (bad_dir / RETAINED_SEAL_FILENAME).write_text(
            f'{{"completion":{{"delivery":{{"attempt":{{"assignment":{{"step_run_id":"{admission.step_run_id}"}}}}}}}}}}'
        )

        # Neither unsettled unit may be adopted (no commit-then-fail).
        for _ in range(2):
            result = adopt_step_seals(committer, admission, str(staging))
            assert result.adopted_units == 0
            assert any("malformed-step-seal" in item for item in result.refused_seals)
            for ref in admission.assignments:
                state = committer.journal.state(ref.attempt.assignment)
                assert state is not None
                assert state.winner is None
    finally:
        committer.close()


def test_unrelated_unreadable_seal_ignored_when_all_unsettled_units_match(
    tmp_path: Path,
) -> None:
    committer = _locked_committer(tmp_path)
    try:
        staging = tmp_path / "staging"
        case = retained_case(tmp_path / "case", kind="alias")
        _, admission, _ = prepare_scientific(committer, case, count=2)
        _stage_into(committer, staging, case, admission.assignments[0].attempt)
        _stage_into(committer, staging, case, admission.assignments[1].attempt)

        garbage_dir = staging / "unrelated-garbage"
        garbage_dir.mkdir(parents=True)
        (garbage_dir / RETAINED_SEAL_FILENAME).write_bytes(b"not-json-at-all")

        result = adopt_step_seals(committer, admission, str(staging))
        assert result.adopted_units == 2
        assert result.refused_seals == ()
    finally:
        committer.close()


def test_orphan_step_infrastructure_error_flagged_by_repair_inspection(
    tmp_path: Path,
) -> None:
    from artisan.storage.io.retained_repair import inspect_retained_store

    committer = _locked_committer(tmp_path)
    try:
        orphan_step_id = "e" * 32
        publish_step_infrastructure_error(
            orphan_step_id,
            "orphan infrastructure error",
            delta_root=committer.delta_root,
            fs=committer.fs,
        )
        report = inspect_retained_store(
            committer, staging_root=str(tmp_path / "staging")
        )
        assert report.blocking
        assert any(
            item.evidence_id == f"step_infrastructure_error:{orphan_step_id}"
            and item.classification == "corrupt"
            for item in report.blocking_items
        )
    finally:
        committer.close()
