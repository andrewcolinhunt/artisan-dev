"""Unit tests for staged done.json discovery, location validation, and adoption."""

from __future__ import annotations

import os
import shutil
from pathlib import Path

import pytest
from fixtures.candidate_outputs import external_case, prepare_scientific
from fixtures.retained_acceptance import commit_receipt
from fixtures.retained_results import retained_case
from fsspec.implementations.local import LocalFileSystem

from artisan.errors import StoreIntegrityError
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.schemas.execution.assignment import (
    DeliveryIdentity,
    StagedDelivery,
    SuccessfulDelivery,
)
from artisan.schemas.execution.retained_result import UnitDoneMarker
from artisan.storage.io.retained_commit import FailedUnitCommit, RetainedCommitter
from artisan.storage.io.retained_seal import (
    DONE_FILENAME,
    load_done_marker,
    normalize_local_staging_root,
    stage_retained_result,
    unit_staging_directory,
    validate_staged_delivery_location,
)
from artisan.storage.io.retained_store import create_retained_store
from artisan.storage.io.seal_adoption import (
    adopt_step_staged_units,
    discover_step_done_markers,
    reconstruct_infrastructure_error,
    summarize_step_units,
)
from artisan.storage.io.step_infrastructure_error import (
    publish_step_infrastructure_error,
    read_step_infrastructure_error,
    step_infrastructure_error_path,
)
from artisan.utils.hashing import canonical_json_bytes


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
    *,
    pipeline_run_id: str = "synthetic-pipeline",
    step_number: int = 7,
) -> StagedDelivery:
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
        pipeline_run_id=pipeline_run_id,
        step_number=step_number,
        fs=committer.fs,
    )


def test_validate_staged_delivery_location_rejects_mismatches_and_symlinks(
    tmp_path: Path,
) -> None:
    committer = _locked_committer(tmp_path)
    try:
        staging = tmp_path / "staging"
        case = retained_case(tmp_path / "case", kind="alias")
        _, prepared, _ = prepare_scientific(committer, case, count=1)
        receipt = _stage_into(
            committer,
            staging,
            case,
            prepared.assignments[0].attempt,
            pipeline_run_id=prepared.pipeline_run_id,
            step_number=prepared.step_number,
        )
        normalized = normalize_local_staging_root(str(staging), committer.fs)

        # Valid location passes with and without explicit pipeline_run_id.
        validate_staged_delivery_location(receipt, normalized)
        validate_staged_delivery_location(
            receipt, normalized, pipeline_run_id=prepared.pipeline_run_id
        )

        # Wrong pipeline_run_id fails.
        with pytest.raises(ValueError, match="outside its pipeline unit directory"):
            validate_staged_delivery_location(
                receipt, normalized, pipeline_run_id="other-pipeline"
            )

        # Wrong filename fails.
        wrong_name = receipt.model_copy(
            update={"done_uri": str(Path(receipt.done_uri).parent / "other.json")}
        )
        with pytest.raises(ValueError, match="invalid staged delivery marker"):
            validate_staged_delivery_location(wrong_name, normalized)

        # Path outside staging root fails.
        outside_done = tmp_path / "outside" / DONE_FILENAME
        outside_done.parent.mkdir(parents=True)
        outside_done.write_bytes(Path(receipt.done_uri).read_bytes())
        outside_receipt = receipt.model_copy(update={"done_uri": str(outside_done)})
        with pytest.raises(ValueError, match="outside the configured staging root"):
            validate_staged_delivery_location(outside_receipt, normalized)

        # Symlinked unit folder fails.
        unit_dir = Path(receipt.done_uri).parent
        relocated = tmp_path / "relocated-unit"
        shutil.move(str(unit_dir), str(relocated))
        os.symlink(relocated, unit_dir)
        with pytest.raises(ValueError, match="symlinked directory"):
            validate_staged_delivery_location(receipt, normalized)

        # Symlinked done.json file fails.
        unit_dir.unlink()
        shutil.move(str(relocated), str(unit_dir))
        real_done = tmp_path / "real-done.json"
        shutil.move(str(unit_dir / DONE_FILENAME), str(real_done))
        os.symlink(real_done, unit_dir / DONE_FILENAME)
        with pytest.raises(ValueError, match="invalid staged delivery marker"):
            validate_staged_delivery_location(receipt, normalized)
    finally:
        committer.close()


def test_discover_step_done_markers_scopes_strictly_to_pipeline_and_step(
    tmp_path: Path,
) -> None:
    fs = LocalFileSystem()
    missing = tmp_path / "does-not-exist"
    valid, refused = discover_step_done_markers(
        str(missing),
        pipeline_run_id="synthetic-pipeline",
        step_run_id="a" * 32,
        fs=fs,
    )
    assert valid == []
    assert refused == []

    committer = _locked_committer(tmp_path)
    try:
        staging = tmp_path / "staging"
        case = retained_case(tmp_path / "case", kind="alias")
        _, prepared, _ = prepare_scientific(committer, case, count=1)
        receipt = _stage_into(
            committer,
            staging,
            case,
            prepared.assignments[0].attempt,
            pipeline_run_id=prepared.pipeline_run_id,
            step_number=prepared.step_number,
        )
        step_dir = staging / prepared.pipeline_run_id / prepared.step_run_id

        # Folders without done.json, non-unit folders, nested folders, and other
        # pipelines must all be ignored silently.
        (step_dir / "unit_99").mkdir()
        (step_dir / "not_a_unit").mkdir()
        (step_dir / "not_a_unit" / DONE_FILENAME).write_text("ignored")
        (step_dir / "unit_0" / "nested").mkdir()
        (step_dir / "unit_0" / "nested" / DONE_FILENAME).write_text("ignored")
        other_pipe = staging / "other-pipeline" / prepared.step_run_id / "unit_0"
        other_pipe.mkdir(parents=True)
        (other_pipe / DONE_FILENAME).write_text("corrupt-other-pipeline")

        valid, refused = discover_step_done_markers(
            str(staging),
            pipeline_run_id=prepared.pipeline_run_id,
            step_run_id=prepared.step_run_id,
            fs=fs,
        )
        assert refused == []
        assert len(valid) == 1
        assert str(valid[0][0]) == receipt.done_uri

        # Mismatched marker ownership (copied unit_0 marker into unit_1) is refused.
        copied_unit = step_dir / "unit_1"
        shutil.copytree(step_dir / "unit_0", copied_unit)
        # Malformed done.json in unit_2 is refused.
        bad_unit = step_dir / "unit_2"
        bad_unit.mkdir()
        (bad_unit / DONE_FILENAME).write_bytes(b"not-valid-json")

        valid, refused = discover_step_done_markers(
            str(staging),
            pipeline_run_id=prepared.pipeline_run_id,
            step_run_id=prepared.step_run_id,
            fs=fs,
        )
        assert len(valid) == 1
        assert len(refused) == 2
        joined = " ".join(refused)
        assert "mismatches directory" in joined
        assert "invalid done.json" in joined
    finally:
        committer.close()


def test_adopt_step_staged_units_commits_valid_and_refuses_damaged(
    tmp_path: Path,
) -> None:
    committer = _locked_committer(tmp_path)
    try:
        staging = tmp_path / "staging"
        case = external_case(tmp_path / "case")
        _, prepared, _ = prepare_scientific(committer, case, count=4)
        state = RetainedStepTracker(committer, prepared.pipeline_run_id).current_state(
            prepared.step_run_id
        )

        # Unit 0: valid staged result.
        _stage_into(
            committer,
            staging,
            case,
            prepared.assignments[0].attempt,
            pipeline_run_id=prepared.pipeline_run_id,
            step_number=prepared.step_number,
        )
        # Unit 1: truncated staged carrier file.
        r1 = _stage_into(
            committer,
            staging,
            case,
            prepared.assignments[1].attempt,
            pipeline_run_id=prepared.pipeline_run_id,
            step_number=prepared.step_number,
        )
        m1 = load_done_marker(r1.done_uri)
        (Path(r1.done_uri).parent / m1.carriers[0].filename).write_bytes(b"short")

        # Unit 2: damaged done.json.
        r2 = _stage_into(
            committer,
            staging,
            case,
            prepared.assignments[2].attempt,
            pipeline_run_id=prepared.pipeline_run_id,
            step_number=prepared.step_number,
        )
        Path(r2.done_uri).write_bytes(b"not-valid-json")

        # Unit 3: damaged staged parquet table.
        r3 = _stage_into(
            committer,
            staging,
            case,
            prepared.assignments[3].attempt,
            pipeline_run_id=prepared.pipeline_run_id,
            step_number=prepared.step_number,
        )
        m3 = load_done_marker(r3.done_uri)
        (Path(r3.done_uri).parent / m3.tables[0].filename).write_bytes(b"not-parquet")

        outcome = adopt_step_staged_units(committer, state, str(staging))
        assert outcome.adopted_units == 1
        assert len(outcome.refused_markers) == 3

        summary = summarize_step_units(committer, state)
        assert summary.completed_count == 1
        assert summary.settled_indices == frozenset({0})
        assert summary.unsettled_indices == (1, 2, 3)
    finally:
        committer.close()


def test_adopt_step_staged_units_skips_settled_and_adopts_failed_marker(
    tmp_path: Path,
) -> None:
    committer = _locked_committer(tmp_path)
    try:
        staging = tmp_path / "staging"
        case = retained_case(tmp_path / "case", kind="file")
        _, prepared, receipts = prepare_scientific(committer, case, count=2)
        commit_receipt(committer, receipts[0])
        state = RetainedStepTracker(committer, prepared.pipeline_run_id).current_state(
            prepared.step_run_id
        )

        # Stage a failed UnitDoneMarker for unsettled unit 1.
        attempt1 = prepared.assignments[1].attempt
        unit1_dir = unit_staging_directory(
            staging, prepared.pipeline_run_id, prepared.step_run_id, 1
        )
        unit1_dir.mkdir(parents=True)
        failed_marker = UnitDoneMarker(
            pipeline_run_id=prepared.pipeline_run_id,
            step_run_id=prepared.step_run_id,
            step_number=prepared.step_number,
            unit_index=1,
            unit_id="f" * 32,
            attempt=attempt1,
            status="failed",
            match_key=attempt1.match_key,
            recipe_digest=attempt1.recipe_digest,
            software_digest=attempt1.software_digest,
            software_cacheable=attempt1.software_cacheable,
            read_beyond_inputs=False,
            input_roles=("data",),
            output_roles=(),
            error="worker crashed on unit 1",
        )
        (unit1_dir / DONE_FILENAME).write_bytes(
            canonical_json_bytes(failed_marker.model_dump(mode="json"))
        )

        outcome = adopt_step_staged_units(committer, state, str(staging))
        assert outcome.adopted_units == 1
        assert outcome.refused_markers == ()

        summary = summarize_step_units(committer, state)
        assert summary.completed_count == 1
        assert summary.failed_count == 1
        assert summary.unsettled_indices == ()
        assert summary.errors_by_index == {1: "worker crashed on unit 1"}
    finally:
        committer.close()


def test_summarize_step_units_tracks_settled_errors_and_unsettled(
    tmp_path: Path,
) -> None:
    committer = _locked_committer(tmp_path)
    try:
        case = retained_case(tmp_path / "case", kind="file")
        _, prepared, receipts = prepare_scientific(committer, case, count=3)
        commit_receipt(committer, receipts[0])
        attempt1 = prepared.assignments[1].attempt
        committer.commit_failed_or_cancelled_units(
            [
                FailedUnitCommit(
                    unit_id="e" * 32,
                    pipeline_run_id=prepared.pipeline_run_id,
                    step_run_id=prepared.step_run_id,
                    step_number=prepared.step_number,
                    unit_index=1,
                    status="cancelled",
                    match_key=attempt1.match_key,
                    recipe_digest=attempt1.recipe_digest,
                    software_digest=attempt1.software_digest,
                    software_cacheable=attempt1.software_cacheable,
                    read_beyond_inputs=False,
                    input_roles=("data",),
                    output_roles=(),
                    error="Stopped after sibling unit failed",
                )
            ]
        )
        state = RetainedStepTracker(committer, prepared.pipeline_run_id).current_state(
            prepared.step_run_id
        )
        summary = summarize_step_units(committer, state)
        assert summary.total_units == 3
        assert summary.completed_count == 1
        assert summary.cancelled_count == 1
        assert summary.unsettled_indices == (2,)
        assert summary.errors_by_index == {1: "Stopped after sibling unit failed"}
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
        assert (
            reconstruct_infrastructure_error(committer, step_id)
            == "3 worker crashes in a row stopped dispatch"
        )

        # Corrupting the file raises StoreIntegrityError.
        path = step_infrastructure_error_path(committer.delta_root, step_id)
        committer.fs.pipe_file(path, b'{"corrupt":true}')
        with pytest.raises(StoreIntegrityError, match="malformed"):
            read_step_infrastructure_error(committer.delta_root, step_id, committer.fs)
    finally:
        committer.close()
