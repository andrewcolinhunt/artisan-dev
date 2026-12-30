"""Execution selectors resolve original completed/failed units without optional diagnostics."""

from __future__ import annotations

import hashlib
from pathlib import Path

import pytest
from fixtures.candidate_outputs import prepare_scientific, publish_prepared_step
from fixtures.retained_acceptance import boundary_projection, commit_receipt
from fixtures.retained_readers import Backend
from fixtures.retained_results import retained_case

from artisan.errors import ArtifactIntegrityError
from artisan.execution.recording.retained_replay import (
    capture_replay_configuration,
    publish_replay_configuration,
    read_replay_configuration,
)
from artisan.storage.core.execution_source import (
    UnitExecutionSource,
    read_execution_source,
    reconstruct_unit_input_boundary,
)
from artisan.storage.core.retained_reader import RetainedReader
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_store import create_retained_store


@pytest.fixture
def committer(backend_fs: Backend) -> RetainedCommitter:
    fs, storage, root = backend_fs
    return create_retained_store(
        f"{root}/store",
        f"{root}/store/files",
        fs=fs,
        storage_options=storage.delta_storage_options(),
    )


def _inventory(committer: RetainedCommitter) -> dict[str, str]:
    return {
        path: hashlib.sha256(committer.fs.cat_file(path)).hexdigest()
        for path in committer.fs.find(committer.delta_root)
    }


def test_scientific_source_is_original_delivery_with_required_input_metadata(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    case = retained_case(tmp_path, kind="alias")
    results, prepared, receipts = prepare_scientific(committer, case)
    receipt = receipts[0]
    commit_receipt(committer, receipt)
    publish_prepared_step(results, prepared)
    assert not committer.fs.exists(receipt.done_uri)
    before = _inventory(committer)
    source = read_execution_source(committer, receipt.delivery.delivery_id)
    assert isinstance(source, UnitExecutionSource)
    assert source.unit_id == receipt.delivery.delivery_id
    assert source.status == "completed"
    assert source.recipe == case.recipe
    assert source.assignment == receipt.delivery.attempt.assignment
    reconstructed = reconstruct_unit_input_boundary(committer, source)
    expected_boundary = boundary_projection(case)
    assert reconstructed.boundary_inputs == expected_boundary.boundary_inputs
    assert set(reconstructed.occurrences) == set(expected_boundary.occurrences)
    assert read_execution_source(committer, prepared.step_run_id) is None
    assert read_execution_source(committer, "f" * 32) is None
    assert _inventory(committer) == before


@pytest.mark.parametrize("interrupted", [False, True])
def test_uncompleted_delivery_is_not_a_source_or_recovered_by_reading(
    committer: RetainedCommitter,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    interrupted: bool,
) -> None:
    case = retained_case(tmp_path, kind="alias")
    _, _, receipts = prepare_scientific(committer, case)
    receipt = receipts[0]
    if interrupted:

        def checkpoint(event: str, _table: str | None) -> None:
            if event == "phase3_provenance":
                raise InterruptedError(event)

        monkeypatch.setattr(committer, "_checkpoint", checkpoint)
        with pytest.raises(InterruptedError, match="phase3_provenance"):
            commit_receipt(committer, receipt)
    before = _inventory(committer)
    assert read_execution_source(committer, receipt.delivery.delivery_id) is None
    assert _inventory(committer) == before


def test_source_metadata_does_not_claim_managed_payload_availability(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    case = retained_case(tmp_path, kind="file")
    results, prepared, receipts = prepare_scientific(committer, case)
    receipt = receipts[0]
    commit_receipt(committer, receipt)
    publish_prepared_step(results, prepared)
    carriers = [p for p in Path(committer.files_root).rglob("*") if p.is_file()]
    assert carriers
    carriers[0].unlink()
    source = read_execution_source(committer, receipt.delivery.delivery_id)
    assert isinstance(source, UnitExecutionSource)
    accepted = RetainedReader(committer).read_unit(receipt.delivery.delivery_id)
    with pytest.raises((ArtifactIntegrityError, FileNotFoundError)):
        _ = accepted.support[0].artifact


def test_optional_replay_configuration_is_separate_from_source_authority(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    case = retained_case(tmp_path, kind="alias")
    results, prepared, receipts = prepare_scientific(committer, case)
    receipt = receipts[0]
    commit_receipt(committer, receipt)
    publish_prepared_step(results, prepared)
    unit_id = receipt.delivery.delivery_id
    source = read_execution_source(committer, unit_id)
    configuration = read_replay_configuration(
        unit_id,
        delta_root=committer.delta_root,
        fs=committer.fs,
    )
    assert configuration.status == "unavailable"
    publish_replay_configuration(
        capture_replay_configuration(unit_id, {}),
        delta_root=committer.delta_root,
        fs=committer.fs,
    )
    path = (
        f"{committer.delta_root}/_artisan/diagnostics/replay/"
        f"{unit_id}/configuration.json"
    )
    committer.fs.pipe_file(path, b"invalid optional diagnostic")
    assert read_execution_source(committer, unit_id) == source
    with pytest.raises(ValueError):
        read_replay_configuration(
            unit_id,
            delta_root=committer.delta_root,
            fs=committer.fs,
        )
