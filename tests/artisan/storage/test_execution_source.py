"""Execution selectors resolve original accepted owners without optional diagnostics."""

from __future__ import annotations

import hashlib
from pathlib import Path

import pytest
from fixtures.retained_acceptance import admit_case
from fixtures.retained_readers import Backend

from artisan.execution.recording.retained_replay import (
    capture_replay_configuration,
    publish_replay_configuration,
    read_replay_configuration,
)
from artisan.schemas.execution.assignment import SealedDelivery
from artisan.storage.core.execution_source import (
    ScientificExecutionSource,
    read_execution_source,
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
    case, receipt = admit_case(committer, tmp_path, kind="alias")
    plan = committer.accept(receipt)
    assert not committer.fs.exists(receipt.seal_uri)
    before = _inventory(committer)
    source = read_execution_source(committer, receipt.delivery.delivery_id)
    assert isinstance(source, ScientificExecutionSource)
    assert source.plan == plan
    assert source.admission.recipe == case.recipe
    assert source.admission.attempt == receipt.delivery.attempt
    assert (
        read_execution_source(committer, plan.admission.attempt.assignment.step_run_id)
        is None
    )
    assert read_execution_source(committer, "f" * 32) is None
    assert _inventory(committer) == before


@pytest.mark.parametrize("claim", [False, True])
def test_uncompleted_delivery_is_not_a_source_or_recovered_by_reading(
    committer: RetainedCommitter,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    claim: bool,
) -> None:
    _, receipt = admit_case(committer, tmp_path, kind="alias")
    if claim:

        def checkpoint(
            event: str, _receipt: SealedDelivery, _table: str | None
        ) -> None:
            if event == "claimed":
                raise InterruptedError(event)

        monkeypatch.setattr(committer, "_checkpoint", checkpoint)
        with pytest.raises(InterruptedError, match="claimed"):
            committer.accept(receipt)
    before = _inventory(committer)
    assert read_execution_source(committer, receipt.delivery.delivery_id) is None
    assert _inventory(committer) == before


def test_source_metadata_does_not_claim_managed_payload_availability(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    _, receipt = admit_case(committer, tmp_path)
    plan = committer.accept(receipt)
    carrier = f"{committer.files_root}/{plan.carriers[0].relative_path}"
    committer.fs.rm(carrier)
    source = read_execution_source(committer, receipt.delivery.delivery_id)
    assert isinstance(source, ScientificExecutionSource)
    with pytest.raises(FileNotFoundError):
        RetainedReader(committer).read(receipt)


def test_optional_replay_configuration_is_separate_from_source_authority(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    _, receipt = admit_case(committer, tmp_path, kind="alias")
    plan = committer.accept(receipt)
    source = read_execution_source(committer, receipt.delivery.delivery_id)
    configuration = read_replay_configuration(
        receipt,
        admission=plan.admission,
        delta_root=committer.delta_root,
        fs=committer.fs,
    )
    assert configuration.status == "unavailable"
    publish_replay_configuration(
        capture_replay_configuration(receipt, {}, admission=plan.admission),
        delta_root=committer.delta_root,
        fs=committer.fs,
    )
    path = (
        f"{committer.delta_root}/_artisan/replay/"
        f"{receipt.delivery.delivery_id}/configuration.json"
    )
    committer.fs.pipe_file(path, b"invalid optional diagnostic")
    assert read_execution_source(committer, receipt.delivery.delivery_id) == source
    with pytest.raises(ValueError):
        read_replay_configuration(
            receipt,
            admission=plan.admission,
            delta_root=committer.delta_root,
            fs=committer.fs,
        )
