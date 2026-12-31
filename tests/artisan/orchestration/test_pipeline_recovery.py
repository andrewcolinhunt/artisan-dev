"""Run recovery adopts complete staged results and leaves unresolved work untouched."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path

import polars as pl
import pytest
from fixtures.candidate_outputs import PreparedStep, prepare_scientific
from fixtures.retained_acceptance import commit_receipt
from fixtures.retained_results import retained_case

from artisan.errors import StoreIntegrityError
from artisan.orchestration.engine.current_outputs import read_current_step_outputs
from artisan.orchestration.engine.pipeline_recovery import recover_pipeline_results
from artisan.orchestration.engine.retained_step_results import RetainedStepResults
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.assignment import StagedDelivery
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.orchestration.step_lifecycle import (
    CancellationAcknowledgement,
    CancellationStatus,
    StepStatus,
)
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_store import create_retained_store

RUN = "synthetic-pipeline"


@pytest.fixture
def committer(tmp_path: Path) -> Iterator[RetainedCommitter]:
    storage = StorageConfig()
    store = create_retained_store(
        str(tmp_path / "store"),
        str(tmp_path / "store" / "files"),
        fs=storage.filesystem(),
    )
    try:
        yield store
    finally:
        store.close()


def _record(
    step_run_id: str,
    *,
    step_number: int = 7,
    name: str = "produce",
    empty_outputs: bool = False,
) -> StepStartRecord:
    return StepStartRecord(
        step_run_id=step_run_id,
        step_number=step_number,
        step_name=name,
        operation_class="synthetic.Operation",
        params_json="{}",
        input_refs_json="{}",
        compute_backend="local",
        compute_options_json="{}",
        output_roles_json="[]" if empty_outputs else '["data"]',
        output_types_json="{}" if empty_outputs else '{"data":"csv"}',
    )


def _scientific_step(
    committer: RetainedCommitter, tmp_path: Path, *, count: int = 1
) -> tuple[RetainedStepResults, PreparedStep, tuple[StagedDelivery, ...]]:
    case = retained_case(tmp_path / "science", kind="alias")
    return prepare_scientific(
        committer, case, pipeline_run_id=RUN, step_number=7, count=count
    )


def _recover(
    committer: RetainedCommitter, *, preserve_staging: bool = False
) -> tuple[StepState, ...]:
    return recover_pipeline_results(
        committer,
        pipeline_run_id=RUN,
        staging_root=f"{committer.delta_root}/staging",
        preserve_staging=preserve_staging,
    )


@pytest.mark.parametrize("preserve", [False, True])
def test_recover_adopts_staged_units_and_closes_step(
    committer: RetainedCommitter,
    tmp_path: Path,
    preserve: bool,
) -> None:
    _, prepared, receipts = _scientific_step(committer, tmp_path, count=2)
    states = _recover(committer, preserve_staging=preserve)
    assert len(states) == 1
    assert states[0].status == StepStatus.SUCCEEDED
    outputs = read_current_step_outputs(committer, prepared.step_run_id)
    assert len(outputs[0].occurrences) == 4
    assert all(committer.fs.exists(r.done_uri) == preserve for r in receipts)
    assert _recover(committer, preserve_staging=preserve) == states
    assert all(committer.fs.exists(r.done_uri) == preserve for r in receipts)


def test_recover_fails_closed_when_unsettled_units_remain(
    committer: RetainedCommitter,
    tmp_path: Path,
) -> None:
    results, prepared, receipts = _scientific_step(committer, tmp_path, count=2)
    Path(receipts[1].done_uri).unlink()
    states = _recover(committer)
    assert len(states) == 1
    assert states[0].status == StepStatus.RUNNING
    units = (
        committer.scan_table(TablePath.UNITS)
        .filter(pl.col("step_run_id") == prepared.step_run_id)
        .collect()
    )
    assert units["unit_index"].to_list() == [0]
    assert units["status"].to_list() == ["completed"]
    assert (
        results.tracker.current_state(prepared.step_run_id).status == StepStatus.RUNNING
    )


def test_recover_publishes_terminal_after_units_already_settled(
    committer: RetainedCommitter,
    tmp_path: Path,
) -> None:
    _, prepared, receipts = _scientific_step(committer, tmp_path, count=1)
    commit_receipt(committer, receipts[0])
    states = _recover(committer)
    assert states[0].status == StepStatus.SUCCEEDED
    assert (
        len(read_current_step_outputs(committer, prepared.step_run_id)[0].occurrences)
        == 2
    )
    assert _recover(committer) == states


def test_recover_refuses_corrupt_staged_done_marker(
    committer: RetainedCommitter,
    tmp_path: Path,
) -> None:
    results, prepared, receipts = _scientific_step(committer, tmp_path, count=1)
    Path(receipts[0].done_uri).write_text("{not valid json")
    with pytest.raises(StoreIntegrityError, match="Refused invalid staged delivery"):
        _recover(committer)
    assert (
        results.tracker.current_state(prepared.step_run_id).status == StepStatus.RUNNING
    )


def test_recover_closes_queued_pending_steps_after_finishing_running_step(
    committer: RetainedCommitter,
    tmp_path: Path,
) -> None:
    results, prepared, _ = _scientific_step(committer, tmp_path, count=1)
    queued = _record("b" * 32, step_number=8, name="queued", empty_outputs=True)
    results.tracker.create_attempt(queued)
    states = {state.step_run_id: state for state in _recover(committer)}
    assert states[prepared.step_run_id].status == StepStatus.SUCCEEDED
    assert states[queued.step_run_id].status == StepStatus.SKIPPED
    assert (
        states[queued.step_run_id].metadata["skip_reason"] == "controller_interrupted"
    )


def test_recovery_preserves_older_unresolved_attempts_and_ignores_other_runs(
    committer: RetainedCommitter,
) -> None:
    tracker = RetainedStepTracker(committer, RUN)
    tracker.create_attempt(_record("a" * 32))
    tracker.record_cancellation(
        "a" * 32,
        CancellationAcknowledgement(CancellationStatus.REQUESTED),
    )
    tracker.record_cancellation(
        "a" * 32,
        CancellationAcknowledgement(CancellationStatus.UNKNOWN),
    )
    tracker.create_attempt(_record("b" * 32))
    RetainedStepTracker(committer, "other-pipeline").create_attempt(_record("c" * 32))
    states = _recover(committer)
    assert {state.step_run_id for state in states} == {"a" * 32, "b" * 32}
    assert all(state.status == StepStatus.PENDING for state in states)
    assert (
        tracker.current_state("a" * 32).cancellation_status
        == CancellationStatus.UNKNOWN
    )


@pytest.mark.parametrize("run", ["", "missing"])
def test_recovery_requires_an_existing_explicit_run(
    committer: RetainedCommitter, run: str
) -> None:
    with pytest.raises(ValueError):
        recover_pipeline_results(
            committer,
            pipeline_run_id=run,
        )


def test_recover_cleans_only_selected_run_retained_staging(
    committer: RetainedCommitter,
    tmp_path: Path,
) -> None:
    from artisan.schemas.execution.assignment import AssignmentIdentity

    _, prepared, receipts = _scientific_step(committer, tmp_path, count=1)
    commit_receipt(committer, receipts[0], preserve_staging=True)
    # Publish terminal state while staging is preserved.
    _recover(committer, preserve_staging=True)

    staging_root = Path(f"{committer.delta_root}/staging")
    done_path = Path(receipts[0].done_uri)
    assert done_path.is_file()

    # Also simulate retained transient _inputs for this step and an unrelated run.
    own_assignment = AssignmentIdentity(
        step_run_id=prepared.step_run_id, unit_index=0
    ).assignment_id
    own_input_file = staging_root / "_inputs" / own_assignment / "0" / "admission.json"
    own_input_file.parent.mkdir(parents=True, exist_ok=True)
    own_input_file.write_text("{}")

    other_file = staging_root / "other-run" / ("f" * 32) / "unit_0" / "done.json"
    other_file.parent.mkdir(parents=True, exist_ok=True)
    other_file.write_text("{}")

    _recover(committer, preserve_staging=False)
    assert not done_path.exists()
    assert not own_input_file.exists()
    assert other_file.is_file()
