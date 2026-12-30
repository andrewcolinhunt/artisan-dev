"""Current output selection preserves exact scientific and curator authority."""

from __future__ import annotations

from pathlib import Path
from uuid import uuid4

import polars as pl
import pytest
from fixtures.candidate_outputs import prepare_scientific, publish_prepared_step
from fixtures.curator_steps import DynamicCurator, run_curator
from fixtures.retained_acceptance import commit_receipt, open_committer
from fixtures.retained_results import retained_case

from artisan.errors import PersistenceIntegrityError, StoreIntegrityError
from artisan.orchestration.engine import current_outputs
from artisan.orchestration.engine.current_outputs import (
    read_current_step_outputs,
    read_source_run_outputs,
)
from artisan.orchestration.engine.retained_step_results import StepUnitFailure
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.orchestration.step_lifecycle import StepDisposition, StepStatus
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage.core.fixed_store_view import FixedStoreView
from artisan.storage.io.retained_commit import RetainedCommitter, ReusedUnitCommit
from artisan.utils.path import uri_join


@pytest.fixture
def committer(tmp_path: Path) -> RetainedCommitter:
    storage = StorageConfig()
    return open_committer(
        str(tmp_path / "store"), storage.filesystem(), storage, initialize=True
    )


def test_scientific_direct_and_reuse_preserve_order_and_duplicate_occurrences(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    case = retained_case(tmp_path, kind="alias")
    results, prepared, receipts = prepare_scientific(committer, case, count=2)
    for receipt in receipts:
        commit_receipt(committer, receipt)
    publish_prepared_step(results, prepared)
    direct = read_current_step_outputs(committer, prepared.step_run_id)
    assert [item.reference.unit_id for item in direct[0].occurrences] == [
        receipt.delivery.delivery_id for receipt in receipts for _ in range(2)
    ]
    reused, current, _ = prepare_scientific(committer, case, step_run_id="b" * 32)
    attempt = current.assignments[0].attempt
    unit = current.units[0]
    committer.commit_reused_batch(
        [
            ReusedUnitCommit(
                unit_id=uuid4().hex,
                pipeline_run_id=current.pipeline_run_id,
                step_run_id=current.step_run_id,
                step_number=current.step_number,
                unit_index=0,
                match_key=attempt.match_key,
                recipe_digest=attempt.recipe_digest,
                software_digest=attempt.software_digest,
                software_cacheable=attempt.software_cacheable,
                source_unit_id=receipts[0].delivery.delivery_id,
                target_boundary=unit.boundary,
                assignment_id=attempt.assignment.assignment_id,
                input_roles=tuple(g.role for g in unit.boundary.boundary_inputs),
                output_roles=tuple(item.role for item in current.recipe.outputs),
            )
        ]
    )
    publish_prepared_step(reused, current)
    selected = read_source_run_outputs(
        committer, pipeline_run_id="synthetic-pipeline", step_number=7
    )
    assert len(selected) == 1
    assert selected[0].state.step_run_id == current.step_run_id
    reused_occs = selected[0].outputs[0].occurrences
    assert [item.artifact for item in reused_occs] == [
        item.artifact for item in direct[0].occurrences[:2]
    ]
    assert all(
        item.reference.accepted_by.step_run_id == current.step_run_id
        for item in reused_occs
    )
    unit_rows = (
        committer.scan_table(TablePath.UNITS)
        .filter(pl.col("step_run_id") == current.step_run_id)
        .collect()
    )
    assert unit_rows["reused_from_unit_id"].to_list() == [
        receipts[0].delivery.delivery_id
    ]


@pytest.mark.parametrize("empty", [False, True])
def test_curator_direct_and_reuse_keep_original_producer(
    committer: RetainedCommitter, empty: bool
) -> None:
    params = {"empty": empty}
    direct = run_curator(committer, DynamicCurator, params=params)
    reused = run_curator(
        committer, DynamicCurator, params=params, step_number=9, skip_cache=False
    )
    assert reused.result.disposition == StepDisposition.CACHE_HIT
    assert reused.execution_run_id == direct.execution_run_id
    selected = read_source_run_outputs(
        committer,
        pipeline_run_id="synthetic-pipeline",
        step_number=9,
        include_prior_steps=True,
    )
    assert [item.state.step_number for item in selected] == [8, 9]
    first, second = (
        [item for role in attempt.outputs for item in role.occurrences]
        for attempt in selected
    )
    assert len(first) == (0 if empty else 1)
    assert [item.artifact for item in second] == [item.artifact for item in first]
    reused_units = (
        committer.scan_table(TablePath.UNITS)
        .filter(pl.col("step_run_id") == reused.step_run_id)
        .collect()
    )
    assert reused_units["reused_from_unit_id"].to_list() == [direct.execution_run_id]


@pytest.mark.parametrize("latest", ["failed", "skipped", "pending", "running"])
def test_latest_attempt_never_falls_back_to_old_success(
    committer: RetainedCommitter, tmp_path: Path, latest: str
) -> None:
    case = retained_case(tmp_path, kind="alias")
    results, old, receipts = prepare_scientific(committer, case)
    commit_receipt(committer, receipts[0])
    publish_prepared_step(results, old)
    results, current, _ = prepare_scientific(
        committer,
        case,
        step_run_id="b" * 32,
        count=0 if latest == "skipped" else 1,
        admit=latest not in {"pending", "skipped"},
    )
    if latest == "skipped":
        results.tracker.skip_pending(current.step_run_id)
    if latest == "failed":
        publish_prepared_step(
            results, current, failures={0: StepUnitFailure(error="science failed")}
        )
    if latest in {"running", "pending"}:
        with pytest.raises(StoreIntegrityError, match="not terminal"):
            read_source_run_outputs(
                committer, pipeline_run_id="synthetic-pipeline", step_number=7
            )
        return
    selected = read_source_run_outputs(
        committer, pipeline_run_id="synthetic-pipeline", step_number=7
    )
    assert selected[0].state.step_run_id == current.step_run_id
    assert selected[0].outputs == ()


def test_successful_empty_membership_is_distinct_from_unknown_step(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    results, prepared, receipts = prepare_scientific(
        committer, retained_case(tmp_path, kind="empty")
    )
    commit_receipt(committer, receipts[0])
    publish_prepared_step(results, prepared)
    outputs = read_current_step_outputs(committer, prepared.step_run_id)
    assert [(role.role, role.occurrences) for role in outputs] == [("optional", ())]
    with pytest.raises(PersistenceIntegrityError, match="Unknown step"):
        read_current_step_outputs(committer, "f" * 32)
    with pytest.raises(ValueError, match="boundary"):
        read_source_run_outputs(committer, pipeline_run_id="unknown", step_number=7)


def test_incomplete_running_step_is_not_recovered_by_read(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    results, prepared, receipts = prepare_scientific(
        committer, retained_case(tmp_path, kind="alias")
    )
    commit_receipt(committer, receipts[0])
    with pytest.raises(StoreIntegrityError, match="not terminal"):
        read_current_step_outputs(committer, prepared.step_run_id)
    assert (
        results.tracker.current_state(prepared.step_run_id).status == StepStatus.RUNNING
    )


def test_source_run_selection_and_hydration_share_captured_steps_version(
    committer: RetainedCommitter, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    results, prepared, receipts = prepare_scientific(
        committer, retained_case(tmp_path, kind="alias"), count=2
    )
    for receipt in receipts:
        commit_receipt(committer, receipt)
    publish_prepared_step(results, prepared)
    expected = read_current_step_outputs(committer, prepared.step_run_id)
    read_history = current_outputs.read_step_history
    changed = False

    def remove_terminal_after_capture(
        source: FixedStoreView | RetainedCommitter,
    ) -> tuple[pl.DataFrame, list[StepState]]:
        nonlocal changed
        rows, states = read_history(source)
        if not changed:
            changed = True
            steps_path = uri_join(committer.delta_root, TablePath.STEPS.value)
            rows.filter(pl.col("status") != "succeeded").write_delta(
                steps_path, mode="overwrite"
            )
            committer.invalidate_handles()
        return rows, states

    monkeypatch.setattr(
        current_outputs, "read_step_history", remove_terminal_after_capture
    )

    def unexpected_tracker(*args: object, **kwargs: object) -> None:
        msg = "Ordinary output reads do not need a mutation tracker"
        raise AssertionError(msg)

    monkeypatch.setattr(RetainedStepTracker, "__init__", unexpected_tracker)
    assert read_current_step_outputs(committer, prepared.step_run_id) == expected
    (selected,) = read_source_run_outputs(
        committer, pipeline_run_id="synthetic-pipeline", step_number=7
    )
    assert changed
    assert selected.state.step_run_id == prepared.step_run_id
    assert selected.outputs == expected
    with pytest.raises(StoreIntegrityError, match="not terminal"):
        read_source_run_outputs(
            committer, pipeline_run_id="synthetic-pipeline", step_number=7
        )
