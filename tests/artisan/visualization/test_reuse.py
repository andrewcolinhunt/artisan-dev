"""Tests for ``explain_reuse`` in ``artisan.visualization.reuse``."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from fixtures.retained_acceptance import commit_receipt
from fixtures.retained_inspection import inspection_store

from artisan.errors import OutcomeSelectionError
from artisan.execution.lineage.graph import OccurrenceGraph
from artisan.orchestration.engine.retained_step_results import RetainedStepResults
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.schemas.composites.plan import (
    DefinitionIdentity,
    ExecutionContract,
    ExecutionRecipe,
    InvocationPolicy,
    OutputContract,
)
from artisan.schemas.enums import FailurePolicy
from artisan.schemas.execution.assignment import (
    AssignmentAttempt,
    AssignmentIdentity,
    DeliveryIdentity,
    SuccessfulDelivery,
)
from artisan.schemas.execution.cache_reuse import CACHE_REUSE_KEY, CacheReuse
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.storage.cache.retained_identity import with_match_key
from artisan.storage.io.admission import stage_unit_inputs
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_seal import stage_retained_result
from artisan.visualization import ReuseExplanation, explain_reuse


def _commit_creator_attempt(
    committer: RetainedCommitter,
    *,
    run_id: str,
    step_run_id: str,
    step_number: int,
    step_name: str,
    params: dict[str, object],
    software_digest: str,
    cache_reuse: CacheReuse | None,
) -> None:
    recipe = ExecutionRecipe(
        definition=DefinitionIdentity(
            kind="creator",
            name="synthetic_op",
            module="synthetic.ops",
            qualname="SyntheticOp",
            version="1",
        ),
        params_json=json.dumps(params, sort_keys=True),
        inputs=(),
        outputs=(
            OutputContract(
                role="out",
                artifact_type="csv",
                required=False,
                parent_kind=None,
                parent_roles=(),
            ),
        ),
        policy=InvocationPolicy(),
        execution=ExecutionContract(mode="native"),
        cacheable=True,
    )
    boundary = OccurrenceGraph().project({}, {})
    attempt = with_match_key(
        AssignmentAttempt(
            assignment=AssignmentIdentity(step_run_id=step_run_id, unit_index=0),
            attempt=0,
            generation=0,
            recipe_digest=recipe.digest,
            software_digest=software_digest,
            input_context_digest=boundary.input_context_digest,
        ),
        recipe,
        boundary,
    )
    staging_root = f"{committer.delta_root}/staging"
    ref = stage_unit_inputs(
        attempt,
        recipe,
        boundary,
        {},
        pipeline_run_id=run_id,
        step_number=step_number,
        admissions_root=f"{staging_root}/admissions",
        files_root=committer.files_root,
        fs=committer.fs,
    )
    tracker = RetainedStepTracker(committer, run_id)
    tracker.create_attempt(
        StepStartRecord(
            step_run_id=step_run_id,
            step_number=step_number,
            step_name=step_name,
            operation_class="synthetic.ops.SyntheticOp",
            params_json=json.dumps(params, sort_keys=True),
            input_refs_json="{}",
            compute_backend="local",
            compute_options_json="{}",
            output_roles_json='["out"]',
            output_types_json='{"out":"csv"}',
        )
    )
    tracker.start_running(
        step_run_id,
        recipe=recipe,
        software_digest=software_digest,
        total_units=1,
    )
    receipt = stage_retained_result(
        staging_root,
        SuccessfulDelivery(
            delivery=DeliveryIdentity.new(ref.attempt),
            computation_complete=True,
            cleanup_complete=True,
            read_beyond_inputs=False,
        ),
        boundary,
        {},
        pipeline_run_id=run_id,
        step_number=step_number,
        fs=committer.fs,
        artifact_fs=committer.fs,
    )
    commit_receipt(committer, receipt)
    metadata = (
        {CACHE_REUSE_KEY: cache_reuse.model_dump(mode="json")}
        if cache_reuse is not None
        else None
    )
    RetainedStepResults(tracker).publish_step_result(
        step_run_id,
        recipe=recipe,
        failures={},
        duration_seconds=0.0,
        failure_policy=FailurePolicy.CONTINUE,
        extra_metadata=metadata,
    )


def test_explain_reuse_is_untruncated_while_legacy_inspection_caps_at_50(
    tmp_path: Path,
) -> None:
    root = tmp_path / "delta"
    committer = inspection_store(root)
    base_params = {f"p{i:02d}": i for i in range(60)}
    changed_params = {f"p{i:02d}": i + 100 for i in range(60)}

    _commit_creator_attempt(
        committer,
        run_id="run-1",
        step_run_id="1" * 32,
        step_number=0,
        step_name="transform",
        params=base_params,
        software_digest="a" * 64,
        cache_reuse=CacheReuse(no_match=1),
    )
    _commit_creator_attempt(
        committer,
        run_id="run-2",
        step_run_id="2" * 32,
        step_number=0,
        step_name="transform",
        params=changed_params,
        software_digest="b" * 64,
        cache_reuse=CacheReuse(no_match=1),
    )

    explanation = explain_reuse(root, "run-2", step_name="transform")
    assert isinstance(explanation, ReuseExplanation)
    assert not hasattr(explanation, "projection_version")
    assert not hasattr(explanation, "follow_up")
    assert not hasattr(explanation, "omitted_setting_count")
    assert explanation.compared_pipeline_run_id == "run-1"
    assert explanation.compared_step_run_id == "1" * 32
    assert explanation.software_changed is True
    assert len(explanation.settings_changed) == 60
    assert explanation.settings_changed[0] == "params.p00"
    assert explanation.settings_changed[-1] == "params.p59"
    assert explanation.inputs_changed == []
    assert explanation.note is None

    # Default selection without step filter selects the latest started step of the run.
    default_explanation = explain_reuse(root, "run-2")
    assert default_explanation == explanation


def test_explain_reuse_notes_and_selection_errors(tmp_path: Path) -> None:
    root = tmp_path / "delta"
    committer = inspection_store(root)

    _commit_creator_attempt(
        committer,
        run_id="run-1",
        step_run_id="1" * 32,
        step_number=0,
        step_name="first",
        params={"k": 1},
        software_digest="a" * 64,
        cache_reuse=CacheReuse(no_match=1),
    )
    _commit_creator_attempt(
        committer,
        run_id="run-1",
        step_run_id="2" * 32,
        step_number=1,
        step_name="whole",
        params={"k": 1},
        software_digest="a" * 64,
        cache_reuse=None,
    )

    first = explain_reuse(root, "run-1", step_number=0)
    assert first.note == "There is no earlier attempt of this operation."

    whole = explain_reuse(root, "run-1", step_name="whole")
    assert whole.cache_reuse is None
    assert whole.note is not None
    assert "No reuse counts" in whole.note

    with pytest.raises(OutcomeSelectionError, match="pipeline run"):
        explain_reuse(root, "")
    with pytest.raises(OutcomeSelectionError, match="No step of this run"):
        explain_reuse(root, "run-1", step_name="missing")


def test_explain_reuse_distinguishes_whole_step_cache_hit_from_stopped_step(
    tmp_path: Path,
) -> None:
    from fixtures.candidate_outputs import (
        lookup_prepared_step_hit,
        prepare_scientific,
        publish_prepared_step,
        reuse_prepared_step,
    )
    from fixtures.retained_results import retained_case

    from artisan.orchestration.engine.retained_step_results import StepUnitFailure
    from artisan.schemas.enums import CachePolicy
    from artisan.schemas.orchestration.step_lifecycle import StepStatus

    root = tmp_path / "delta"
    committer = inspection_store(root)
    case = retained_case(tmp_path, kind="alias")

    # 1. Origin step (succeeded) in run-origin.
    source, admission, receipts = prepare_scientific(
        committer, case, pipeline_run_id="run-origin", step_run_id="a" * 32, count=1
    )
    commit_receipt(committer, receipts[0])
    publish_prepared_step(source, admission)

    # 2. Whole-step cache hit in run-cached (no per-unit cache_reuse breakdown).
    current, selected, _ = prepare_scientific(
        committer, case, pipeline_run_id="run-cached", step_run_id="b" * 32, count=1
    )
    hit = lookup_prepared_step_hit(current, selected, CachePolicy.STEP_COMPLETED)
    assert hit is not None
    reuse_prepared_step(current, selected, hit)

    cached_explanation = explain_reuse(root, "run-cached", step_name="produce")
    assert cached_explanation.cache_reuse is None
    assert cached_explanation.note == "Step reused as a whole from cache."
    assert cached_explanation.compared_pipeline_run_id == "run-origin"
    assert cached_explanation.compared_step_run_id == "a" * 32

    # 3. Whole-step cache hit of a PARTIAL step also reports origin clearly.
    p_src, p_adm, p_rec = prepare_scientific(
        committer,
        case,
        pipeline_run_id="run-partial-src",
        step_run_id="c" * 32,
        step_number=8,
        count=2,
    )
    commit_receipt(committer, p_rec[0])
    publish_prepared_step(
        p_src, p_adm, failures={1: StepUnitFailure(error="unit 1 failed")}
    )
    p_cur, p_sel, _ = prepare_scientific(
        committer,
        case,
        pipeline_run_id="run-partial-hit",
        step_run_id="d" * 32,
        step_number=8,
        count=2,
    )
    p_hit = lookup_prepared_step_hit(p_cur, p_sel, CachePolicy.STEP_COMPLETED)
    assert p_hit is not None
    reuse_prepared_step(p_cur, p_sel, p_hit)

    partial_explanation = explain_reuse(root, "run-partial-hit", step_number=8)
    assert partial_explanation.note == "Step reused as a whole from cache."
    assert partial_explanation.compared_pipeline_run_id == "run-partial-src"
    assert partial_explanation.compared_step_run_id == "c" * 32

    # 4. A failed/stopped step without cache_reuse is NOT called a cache hit.
    tracker = RetainedStepTracker(committer, "run-stopped")
    tracker.create_attempt(
        StepStartRecord(
            step_run_id="e" * 32,
            step_number=0,
            step_name="stopped_step",
            operation_class="synthetic.ops.SyntheticOp",
            params_json="{}",
            input_refs_json="{}",
            compute_backend="local",
            compute_options_json="{}",
            output_roles_json="[]",
            output_types_json="{}",
        )
    )
    tracker.transition("e" * 32, StepStatus.PENDING, StepStatus.RUNNING)
    tracker.transition("e" * 32, StepStatus.RUNNING, StepStatus.FAILED)

    stopped = explain_reuse(root, "run-stopped", step_name="stopped_step")
    assert stopped.cache_reuse is None
    assert stopped.compared_pipeline_run_id is None
    assert stopped.compared_step_run_id is None
    assert stopped.note is not None
    assert "reused as a whole" not in stopped.note
    assert "No reuse counts" in stopped.note
