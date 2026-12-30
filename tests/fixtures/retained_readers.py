"""Staged scientific fixtures shared by retained readers and cache tests."""

from __future__ import annotations

from collections.abc import Sequence

from fsspec import AbstractFileSystem

from artisan.orchestration.engine.retained_step_results import RetainedStepResults
from artisan.schemas.composites.plan import ExecutionRecipe
from artisan.schemas.enums import CachePolicy
from artisan.schemas.execution.admission import AdmissionReference
from artisan.schemas.execution.assignment import (
    AssignmentAttempt,
    AssignmentIdentity,
    DeliveryIdentity,
    StagedDelivery,
    SuccessfulDelivery,
)
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.storage.cache.retained_identity import with_match_key
from artisan.storage.cache.retained_lookup import RetainedCacheHit, lookup_units
from artisan.storage.cache.retained_step_lookup import WholeStepCacheHit
from artisan.storage.core.retained_reader import RetainedReader
from artisan.storage.io.admission import stage_unit_inputs
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_seal import stage_retained_result
from fixtures.retained_acceptance import boundary_projection
from fixtures.retained_results import RetainedCase

type Backend = tuple[AbstractFileSystem, StorageConfig, str]


def admit_read_case(
    committer: RetainedCommitter,
    case: RetainedCase,
    *,
    step_run_id: str,
    pipeline_run_id: str = "synthetic-pipeline",
    step_number: int = 7,
    unit_index: int = 0,
    recipe: ExecutionRecipe | None = None,
    software_digest: str = "c" * 64,
    replay_of: str | None = None,
    read_beyond_inputs: bool = False,
) -> tuple[AdmissionReference, StagedDelivery]:
    recipe = recipe or case.recipe
    attempt = AssignmentAttempt(
        assignment=AssignmentIdentity(step_run_id=step_run_id, unit_index=unit_index),
        attempt=0,
        generation=0,
        recipe_digest=recipe.digest,
        software_digest=software_digest,
        input_context_digest=case.projection.input_context_digest,
        replay_of_execution_run_id=replay_of,
    )
    attempt = with_match_key(attempt, recipe, case.projection)
    staging_root = f"{committer.delta_root}/staging"
    reference = stage_unit_inputs(
        attempt,
        recipe,
        boundary_projection(case),
        case.boundary,
        pipeline_run_id=pipeline_run_id,
        step_number=step_number,
        admissions_root=f"{staging_root}/admissions",
        files_root=committer.files_root,
        fs=committer.fs,
    )
    receipt = stage_retained_result(
        staging_root,
        SuccessfulDelivery(
            delivery=DeliveryIdentity.new(attempt),
            computation_complete=True,
            cleanup_complete=True,
            read_beyond_inputs=read_beyond_inputs,
        ),
        case.projection,
        case.artifacts,
        pipeline_run_id=pipeline_run_id,
        step_number=step_number,
        fs=committer.fs,
    )
    return reference, receipt


def lookup_unit_hits(
    admissions: Sequence[AdmissionReference],
    *,
    reader: RetainedReader,
    recipe: ExecutionRecipe | None = None,
) -> tuple[RetainedCacheHit, ...]:
    """Look up the units of one step in unit order."""
    del recipe
    attempts = [item.attempt for item in admissions]
    keys = [attempt.match_key for attempt in attempts]
    return lookup_units(
        attempts,
        keys,
        committer=reader.committer,
        check_cancelled=lambda: None,
    ).hits


def lookup_step_hit(
    results: RetainedStepResults,
    step_run_id: str,
    policy: CachePolicy,
    *,
    keys: Sequence[str | None] | None = None,
    assignments: Sequence[AdmissionReference] | None = None,
) -> WholeStepCacheHit | None:
    """Look up a whole earlier step for one running step."""
    state = results.tracker.current_state(step_run_id)
    if keys is None:
        if assignments is not None:
            keys = [item.attempt.match_key for item in assignments]
        else:
            msg = "lookup_step_hit requires keys or assignments"
            raise ValueError(msg)
    return results.lookup(
        step_run_id,
        state.step_number,
        policy,
        keys,
        check_cancelled=lambda: None,
    )
