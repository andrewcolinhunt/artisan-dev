"""Admitted scientific fixtures shared by retained readers and cache tests."""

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
    SealedDelivery,
    SuccessfulDelivery,
)
from artisan.schemas.execution.step_admission import StepAdmission
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.storage.cache.retained_identity import with_match_key
from artisan.storage.cache.retained_lookup import (
    RetainedCacheHit,
    admitted_match_keys,
    lookup_units,
)
from artisan.storage.cache.retained_step_lookup import WholeStepCacheHit
from artisan.storage.core.retained_reader import RetainedReader
from artisan.storage.io.admission import publish_admission, read_admission_record
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_seal import stage_retained_result
from fixtures.retained_acceptance import boundary_projection, verify_each_producer
from fixtures.retained_results import RetainedCase

type Backend = tuple[AbstractFileSystem, StorageConfig, str]


def admit_read_case(
    committer: RetainedCommitter,
    case: RetainedCase,
    *,
    step_run_id: str,
    step_number: int = 7,
    unit_index: int = 0,
    recipe: ExecutionRecipe | None = None,
    software_digest: str = "c" * 64,
    replay_of: str | None = None,
    read_beyond_inputs: bool = False,
) -> tuple[AdmissionReference, SealedDelivery]:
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
    reference = publish_admission(
        attempt,
        recipe,
        boundary_projection(case),
        case.boundary,
        step_number=step_number,
        delta_root=committer.delta_root,
        files_root=committer.files_root,
        fs=committer.fs,
        verify_producer=verify_each_producer(committer),
    )
    committer.journal.admit(attempt, admission_digest=reference.record_digest)
    receipt = stage_retained_result(
        f"{committer.delta_root}/staging",
        SuccessfulDelivery(
            delivery=DeliveryIdentity.new(attempt),
            computation_complete=True,
            cleanup_complete=True,
            read_beyond_inputs=read_beyond_inputs,
        ),
        case.projection,
        case.artifacts,
        fs=committer.fs,
    )
    return reference, receipt


def lookup_unit_hits(
    admissions: Sequence[AdmissionReference],
    *,
    reader: RetainedReader,
    recipe: ExecutionRecipe | None = None,
) -> tuple[RetainedCacheHit, ...]:
    """Look up the frozen units of one step in the order that a step does."""
    committer = reader.committer
    first = admissions[0]
    StepAdmission(
        step_run_id=first.attempt.assignment.step_run_id,
        step_number=0,
        recipe=recipe
        or read_admission_record(
            first, delta_root=committer.delta_root, fs=committer.fs
        ).recipe,
        software_digest=first.attempt.software_digest,
        assignments=tuple(admissions),
    )
    return lookup_units(
        admissions,
        admitted_match_keys(admissions, committer.journal),
        reader=reader,
        check_cancelled=lambda: None,
    ).hits


def lookup_step_hit(
    results: RetainedStepResults, step_run_id: str, policy: CachePolicy
) -> WholeStepCacheHit | None:
    """Look up a whole earlier step for one admitted step."""
    admission = results.tracker.read_admission(step_run_id)
    return results.lookup(
        step_run_id,
        policy,
        admitted_match_keys(admission.assignments, results.committer.journal),
        check_cancelled=lambda: None,
    )
