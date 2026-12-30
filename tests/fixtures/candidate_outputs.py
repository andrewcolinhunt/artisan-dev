"""Small completed candidate steps for output selection and cross-store imports."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from itertools import repeat
from pathlib import Path
from uuid import uuid4

from artisan.execution.lineage.graph import OccurrenceGraph
from artisan.orchestration.engine.retained_inputs import UnitInputs
from artisan.orchestration.engine.retained_step_results import (
    RetainedStepResults,
    StepUnitFailure,
)
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.schemas.artifact.appendable import AppendableArtifact
from artisan.schemas.artifact.file_ref import FileRefArtifact
from artisan.schemas.composites.plan import ExecutionRecipe
from artisan.schemas.enums import CachePolicy, FailurePolicy
from artisan.schemas.execution.admission import AdmissionReference
from artisan.schemas.execution.assignment import AssignmentAttempt, StagedDelivery
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.schemas.specs.output_spec import OutputSpec
from artisan.storage.cache.retained_step_lookup import WholeStepCacheHit
from artisan.storage.io.retained_commit import FailedUnitCommit, RetainedCommitter
from artisan.utils.hashing import compute_content_digest
from fixtures.retained_acceptance import boundary_projection
from fixtures.retained_readers import admit_read_case
from fixtures.retained_results import RetainedCase, _derive, boundary_artifact


@dataclass(frozen=True)
class PreparedStep:
    """In-memory metadata for a prepared test step."""

    step_run_id: str
    step_number: int
    step_name: str
    pipeline_run_id: str
    recipe: ExecutionRecipe
    software_digest: str | None
    assignments: tuple[AdmissionReference, ...]
    units: tuple[UnitInputs, ...]
    failure_policy: FailurePolicy = FailurePolicy.CONTINUE

    @property
    def attempts(self) -> tuple[AssignmentAttempt, ...]:
        return tuple(item.attempt for item in self.assignments)

    @property
    def match_keys(self) -> tuple[str | None, ...]:
        return tuple(item.attempt.match_key for item in self.assignments)


def external_case(scratch: Path, *, appendable: bool = False) -> RetainedCase:
    graph = OccurrenceGraph()
    source = graph.add_input("data", boundary_artifact())
    scratch.mkdir(parents=True, exist_ok=True)
    path = scratch / "content.bin"
    if appendable:
        payload = b'{"record_id": "selected", "value": 1}'
        path.write_bytes(payload + b'\n{"record_id": "remainder", "value": 2}\n')
        artifact = AppendableArtifact.draft(
            "selected", compute_content_digest(payload), len(payload), 7, str(path)
        ).finalize()
    else:
        payload = b"independent complete source bytes\n"
        path.write_bytes(payload)
        artifact = FileRefArtifact.draft(
            str(path), compute_content_digest(payload), len(payload), 7
        ).finalize()
    output = _derive(graph, "produce", artifact, [source])
    return RetainedCase(
        graph.project({"data": [output, output]}, {"data": OutputSpec()}),
        {source: graph.nodes[source].artifact},
        {output: graph.nodes[output].artifact},
    )


def prepare_scientific(
    committer: RetainedCommitter,
    case: RetainedCase,
    *,
    step_run_id: str = "a" * 32,
    pipeline_run_id: str = "synthetic-pipeline",
    step_number: int = 7,
    step_name: str = "produce",
    count: int = 1,
    siblings: Sequence[RetainedCase] = (),
    admit: bool = True,
    failure_policy: FailurePolicy = FailurePolicy.CONTINUE,
) -> tuple[RetainedStepResults, PreparedStep, tuple[StagedDelivery, ...]]:
    recipe = case.recipe
    tracker = RetainedStepTracker(committer, pipeline_run_id)
    tracker.create_attempt(
        StepStartRecord(
            step_run_id=step_run_id,
            step_number=step_number,
            step_name=step_name,
            operation_class=f"{recipe.definition.module}.{recipe.definition.qualname}",
            params_json=recipe.params_json,
            input_refs_json="{}",
            compute_backend="local",
            compute_options_json="{}",
            output_roles_json=json.dumps([item.role for item in recipe.outputs]),
            output_types_json=json.dumps(
                {item.role: item.artifact_type for item in recipe.outputs}
            ),
        )
    )
    cases = (*repeat(case, count), *siblings)
    admitted = tuple(
        admit_read_case(
            committer,
            unit,
            step_run_id=step_run_id,
            pipeline_run_id=pipeline_run_id,
            step_number=step_number,
            unit_index=index,
        )
        for index, unit in enumerate(cases)
    )
    units = tuple(
        UnitInputs(
            assignment=ref.attempt.assignment,
            boundary=boundary_projection(unit),
            artifacts=unit.boundary,
        )
        for (ref, _), unit in zip(admitted, cases, strict=True)
    )
    software_digest = "c" * 64 if admitted else None
    prepared = PreparedStep(
        step_run_id=step_run_id,
        step_number=step_number,
        step_name=step_name,
        pipeline_run_id=pipeline_run_id,
        recipe=recipe,
        software_digest=software_digest,
        assignments=tuple(item[0] for item in admitted),
        units=units,
        failure_policy=failure_policy,
    )
    if admit:
        tracker.start_running(
            step_run_id,
            recipe=recipe,
            software_digest=software_digest,
            total_units=len(admitted),
        )
    return RetainedStepResults(tracker), prepared, tuple(item[1] for item in admitted)


def publish_prepared_step(
    results: RetainedStepResults,
    prepared: PreparedStep,
    *,
    failures: Mapping[int, StepUnitFailure] = (),
    duration_seconds: float | None = None,
    infrastructure_error: str | None = None,
) -> StepResult:
    """Persist any unit failures then publish the terminal step row."""
    failure_map = dict(failures) if not isinstance(failures, Mapping) else failures
    if failure_map:
        failed_commits = []
        for idx, failure in sorted(failure_map.items()):
            attempt = prepared.assignments[idx].attempt
            unit = prepared.units[idx]
            is_exec_failure = failure.failed_delivery is not None
            failed_commits.append(
                FailedUnitCommit(
                    unit_id=(
                        failure.failed_delivery.delivery_id
                        if failure.failed_delivery is not None
                        else uuid4().hex
                    ),
                    pipeline_run_id=prepared.pipeline_run_id,
                    step_run_id=prepared.step_run_id,
                    step_number=prepared.step_number,
                    unit_index=idx,
                    status="failed" if is_exec_failure else "cancelled",
                    match_key=attempt.match_key,
                    recipe_digest=attempt.recipe_digest,
                    software_digest=attempt.software_digest,
                    software_cacheable=attempt.software_cacheable,
                    read_beyond_inputs=False,
                    input_roles=tuple(g.role for g in unit.boundary.boundary_inputs),
                    output_roles=(),
                    error=failure.error,
                    boundary=unit.boundary if is_exec_failure else None,
                    assignment_id=attempt.assignment.assignment_id
                    if is_exec_failure
                    else None,
                    artifacts=unit.artifacts if is_exec_failure else None,
                )
            )
        results.committer.commit_failed_or_cancelled_units(failed_commits)
    return results.publish_step_result(
        prepared.step_run_id,
        recipe=prepared.recipe,
        failures=failure_map,
        duration_seconds=duration_seconds,
        failure_policy=prepared.failure_policy,
        infrastructure_error=infrastructure_error,
    )


def lookup_prepared_step_hit(
    results: RetainedStepResults,
    prepared: PreparedStep,
    policy: CachePolicy,
) -> WholeStepCacheHit | None:
    """Look up a whole-step cache hit for ``prepared``."""
    return results.lookup(
        prepared.step_run_id,
        prepared.step_number,
        policy,
        prepared.match_keys,
        check_cancelled=lambda: None,
    )


def reuse_prepared_step(
    results: RetainedStepResults,
    prepared: PreparedStep,
    hit: WholeStepCacheHit,
    *,
    duration_seconds: float | None = 0.0,
) -> StepResult:
    """Materialize a whole-step cache hit for ``prepared``."""
    return results.reuse(
        hit,
        step_run_id=prepared.step_run_id,
        pipeline_run_id=prepared.pipeline_run_id,
        step_number=prepared.step_number,
        step_name=prepared.step_name,
        attempts=prepared.attempts,
        prepared=prepared.units,
        duration_seconds=duration_seconds,
    )
