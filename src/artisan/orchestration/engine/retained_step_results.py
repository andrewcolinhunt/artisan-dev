"""Publish step-level results, whole-step reuse, and ordered scientific outputs."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import polars as pl

from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.schemas.artifact.types import ArtifactTypes
from artisan.schemas.composites.plan import ExecutionRecipe
from artisan.schemas.enums import CachePolicy, FailurePolicy, TablePath
from artisan.schemas.execution.assignment import AssignmentAttempt, DeliveryIdentity
from artisan.schemas.orchestration.step_lifecycle import (
    CancellationAcknowledgement,
    StepDisposition,
    StepStatus,
    classify_step_status,
)
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage.cache.retained_identity import match_inputs
from artisan.storage.cache.retained_step_lookup import (
    WholeStepCacheHit,
    lookup_completed_step,
    reused_step_result,
)
from artisan.storage.core.fixed_store_view import FixedStoreView
from artisan.storage.core.provenance_rows import to_local_occurrence_key
from artisan.storage.core.retained_reader import AcceptedRole, RetainedReader
from artisan.storage.io.retained_commit import (
    FailedUnitCommit,
    RetainedCommitter,
    ReusedUnitCommit,
)
from artisan.storage.io.seal_adoption import summarize_step_units

if TYPE_CHECKING:
    from artisan.orchestration.engine.retained_inputs import UnitInputs


@dataclass(frozen=True)
class StepUnitFailure:
    """One failed or cancelled unit outcome collected during step execution."""

    error: str
    failed_delivery: DeliveryIdentity | None = None


def read_scientific_outputs(
    committer: RetainedCommitter,
    state: StepState,
    *,
    view: FixedStoreView | None = None,
    recorded: bool = False,
) -> tuple[AcceptedRole, ...]:
    """Read ordered accepted output occurrences for a SUCCEEDED or PARTIAL step."""
    if state.status not in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}:
        return ()
    if view is None:
        view = FixedStoreView(committer, committer.capture_snapshot())
    unit_rows = (
        view.scan_raw(TablePath.UNITS)
        .filter(
            (pl.col("step_run_id") == state.step_run_id)
            & pl.col("status").is_in(["completed", "reused"])
        )
        .sort("unit_index")
        .select("unit_id")
        .collect()
    )
    unit_ids = unit_rows["unit_id"].to_list()
    if not unit_ids:
        return ()
    reader = RetainedReader(committer)
    results = reader.read_units(unit_ids, view=view, recorded=recorded)
    roles = _ordered_output_roles(state)
    return tuple(
        AcceptedRole(
            role,
            tuple(
                artifact
                for res in results
                for group in res.outputs
                if group.role == role
                for artifact in group.occurrences
            ),
        )
        for role in roles
    )


def _ordered_output_roles(state: StepState) -> list[str]:
    if state.recipe_json:
        recipe = ExecutionRecipe.model_validate_json(state.recipe_json)
        if not recipe.runtime_defined_outputs:
            return [output.role for output in recipe.outputs]
    return sorted(state.output_roles)


class RetainedStepResults:
    """Whole-step cache reuse and terminal step publication over flat Delta tables."""

    def __init__(self, tracker: RetainedStepTracker) -> None:
        self.tracker = tracker
        self.committer = tracker.committer
        self.reader = RetainedReader(self.committer)

    def record_cancellation(
        self,
        step_run_id: str,
        acknowledgement: CancellationAcknowledgement,
    ) -> StepState:
        """Record a cancellation status transition on an active attempt."""
        return self.tracker.record_cancellation(step_run_id, acknowledgement)

    def lookup(
        self,
        step_run_id: str,
        step_number: int,
        cache_policy: CachePolicy,
        keys: Sequence[str | None],
        *,
        check_cancelled: Callable[[], None],
    ) -> WholeStepCacheHit | None:
        """Look up an exact historical step match for whole-step reuse."""
        return lookup_completed_step(
            step_run_id=step_run_id,
            step_number=step_number,
            keys=keys,
            cache_policy=cache_policy,
            committer=self.committer,
            check_cancelled=check_cancelled,
        )

    def reuse(
        self,
        hit: WholeStepCacheHit,
        *,
        step_run_id: str,
        pipeline_run_id: str,
        step_number: int,
        step_name: str,
        attempts: Sequence[AssignmentAttempt],
        prepared: Sequence[UnitInputs],
        duration_seconds: float | None,
    ) -> StepResult:
        """Materialize a whole-step cache hit (including PARTIAL failed units)."""
        reused_commits: list[ReusedUnitCommit] = []
        failed_commits: list[FailedUnitCommit] = []
        for attempt, unit, src in zip(
            attempts, prepared, hit.source_units, strict=True
        ):
            new_unit_id = uuid4().hex
            input_roles = tuple(g.role for g in unit.boundary.boundary_inputs)
            if src.status in {"completed", "reused"}:
                key_remap = _compute_key_remap(
                    self.reader,
                    src.origin_unit_id,
                    unit,
                )
                reused_commits.append(
                    ReusedUnitCommit(
                        unit_id=new_unit_id,
                        pipeline_run_id=pipeline_run_id,
                        step_run_id=step_run_id,
                        step_number=step_number,
                        unit_index=attempt.assignment.unit_index,
                        match_key=attempt.match_key,
                        recipe_digest=attempt.recipe_digest,
                        software_digest=attempt.software_digest,
                        software_cacheable=attempt.software_cacheable,
                        source_unit_id=src.origin_unit_id,
                        target_boundary=unit.boundary,
                        assignment_id=attempt.assignment.assignment_id,
                        input_roles=input_roles,
                        output_roles=src.output_roles,
                        key_remap=key_remap,
                        duration_seconds=0.0,
                    )
                )
            else:
                failed_commits.append(
                    FailedUnitCommit(
                        unit_id=new_unit_id,
                        pipeline_run_id=pipeline_run_id,
                        step_run_id=step_run_id,
                        step_number=step_number,
                        unit_index=attempt.assignment.unit_index,
                        status=src.status,
                        match_key=attempt.match_key,
                        recipe_digest=attempt.recipe_digest,
                        software_digest=attempt.software_digest,
                        software_cacheable=attempt.software_cacheable,
                        read_beyond_inputs=False,
                        input_roles=input_roles,
                        output_roles=(),
                        error=src.error,
                        boundary=unit.boundary if src.status == "failed" else None,
                        assignment_id=attempt.assignment.assignment_id
                        if src.status == "failed"
                        else None,
                        reused_from_unit_id=src.origin_unit_id
                        if src.status == "failed"
                        else None,
                    )
                )
        if reused_commits:
            self.committer.commit_reused_batch(reused_commits)
        if failed_commits:
            self.committer.commit_failed_or_cancelled_units(failed_commits)

        result = reused_step_result(
            hit.source_state,
            step_run_id=step_run_id,
            step_number=step_number,
            step_name=step_name,
            duration_seconds=duration_seconds,
        )
        self.tracker.publish_terminal(
            step_run_id,
            result=result,
            reused_count=len(reused_commits),
        )
        return result

    def publish_step_result(
        self,
        step_run_id: str,
        *,
        recipe: ExecutionRecipe,
        failures: Mapping[int, StepUnitFailure],
        duration_seconds: float | None,
        failure_policy: FailurePolicy,
        infrastructure_error: str | None = None,
        extra_metadata: Mapping[str, Any] | None = None,
        unit_metadata: Mapping[str, Any] | None = None,
    ) -> StepResult:
        """Compute counts, roles, types, and status from settled units and publish Phase 6."""
        state = self.tracker.current_state(step_run_id)
        summary = summarize_step_units(self.committer, state)
        succeeded = summary.completed_count + summary.reused_count
        failed = summary.failed_count + summary.cancelled_count
        total = max(summary.total_units, succeeded + failed)
        status = classify_step_status(
            succeeded,
            failed,
            failure_policy,
            infrastructure_error=infrastructure_error is not None,
            cancellation_status=state.cancellation_status,
        )
        usable = status in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}
        disposition = (
            (
                StepDisposition.CACHE_HIT
                if total > 0 and summary.reused_count == total
                else StepDisposition.EXECUTED
            )
            if usable
            else None
        )
        output_roles, output_types = (
            _resolve_step_outputs(self.committer, step_run_id, recipe)
            if usable
            else ([], {})
        )
        error: str | None = None
        if status in {StepStatus.FAILED, StepStatus.CANCELLED}:
            error = infrastructure_error or _first_error(
                failures, summary.errors_by_index
            )
        elif status == StepStatus.PARTIAL:
            error = _first_error(failures, summary.errors_by_index)
        metadata: dict[str, Any] = dict(state.metadata)
        if unit_metadata:
            metadata.update(unit_metadata)
        if extra_metadata:
            metadata.update(extra_metadata)
        result = StepResult(
            step_name=state.step_name,
            step_number=state.step_number,
            status=status,
            disposition=disposition,
            cancellation_status=state.cancellation_status,
            error=error,
            total_count=0 if status == StepStatus.CANCELLED else total,
            succeeded_count=0 if status == StepStatus.CANCELLED else succeeded,
            failed_count=0 if status == StepStatus.CANCELLED else failed,
            output_roles=frozenset(output_roles),
            output_types=output_types,
            duration_seconds=duration_seconds,
            metadata=metadata,
            step_run_id=step_run_id,
        )
        self.tracker.publish_terminal(
            step_run_id,
            result=result,
            reused_count=summary.reused_count,
            error=error,
            metadata=metadata,
        )
        return result


def _compute_key_remap(
    reader: RetainedReader,
    source_unit_id: str,
    target_unit: UnitInputs,
) -> dict[str, str]:
    """Compute unit-local key remap from ``source_unit_id`` to ``target_unit``."""
    orig = reader.read_unit(source_unit_id, recorded=True)
    orig_boundary = orig.projection.model_copy(
        update={
            "exports": (),
            "support": (),
            "parents": (),
            "associations": (),
            "references": (),
            "occurrences": tuple(
                item
                for item in orig.projection.occurrences
                if item.address in orig.projection.boundary_addresses()
            ),
        }
    )
    mapping = match_inputs(orig_boundary, target_unit.boundary)
    return {
        to_local_occurrence_key(
            src_addr, orig.assignment.assignment_id
        ): to_local_occurrence_key(dst_addr, target_unit.assignment.assignment_id)
        for src_addr, dst_addr in mapping.items()
    }


def _resolve_step_outputs(
    committer: RetainedCommitter, step_run_id: str, recipe: ExecutionRecipe
) -> tuple[list[str], dict[str, str | None]]:
    if not recipe.runtime_defined_outputs:
        return (
            [item.role for item in recipe.outputs],
            {item.role: item.artifact_type for item in recipe.outputs},
        )
    settled = (
        committer.scan_table(TablePath.UNITS)
        .filter(
            (pl.col("step_run_id") == step_run_id)
            & pl.col("status").is_in(["completed", "reused"])
        )
        .select("unit_id")
    )
    rows = (
        committer.scan_table(TablePath.PROVENANCE_OCCURRENCES)
        .filter(pl.col("kind") == "output")
        .join(settled, on="unit_id", how="semi")
        .select("role", "artifact_type")
        .unique()
        .collect()
    )
    found: dict[str, set[str]] = {}
    for role, atype in rows.iter_rows():
        if role is not None:
            found.setdefault(role, set()).add(atype)
    output_types: dict[str, str | None] = {
        role: next(iter(types)) if len(types) == 1 else ArtifactTypes.ANY
        for role, types in sorted(found.items())
    }
    return sorted(found), output_types


def _first_error(
    failures: Mapping[int, StepUnitFailure], errors_by_index: Mapping[int, str]
) -> str | None:
    if failures:
        first_idx = min(failures)
        return failures[first_idx].error
    if errors_by_index:
        return errors_by_index[min(errors_by_index)]
    return None
