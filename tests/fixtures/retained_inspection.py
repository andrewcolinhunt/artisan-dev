"""Real retained attempts shared by public inspection and analysis tests."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

from artisan.execution.lineage.graph import OccurrenceGraph
from artisan.execution.recording.delivery_diagnostics import (
    publish_delivery_diagnostics,
)
from artisan.orchestration.engine.retained_step_results import (
    RetainedStepResults,
    StepUnitFailure,
)
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.schemas import Artifact, ArtifactResult, InputReference, OutputSpec
from artisan.schemas.enums import FailurePolicy
from artisan.schemas.execution.assignment import (
    AssignmentAttempt,
    AssignmentIdentity,
    DeliveryIdentity,
    SuccessfulDelivery,
)
from artisan.schemas.execution.delivery_diagnostics import DeliveryDiagnostics
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.orchestration.step_lifecycle import (
    CancellationAcknowledgement,
    CancellationStatus,
)
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.storage.cache.retained_identity import with_match_key
from artisan.storage.core.execution_source import (
    read_execution_source,
    reconstruct_unit_input_boundary,
)
from artisan.storage.io.retained_commit import (
    FailedUnitCommit,
    RetainedCommitter,
    ReusedUnitCommit,
    StagedUnitCommit,
)
from artisan.storage.io.retained_seal import load_done_marker, stage_retained_result
from artisan.storage.io.retained_store import create_retained_store
from fixtures.retained_results import RetainedCase


def inspection_store(root: str | Path) -> RetainedCommitter:
    """Open or initialize this test's store with the ordinary sibling files root."""
    root = Path(root)
    return create_retained_store(
        str(root), str(root.parent / "files"), fs=StorageConfig().filesystem()
    )


def commit_inspection_attempt(
    root: str | Path,
    *,
    run_id: str = "source-run",
    number: int = 0,
    name: str | None = None,
    outputs: Mapping[str, Sequence[Artifact]] | None = None,
    output_types: Mapping[str, str | None] | None = None,
    status: str = "succeeded",
    step_run_id: str | None = None,
    reused_execution_id: str | None = None,
    input_refs: Mapping[str, object] | None = None,
    inputs: Mapping[str, Sequence[Artifact]] | None = None,
    error: str = "fixture failure",
    duration_seconds: float | None = 1.0,
    failed_delivery: bool = True,
    replay_of: str | None = None,
    recorded_pipeline_defaults: bool = False,
    committer: RetainedCommitter | None = None,
) -> tuple[str, str | None]:
    """Publish a real finite attempt over the flat store tables."""
    if committer is None:
        committer = inspection_store(root)
    elif committer.delta_root != str(root):
        msg = "Supplied committer belongs to another Delta root"
        raise ValueError(msg)
    step_run_id = step_run_id or uuid4().hex
    outputs = {"output": ()} if outputs is None else outputs
    case = _case(outputs, inputs or {})
    recipe = case.recipe
    recipe = recipe.model_copy(
        update={
            "definition": recipe.definition.model_copy(
                update={"name": name or f"step-{number}"}
            )
        }
    )
    recipe = recipe.model_copy(
        update={
            "outputs": tuple(
                item.model_copy(update={"artifact_type": "any"})
                if len({artifact.artifact_type for artifact in outputs[item.role]}) > 1
                else item
                for item in recipe.outputs
            )
        }
    )
    if output_types is not None:
        recipe = recipe.model_copy(
            update={
                "outputs": tuple(
                    item.model_copy(update={"artifact_type": output_types[item.role]})
                    for item in recipe.outputs
                )
            }
        )

    source_unit = None
    boundary = case.projection.model_copy(
        update={
            "exports": (),
            "support": (),
            "parents": (),
            "associations": (),
            "references": (),
            "occurrences": tuple(
                item
                for item in case.projection.occurrences
                if item.address in case.projection.boundary_addresses()
            ),
        }
    )
    boundary_artifacts = case.boundary
    if reused_execution_id is not None:
        source_unit = read_execution_source(committer, reused_execution_id)
        assert source_unit is not None
        recipe = source_unit.recipe
        boundary = reconstruct_unit_input_boundary(committer, source_unit)

    tracker = RetainedStepTracker(committer, run_id)
    tracker.create_attempt(
        StepStartRecord(
            step_run_id=step_run_id,
            step_number=number,
            step_name=name or f"step-{number}",
            operation_class=f"{recipe.definition.module}.{recipe.definition.qualname}",
            params_json=recipe.params_json,
            input_refs_json=json.dumps(input_refs or {}),
            compute_backend="local",
            compute_options_json=json.dumps(
                {
                    "pipeline_name": run_id,
                    "pipeline_default_step_runner": "local",
                    "pipeline_default_runner_requires_instance": False,
                    "application_modules": [],
                }
            )
            if recorded_pipeline_defaults
            else "{}",
            output_roles_json=json.dumps(sorted(item.role for item in recipe.outputs)),
            output_types_json=json.dumps(
                {item.role: item.artifact_type for item in recipe.outputs}
            ),
            replay_of_execution_run_id=replay_of,
        )
    )
    if status == "pending":
        return step_run_id, None
    if status == "skipped":
        tracker.skip_pending(step_run_id)
        return step_run_id, None

    unit_count = 2 if status == "partial" else 1
    attempts = [
        with_match_key(
            AssignmentAttempt(
                assignment=AssignmentIdentity(
                    step_run_id=step_run_id, unit_index=index
                ),
                attempt=0,
                generation=0,
                recipe_digest=recipe.digest,
                software_digest="c" * 64,
                input_context_digest=boundary.input_context_digest,
                replay_of_execution_run_id=replay_of,
            ),
            recipe,
            boundary,
        )
        for index in range(unit_count)
    ]
    tracker.start_running(
        step_run_id,
        recipe=recipe,
        software_digest="c" * 64,
        total_units=unit_count,
    )
    if status == "running":
        return step_run_id, None

    coordinator = RetainedStepResults(tracker)
    exec_id: str | None = None
    if status in {"succeeded", "partial"}:
        if source_unit is not None:
            reused_uid = uuid4().hex
            committer.commit_reused_batch(
                [
                    ReusedUnitCommit(
                        unit_id=reused_uid,
                        pipeline_run_id=run_id,
                        step_run_id=step_run_id,
                        step_number=number,
                        unit_index=0,
                        match_key=attempts[0].match_key,
                        recipe_digest=attempts[0].recipe_digest,
                        software_digest=attempts[0].software_digest,
                        software_cacheable=True,
                        source_unit_id=source_unit.unit_id,
                        target_boundary=boundary,
                        assignment_id=attempts[0].assignment.assignment_id,
                        input_roles=source_unit.input_roles,
                        output_roles=source_unit.output_roles,
                        replay_of_unit_id=replay_of,
                    )
                ]
            )
            exec_id = source_unit.unit_id
        else:
            delivery = DeliveryIdentity.new(attempts[0])
            staged = stage_retained_result(
                f"{committer.delta_root}/staging",
                SuccessfulDelivery(
                    delivery=delivery,
                    computation_complete=True,
                    cleanup_complete=True,
                    read_beyond_inputs=False,
                ),
                case.projection,
                case.artifacts,
                pipeline_run_id=run_id,
                step_number=number,
                fs=committer.fs,
                artifact_fs=committer.fs,
            )
            marker = load_done_marker(staged.done_uri)
            committer.commit_completed_batch(
                [
                    StagedUnitCommit(
                        done_uri=staged.done_uri,
                        marker=marker,
                        boundary_artifacts=case.boundary,
                    )
                ]
            )
            exec_id = delivery.delivery_id

    if status == "cancelled":
        for cancellation in (
            CancellationStatus.REQUESTED,
            CancellationStatus.CONFIRMED,
        ):
            coordinator.record_cancellation(
                step_run_id, CancellationAcknowledgement(cancellation)
            )

    failures: dict[int, StepUnitFailure] = {}
    failed_commits: list[FailedUnitCommit] = []
    for index, attempt in enumerate(attempts):
        if index == 0 and exec_id is not None:
            continue
        f_delivery = DeliveryIdentity.new(attempt) if failed_delivery else None
        failures[index] = StepUnitFailure(error=error, failed_delivery=f_delivery)
        failed_commits.append(
            FailedUnitCommit(
                unit_id=f_delivery.delivery_id
                if f_delivery is not None
                else uuid4().hex,
                pipeline_run_id=run_id,
                step_run_id=step_run_id,
                step_number=number,
                unit_index=index,
                status="failed" if f_delivery is not None else "cancelled",
                match_key=attempt.match_key,
                recipe_digest=attempt.recipe_digest,
                software_digest=attempt.software_digest,
                software_cacheable=True,
                read_beyond_inputs=False,
                input_roles=tuple(g.role for g in boundary.boundary_inputs),
                output_roles=(),
                error=error,
                boundary=boundary if f_delivery is not None else None,
                assignment_id=attempt.assignment.assignment_id
                if f_delivery is not None
                else None,
                artifacts=boundary_artifacts if f_delivery is not None else None,
                replay_of_unit_id=replay_of,
            )
        )
    if failed_commits:
        committer.commit_failed_or_cancelled_units(failed_commits)

    coordinator.publish_step_result(
        step_run_id,
        recipe=recipe,
        failures=failures,
        duration_seconds=duration_seconds,
        failure_policy=FailurePolicy.CONTINUE,
    )
    if exec_id is not None:
        return step_run_id, exec_id
    if 0 in failures and failures[0].failed_delivery is not None:
        return step_run_id, failures[0].failed_delivery.delivery_id
    return step_run_id, None


def commit_observed_execution(
    root: str | Path,
    *,
    run_id: str = "run1",
    number: int = 0,
    name: str | None = None,
    success: bool = False,
    error: str = "fixture failure",
    envelope: dict[str, Any] | None = None,
    timestamp: datetime | None = None,
) -> str:
    """Commit one execution together with what its worker observed."""
    committer = inspection_store(root)
    name = name or "observed"
    _, execution_run_id = commit_inspection_attempt(
        root,
        run_id=run_id,
        number=number,
        name=name,
        status="succeeded" if success else "failed",
        error=error,
        committer=committer,
    )
    assert execution_run_id is not None
    source = read_execution_source(committer, execution_run_id)
    assert source is not None
    attempt = AssignmentAttempt(
        assignment=source.assignment,
        attempt=0,
        generation=0,
        recipe_digest=source.recipe.digest,
        software_digest=source.software_digest,
        software_cacheable=source.software_cacheable,
        input_context_digest="0" * 32,
        replay_of_execution_run_id=source.replay_of_unit_id,
    )
    delivery = DeliveryIdentity(attempt=attempt, delivery_id=source.unit_id)
    publish_delivery_diagnostics(
        DeliveryDiagnostics(
            delivery=delivery,
            timestamp_start=timestamp or datetime.now(UTC),
            outcome="success" if success else "science",
            cleanup="closed",
            duration_seconds=1.0,
            invocations=(),
            omitted_invocations=0,
            phase=None if success else "execute",
            call_path=(),
            error=None if success else error,
            error_envelope=envelope,
        ),
        delta_root=committer.delta_root,
        fs=committer.fs,
    )
    return execution_run_id


def _case(
    outputs: Mapping[str, Sequence[Artifact]],
    inputs: Mapping[str, Sequence[Artifact]],
) -> RetainedCase:
    graph = OccurrenceGraph()
    boundary = {
        role: tuple(graph.add_input(role, artifact) for artifact in items)
        for role, items in inputs.items()
    }
    result = ArtifactResult(
        artifacts={role: [] for role in outputs}, lineage={role: [] for role in outputs}
    )
    for role, items in outputs.items():
        for artifact in items:
            result.add_artifact(
                role,
                artifact,
                sources={
                    source_role: [
                        InputReference(
                            invocation_id="produce",
                            role=source_role,
                            index=index,
                            artifact_id=graph.nodes[address].artifact.artifact_id,
                        )
                        for index, address in enumerate(addresses)
                    ]
                    for source_role, addresses in boundary.items()
                    if addresses
                },
            )
    specs = {
        role: OutputSpec(required=False, derives_from={"inputs": list(inputs)})
        for role in outputs
    }
    addresses = graph.record_result("produce", boundary, result, specs)
    projection = graph.project(addresses, specs)
    return RetainedCase(
        projection,
        {
            address: graph.nodes[address].artifact
            for items in boundary.values()
            for address in items
        },
        {
            address: graph.nodes[address].artifact
            for items in addresses.values()
            for address in items
        },
    )
