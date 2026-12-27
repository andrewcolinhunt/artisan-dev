"""Portable run inspection using verified lifecycle and original source selections."""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Literal

import polars as pl
from fsspec.implementations.local import LocalFileSystem

from artisan.errors import StoreIntegrityError
from artisan.orchestration.engine.retained_execution_query import (
    ExecutionMembership,
    _step_members,
)
from artisan.orchestration.engine.retained_run_status import (
    _started_at_by_attempt,
    _summarize_runs,
)
from artisan.orchestration.run_status import RunStatus, _iso, _step_status
from artisan.schemas.enums import TablePath
from artisan.schemas.orchestration.step_lifecycle import (
    TERMINAL_STEP_STATUSES,
    CancellationStatus,
    StepDisposition,
    StepStatus,
)
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.orchestration.step_state import StepState
from artisan.schemas.provenance.projection import ProjectedOccurrence
from artisan.storage._publication_filesystem import _PublicationFileSystem
from artisan.storage._publication_policy import PublicationPolicy
from artisan.storage._publication_runs import (
    InspectedCuratorSelection,
    InspectedCurrentUnits,
    InspectedFailedResult,
    InspectedOwnershipResolution,
    InspectedRedaction,
    InspectedRuns,
    InspectedSelection,
    InspectedStep,
    InspectedUnit,
    InspectedWholeReuse,
)
from artisan.storage._retained_publication import (
    PublicationExport,
    RetainedInspectionManifest,
    _finish_inspection,
    _inspection_digest,
    _owned_destination,
    _write_inspection,
)
from artisan.storage.core.artifact_query import ArtifactRef, _parse_metadata
from artisan.storage.core.curator_view import capture_curator_view
from artisan.storage.core.execution_source import (
    CuratorExecutionSource,
    ExecutionSource,
    FailedScientificExecutionSource,
    _read_execution_source,
)
from artisan.storage.core.retained_reader import RetainedReader
from artisan.storage.core.step_history import (
    decode_step_history,
    read_step_history,
    select_current_steps,
)
from artisan.storage.core.table_schemas import STEPS_SCHEMA
from artisan.storage.io.curator_control import CandidatePlan
from artisan.storage.io.curator_plan import CuratorCommitPlan
from artisan.storage.io.curator_reuse_plan import CuratorReusePlan
from artisan.storage.io.ownership_resolution import (
    is_valid_ownership_resolution,
    read_all_ownership_resolutions,
)
from artisan.storage.io.repair_report import RepairItem
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_repair import _assignment_items, _plans
from artisan.storage.io.step_result_plan import (
    CurrentStepUnits,
    StepResultPlan,
    StepUnitResolution,
    WholeStepReuse,
)
from artisan.storage.io.table_payload import capture_table_payload, stage_table_payload
from artisan.utils.hashing import canonical_json_bytes, compute_content_digest


@dataclass(frozen=True)
class _CapturedRuns:
    rows: pl.DataFrame
    selections: tuple[InspectedStep, ...]
    failed_sources: tuple[InspectedFailedResult, ...]
    redactions: tuple[InspectedRedaction, ...]
    ownership_resolutions: tuple[InspectedOwnershipResolution, ...]
    fingerprint: str


def export_retained_runs(
    reader: RetainedReader, destination: Path, *, redact: Sequence[str] = ()
) -> PublicationExport:
    """Copy a quiescent source with historical run selections, never control authority."""
    policy = PublicationPolicy.create(redact)
    captured = _capture_runs(reader.committer, policy)
    with _owned_destination(reader, destination) as target:
        manifest = _write_inspection(reader, target, policy)
        with TemporaryDirectory(prefix="artisan-publication-runs-") as scratch:
            lifecycle = stage_table_payload(
                TablePath.STEPS.value,
                "run-lifecycle.parquet",
                captured.rows.iter_rows(named=True),
                STEPS_SCHEMA,
                str(target),
                Path(scratch),
                LocalFileSystem(),
            )
        runs = InspectedRuns(
            lifecycle=lifecycle,
            selections=captured.selections,
            failed_sources=captured.failed_sources,
            redactions=captured.redactions,
            ownership_resolutions=captured.ownership_resolutions,
        )
        fresh = _capture_runs(reader.committer, policy)
        if fresh.fingerprint != captured.fingerprint:
            msg = "Source changed during run inspection export"
            raise StoreIntegrityError(msg)
        payload = manifest.model_dump(mode="json", exclude={"inspection_digest"})
        payload["runs"] = runs.model_dump(mode="json")
        manifest = RetainedInspectionManifest.model_validate(
            {**payload, "inspection_digest": _inspection_digest(payload)}
        )
        publication = _finish_inspection(target, manifest)
        _read_runs(publication)
        return publication


def _capture_runs(
    committer: RetainedCommitter, policy: PublicationPolicy
) -> _CapturedRuns:
    with committer._read_snapshot() as read:
        rows, attempts = read_step_history(read)
        raw_resolutions = read_all_ownership_resolutions(
            committer.delta_root, committer.fs
        )
        attempts_by_id = {state.step_run_id: state for state in attempts}
        for step_id, record in raw_resolutions.items():
            target = attempts_by_id.get(step_id)
            if target is None or not is_valid_ownership_resolution(record, target):
                msg = "Ownership resolution does not match a terminal unknown-cancellation attempt"
                raise StoreIntegrityError(msg)
        if read.controls.filter(pl.col("state") != "complete").height or any(
            state.status not in TERMINAL_STEP_STATUSES
            or state.cancellation_status == CancellationStatus.REQUESTED
            or (
                state.cancellation_status == CancellationStatus.UNKNOWN
                and not is_valid_ownership_resolution(
                    raw_resolutions.get(state.step_run_id), state
                )
            )
            for state in attempts
        ):
            msg = "Run publication requires all owners and attempts quiescent"
            raise StoreIntegrityError(msg)
        issues: list[RepairItem] = []
        plans = _plans(committer, read, issues)
        if issues or any(
            read.completed_control_plan(owner) != plan for owner, plan in plans.items()
        ):
            msg = "Run publication has incomplete selected evidence"
            raise StoreIntegrityError(msg)
        assignments = committer.journal.all_states()
        resolved = {
            reference.attempt.assignment.assignment_id
            for plan in plans.values()
            if isinstance(plan, StepResultPlan)
            for reference in plan.decision_admissions
        }
        # A unit cancelled without a result is settled, because its step has ended.
        if any(
            item.classification != "ineligible"
            for item in _assignment_items(assignments, plans, resolved)
        ):
            msg = "Run publication has unresolved assignment ownership"
            raise StoreIntegrityError(msg)
        sources: dict[str, ExecutionSource] = {}

        def resolve(identity: str) -> ExecutionSource:
            if identity not in sources:
                source = _read_execution_source(read, identity)
                if source is None:
                    msg = "Inspection selection has no original execution"
                    raise StoreIntegrityError(msg)
                sources[identity] = source
            return sources[identity]

        selections = []
        redactions: list[InspectedRedaction] = []
        owners = set(read.controls["logical_commit_id"])
        for state in sorted(attempts, key=lambda item: item.step_run_id):
            owner = f"step_result:{state.step_run_id}"
            if owner not in owners:
                continue
            plan = read.completed_control_plan(owner)
            if (
                isinstance(plan, CuratorCommitPlan)
                and plan.table(TablePath.EXECUTIONS.value) is None
            ):
                continue
            members = tuple(_step_members(read, state, resolve))
            selections.append(_selection(plan, state, members, policy, redactions))
        failed = tuple(
            _failed_source(source)
            for _, source in sorted(sources.items())
            if isinstance(source, FailedScientificExecutionSource)
        )
        rows = (
            rows.select(list(STEPS_SCHEMA))
            .unique()
            .sort("step_run_id", "state_sequence")
        )
        ownership_resolutions: list[InspectedOwnershipResolution] = []
        for step_id in sorted(raw_resolutions):
            record = raw_resolutions[step_id]
            sanitized_reason = policy.text(record.reason)
            if sanitized_reason != record.reason:
                redactions.append(
                    InspectedRedaction(
                        step_run_id=record.step_run_id,
                        location="ownership_resolution",
                        index=0,
                        field="reason",
                    )
                )
            inspected_res = InspectedOwnershipResolution(
                step_run_id=record.step_run_id,
                resolved_at=record.resolved_at,
                resolution=record.resolution,
                termination_evidence=record.termination_evidence,
                reason=sanitized_reason,
                prior_status=record.prior_status,
                prior_cancellation_status=record.prior_cancellation_status,
            )
            policy.protected(
                inspected_res.model_dump(mode="json"),
                "ownership resolution assertions",
            )
            ownership_resolutions.append(inspected_res)
        view = capture_curator_view(committer, _read=read)
        fingerprint = compute_content_digest(
            canonical_json_bytes(
                {
                    "view": view.model_dump(mode="json"),
                    "rows": rows.with_columns(
                        pl.col("timestamp").cast(pl.Int64)
                    ).to_dicts(),
                    "selections": [item.model_dump(mode="json") for item in selections],
                    "failed_sources": [item.model_dump(mode="json") for item in failed],
                    "ownership_resolutions": [
                        item.model_dump(mode="json") for item in ownership_resolutions
                    ],
                    "assignments": [
                        (
                            state.attempt.assignment.assignment_id,
                            state.sequence,
                            state.admission_digest,
                        )
                        for state in assignments
                    ],
                }
            )
        )
        sanitized = []
        for row in rows.iter_rows(named=True):
            copied = policy.row(TablePath.STEPS.value, row, {})
            for field in ("error", "input_refs_json"):
                before, after = row[field], copied[field]
                if field == "input_refs_json":
                    before, after = json.loads(before), json.loads(after)
                if before != after:
                    redactions.append(
                        InspectedRedaction(
                            step_run_id=row["step_run_id"],
                            location="lifecycle",
                            index=row["state_sequence"],
                            field=field,
                        )
                    )
            sanitized.append(copied)
        for source in failed:
            policy.protected(
                source.model_dump(mode="json"), "failed execution assertions"
            )
        return _CapturedRuns(
            pl.DataFrame(sanitized, schema=STEPS_SCHEMA),
            tuple(selections),
            failed,
            tuple(
                sorted(
                    redactions,
                    key=lambda item: (
                        item.step_run_id,
                        item.location,
                        item.index,
                        item.field,
                    ),
                )
            ),
            tuple(ownership_resolutions),
            fingerprint,
        )


def _failed_source(source: FailedScientificExecutionSource) -> InspectedFailedResult:
    assert source.unit.failed_delivery is not None
    return InspectedFailedResult(
        delivery=source.unit.failed_delivery,
        step_run_id=source.plan.step_run_id,
        plan_digest=source.plan.plan_digest,
        admission_digest=source.unit.admission.record_digest,
        recipe=source.admission.recipe,
    )


def _diagnostic(
    value: str | None,
    policy: PublicationPolicy,
    redactions: list[InspectedRedaction],
    *,
    step_run_id: str,
    location: Literal["result", "unit", "selection"],
    index: int = 0,
    field: Literal["error", "infrastructure_error"] = "error",
) -> str | None:
    copied = policy.text(value) if value is not None else None
    if copied != value:
        redactions.append(
            InspectedRedaction(
                step_run_id=step_run_id,
                location=location,
                index=index,
                field=field,
            )
        )
    return copied


def _selection(
    plan: CandidatePlan,
    state: StepState,
    members: tuple[ExecutionMembership, ...],
    policy: PublicationPolicy,
    redactions: list[InspectedRedaction],
) -> InspectedStep:
    selection: InspectedSelection
    result = state.to_step_result().model_dump(mode="json")
    result["error"] = _diagnostic(
        state.error,
        policy,
        redactions,
        step_run_id=state.step_run_id,
        location="result",
    )
    if isinstance(plan, StepResultPlan):
        if isinstance(plan.selection, WholeStepReuse):
            selection = InspectedWholeReuse(
                source_step_run_id=plan.selection.source_step_run_id,
                source_plan_digest=plan.selection.source_plan_digest,
                cache_policy=plan.selection.cache_policy,
            )
        else:
            assert isinstance(plan.selection, CurrentStepUnits)
            selection = InspectedCurrentUnits(
                units=tuple(
                    InspectedUnit(
                        unit_index=index,
                        execution_run_id=_unit_execution_id(unit),
                        reused=unit.reused,
                        error=_diagnostic(
                            unit.error,
                            policy,
                            redactions,
                            step_run_id=state.step_run_id,
                            location="unit",
                            index=index,
                        ),
                    )
                    for index, unit in enumerate(plan.selection.units)
                ),
                failure_policy=plan.selection.failure_policy,
                infrastructure_error=_diagnostic(
                    plan.selection.infrastructure_error,
                    policy,
                    redactions,
                    step_run_id=state.step_run_id,
                    location="selection",
                    field="infrastructure_error",
                ),
            )
    else:
        if not isinstance(plan, (CuratorCommitPlan, CuratorReusePlan)):
            msg = "Run selection has an incompatible source plan"
            raise StoreIntegrityError(msg)
        if len(members) != 1 or not isinstance(
            members[0].source, CuratorExecutionSource
        ):
            msg = "Curator inspection lacks one original execution"
            raise StoreIntegrityError(msg)
        source = members[0].source
        selection = InspectedCuratorSelection(
            source_step_run_id=source.plan.step_run_id,
            source_plan_digest=source.plan.plan_digest,
            execution_run_id=str(source.execution_record["execution_run_id"]),
        )
    selected = InspectedStep(
        step_run_id=state.step_run_id,
        plan_digest=plan.plan_digest,
        result=StepResult.model_validate(result),
        selection=selection,
    )
    policy.protected(selected.model_dump(mode="json"), "run selection assertions")
    return selected


def _unit_execution_id(unit: StepUnitResolution) -> str | None:
    if unit.receipt is not None:
        return unit.receipt.delivery.delivery_id
    if unit.failed_delivery is not None:
        return unit.failed_delivery.delivery_id
    return None


@dataclass(frozen=True)
class _ReadRuns:
    manifest: RetainedInspectionManifest
    rows: pl.DataFrame
    attempts: list[StepState]
    index: pl.DataFrame


def _read_runs(publication: PublicationExport) -> _ReadRuns:
    manifest = publication.metadata()
    runs = manifest.runs
    if runs is None:
        msg = "Inspection bundle has no run inventory"
        raise ValueError(msg)
    with TemporaryDirectory(prefix="artisan-publication-runs-") as scratch:
        captured = capture_table_payload(
            runs.lifecycle,
            directory=str(publication.directory),
            scratch=Path(scratch),
            expected_schema=STEPS_SCHEMA,
            fs=_PublicationFileSystem(publication.directory),
        )
        rows = pl.read_parquet(captured.path)
    attempts = _validate_run_rows(manifest, rows)
    return _ReadRuns(manifest, rows, attempts, publication._artifact_index(manifest))


def _validate_run_rows(
    manifest: RetainedInspectionManifest, rows: pl.DataFrame
) -> list[StepState]:
    """Validate one already captured inspection lifecycle without reopening files."""
    runs = manifest.runs
    if runs is None:
        msg = "Inspection bundle has no run inventory"
        raise ValueError(msg)
    if not rows.equals(rows.unique().sort("step_run_id", "state_sequence")):
        msg = "Inspection lifecycle must be unique and canonically ordered"
        raise StoreIntegrityError(msg)
    resolved_ids = {item.step_run_id for item in runs.ownership_resolutions}
    attempts = []
    for group in rows.partition_by("step_run_id", maintain_order=True):
        if group["state_sequence"].to_list() != list(range(group.height)):
            msg = "Inspection lifecycle has a sequence gap"
            raise StoreIntegrityError(msg)
        state = decode_step_history(group.to_dicts())
        if state.status not in TERMINAL_STEP_STATUSES or (
            state.cancellation_status == CancellationStatus.UNKNOWN
            and state.step_run_id not in resolved_ids
        ):
            msg = "Inspection lifecycle is not quiescent"
            raise StoreIntegrityError(msg)
        attempts.append(state)
    _validate_terminals(runs, attempts)
    return attempts


def _validate_terminals(runs: InspectedRuns, attempts: list[StepState]) -> None:
    states = {state.step_run_id: state for state in attempts}
    selected = {item.step_run_id: item for item in runs.selections}
    resolved = {item.step_run_id: item for item in runs.ownership_resolutions}
    if selected.keys() - states.keys():
        msg = "Inspection selection has no lifecycle attempt"
        raise StoreIntegrityError(msg)
    for owner, res in resolved.items():
        target = states.get(owner)
        if (
            target is None
            or target.status not in TERMINAL_STEP_STATUSES
            or target.cancellation_status != CancellationStatus.UNKNOWN
            or res.prior_cancellation_status != CancellationStatus.UNKNOWN
        ):
            msg = "Inspection ownership resolution has no matching unknown attempt"
            raise StoreIntegrityError(msg)
    for owner, state in states.items():
        step = selected.get(owner)
        if step is not None and step.result != state.to_step_result():
            msg = "Inspection terminal differs from its selection"
            raise StoreIntegrityError(msg)
        if step is None and state.status in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}:
            msg = "Successful inspection attempt lacks a selection"
            raise StoreIntegrityError(msg)
    for marker in runs.redactions:
        if marker.step_run_id not in states:
            msg = "Redaction observation names an unknown attempt"
            raise StoreIntegrityError(msg)
        if marker.location == "lifecycle":
            if (
                marker.field not in {"error", "input_refs_json"}
                or marker.index > states[marker.step_run_id].state_sequence
            ):
                msg = "Invalid lifecycle redaction observation"
                raise StoreIntegrityError(msg)
        elif marker.location == "ownership_resolution":
            if (
                marker.step_run_id not in resolved
                or marker.field != "reason"
                or marker.index != 0
            ):
                msg = "Invalid ownership resolution redaction observation"
                raise StoreIntegrityError(msg)
        elif marker.step_run_id not in selected:
            msg = "Redaction observation has no selection"
            raise StoreIntegrityError(msg)
        else:
            selection = selected[marker.step_run_id].selection
            valid = (
                marker.location == "result"
                and marker.field == "error"
                and marker.index == 0
            ) or (
                isinstance(selection, InspectedCurrentUnits)
                and (
                    (
                        marker.location == "unit"
                        and marker.field == "error"
                        and marker.index < len(selection.units)
                    )
                    or (
                        marker.location == "selection"
                        and marker.field == "infrastructure_error"
                        and marker.index == 0
                    )
                )
            )
            if not valid:
                msg = "Invalid selection redaction observation"
                raise StoreIntegrityError(msg)


def list_publication_runs(publication: PublicationExport) -> pl.DataFrame:
    """Read the existing history shape without live controls or artifact hydration."""
    read = _read_runs(publication)
    return _summarize_runs(read.rows, read.attempts)


def publication_run_status(
    publication: PublicationExport, pipeline_run_id: str
) -> RunStatus:
    """Read current names, counts and timing from one verified bundle snapshot."""
    if not pipeline_run_id:
        msg = "Run inspection requires an explicit pipeline run"
        raise ValueError(msg)
    read = _read_runs(publication)
    states = select_current_steps(read.attempts, pipeline_run_id)
    if not states:
        return RunStatus(
            pipeline_run_id=pipeline_run_id,
            last_status=None,
            step_count=0,
            started_at=None,
            ended_at=None,
            steps=[],
        )
    counts: dict[int, Counter[str]] = {}
    for state in states:
        unique = {
            (item.artifact_id, item.artifact_type)
            for item in _exports(read.manifest, state)
        }
        counts[state.step_number] = Counter(kind for _, kind in unique)
    row = (
        _summarize_runs(read.rows, read.attempts)
        .filter(pl.col("pipeline_run_id") == pipeline_run_id)
        .row(0, named=True)
    )
    assert read.manifest.runs is not None
    selections = {item.step_run_id: item for item in read.manifest.runs.selections}
    resolved_ids = {
        item.step_run_id for item in read.manifest.runs.ownership_resolutions
    }
    started_at_map = _started_at_by_attempt(read.rows)
    step_statuses = []
    for state in states:
        total_units, accepted_units, reused_units, failed_units, running_units = (
            _publication_unit_counts(state, selections.get(state.step_run_id))
        )
        step_statuses.append(
            _step_status(
                state,
                counts.get(state.step_number, {}),
                started_at=started_at_map.get(state.step_run_id) or state.timestamp,
                ownership_resolved=(state.step_run_id in resolved_ids),
                total_units=total_units,
                accepted_units=accepted_units,
                reused_units=reused_units,
                failed_units=failed_units,
                running_units=running_units,
            )
        )
    return RunStatus(
        pipeline_run_id=pipeline_run_id,
        last_status=row["last_status"],
        step_count=row["step_count"],
        started_at=_iso(row["started_at"]),
        ended_at=_iso(row["ended_at"]),
        steps=step_statuses,
    )


def _publication_unit_counts(
    state: StepState, inspected: InspectedStep | None
) -> tuple[int | None, int | None, int | None, int | None, int | None]:
    if inspected is not None and isinstance(inspected.selection, InspectedCurrentUnits):
        units = inspected.selection.units
        total = len(units)
        reused = sum(1 for u in units if u.error is None and u.reused)
        accepted = sum(1 for u in units if u.error is None and not u.reused)
        failed = sum(1 for u in units if u.error is not None)
        return total, accepted, reused, failed, 0
    if inspected is not None and isinstance(inspected.selection, InspectedWholeReuse):
        return (
            state.total_count,
            0,
            state.succeeded_count or 0,
            state.failed_count or 0,
            0,
        )
    if state.total_count is not None:
        succeeded = state.succeeded_count or 0
        is_cache_hit = state.disposition == StepDisposition.CACHE_HIT
        return (
            state.total_count,
            0 if is_cache_hit else succeeded,
            succeeded if is_cache_hit else 0,
            state.failed_count or 0,
            0,
        )
    return None, None, None, None, None


def _exports(
    manifest: RetainedInspectionManifest, state: StepState
) -> tuple[ProjectedOccurrence, ...]:
    return tuple(item for _, item in _role_exports(manifest, state))


def _role_exports(
    manifest: RetainedInspectionManifest, state: StepState
) -> tuple[tuple[str, ProjectedOccurrence], ...]:
    if state.status not in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}:
        return ()
    assert manifest.runs is not None
    steps = {item.step_run_id: item for item in manifest.runs.selections}
    selected = steps[state.step_run_id].selection
    if isinstance(selected, InspectedWholeReuse):
        selected = steps[selected.source_step_run_id].selection
    if isinstance(selected, InspectedCuratorSelection):
        source = next(
            item
            for item in manifest.curator_sources
            if item.execution_run_id == selected.execution_run_id
        )
        inventory = {
            item.occurrence.address: item.occurrence
            for item in source.projection.occurrences
        }
        return tuple(
            (group.role, inventory[address])
            for group in source.projection.outputs
            for address in group.occurrences
        )
    assert isinstance(selected, InspectedCurrentUnits)
    sources = {item.delivery.delivery_id: item for item in manifest.sources}
    exported: list[tuple[str, ProjectedOccurrence]] = []
    for unit in selected.units:
        if unit.error is None:
            assert unit.execution_run_id is not None
            scientific = sources[unit.execution_run_id]
            inventory = {
                item.address: item for item in scientific.projection.occurrences
            }
            exported.extend(
                (group.role, inventory[address])
                for group in scientific.projection.exports
                for address in group.occurrences
            )
    return tuple(exported)


def query_publication_artifacts(
    publication: PublicationExport, *, pipeline_run_id: str
) -> list[ArtifactRef]:
    """Read metadata-only current-step references, deduplicated within each step."""
    if not pipeline_run_id:
        msg = "Artifact inspection requires an explicit pipeline run"
        raise ValueError(msg)
    read = _read_runs(publication)
    states = select_current_steps(read.attempts, pipeline_run_id)
    selected = {
        (state.step_number, item.artifact_id): item.artifact_type
        for state in states
        for item in _exports(read.manifest, state)
    }
    index = {row["artifact_id"]: row for row in read.index.iter_rows(named=True)}
    return [
        ArtifactRef(
            artifact_id=key,
            artifact_type=kind,
            origin_step_number=index[key]["origin_step_number"],
            current_step_number=number,
            pipeline_run_id=pipeline_run_id,
            metadata=_parse_metadata(index[key]["metadata"]),
        )
        for (number, key), kind in sorted(selected.items())
    ]
