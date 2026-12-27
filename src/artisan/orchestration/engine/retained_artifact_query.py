"""Current-run artifact references from completed retained metadata, not payloads."""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass

import polars as pl

from artisan.errors import StoreIntegrityError
from artisan.schemas.enums import TablePath
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.schemas.orchestration.step_state import StepState
from artisan.schemas.provenance.projection import (
    AcceptedCuratorOccurrence,
    AcceptedProducer,
    ProjectedOccurrence,
)
from artisan.storage.core.artifact_query import ArtifactRef, _parse_metadata
from artisan.storage.core.committed_scan import (
    filter_committed_rows,
    verify_snapshot_effect,
)
from artisan.storage.core.step_history import (
    read_named_current_step,
    read_step_history,
    select_current_steps,
)
from artisan.storage.io.curator_plan import (
    CuratorCommitPlan,
)
from artisan.storage.io.curator_reuse_plan import CuratorReusePlan
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_metadata import (
    read_curator_source_metadata,
    read_terminal_metadata,
)
from artisan.storage.io.retained_read import RetainedReadSnapshot
from artisan.storage.io.step_result_plan import StepResultPlan, WholeStepReuse


def query_retained_artifacts(
    committer: RetainedCommitter,
    *,
    pipeline_run_id: str,
    artifact_type: str | None = None,
) -> list[ArtifactRef]:
    """List latest-step exported content using exact index and membership metadata.

    Repeated exports collapse only within each current step. Protected origins
    remain unchanged across reuse. This inspection does not establish payload
    availability or cache eligibility, and never repairs an incomplete result.
    """
    if not pipeline_run_id:
        msg = "Artifact inspection requires an explicit pipeline run"
        raise ValueError(msg)
    with committer._read_snapshot() as snapshot:
        _, attempts = read_step_history(snapshot)
        states = select_current_steps(attempts, pipeline_run_id)
        return _references_for_states(
            snapshot,
            states,
            pipeline_run_id=pipeline_run_id,
            artifact_type=artifact_type,
        )


def query_named_step_artifacts(
    committer: RetainedCommitter,
    *,
    pipeline_run_id: str,
    step_name: str,
    artifact_type: str | None = None,
) -> list[ArtifactRef]:
    """List accepted exports at the highest matching current position."""
    with committer._read_snapshot() as snapshot:
        state = read_named_current_step(snapshot, pipeline_run_id, step_name)
        if state is None:
            return []
        return _references_for_states(
            snapshot,
            [state],
            pipeline_run_id=pipeline_run_id,
            artifact_type=artifact_type,
        )


def _references_for_states(
    snapshot: RetainedReadSnapshot,
    states: list[StepState],
    *,
    pipeline_run_id: str,
    artifact_type: str | None = None,
) -> list[ArtifactRef]:
    """Use a caller's captured lifecycle selection with this call's metadata proof."""
    selected: dict[tuple[int, str], str] = {}
    for state in states:
        if state.status not in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}:
            continue
        for item in _step_exports(snapshot, state):
            if artifact_type is None or item.artifact_type == artifact_type:
                key = state.step_number, item.artifact_id
                if key in selected and selected[key] != item.artifact_type:
                    msg = "Exported content has conflicting artifact types"
                    raise StoreIntegrityError(msg)
                selected[key] = item.artifact_type
    return _references(snapshot, selected, pipeline_run_id)


@dataclass(frozen=True)
class StepArtifactQueryResult:
    """Accepted step exports preserving each item's output role and attempt identity."""

    state: StepState | None
    available_roles: tuple[str, ...]
    items: tuple[tuple[str, ArtifactRef], ...]


def query_step_artifacts(
    committer: RetainedCommitter,
    *,
    pipeline_run_id: str,
    step_name: str | None = None,
    step_number: int | None = None,
    step_run_id: str | None = None,
    role: str | None = None,
    artifact_type: str | None = None,
) -> StepArtifactQueryResult:
    """List accepted exports for one selected step attempt, preserving output role.

    Distinct output roles remain separate entries even when they reference the
    same artifact ID; repeated occurrences within the same ``(step, role, id)``
    collapse deterministically.
    """
    from artisan.visualization._read import select_step_attempt

    with committer._read_snapshot() as snapshot:
        _, attempts = read_step_history(snapshot)
        state = select_step_attempt(
            attempts,
            pipeline_run_id=pipeline_run_id,
            step_name=step_name,
            step_number=step_number,
            step_run_id=step_run_id,
            allow_missing=True,
        )
        if state is None:
            return StepArtifactQueryResult(state=None, available_roles=(), items=())
        if state.status not in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}:
            return StepArtifactQueryResult(state=state, available_roles=(), items=())

        available = tuple(sorted(state.output_roles))
        selected_roles: dict[tuple[int, str, str], str] = {}
        selected_ids: dict[tuple[int, str], str] = {}
        for export_role, item in _step_role_exports(snapshot, state, role=role):
            if artifact_type is not None and item.artifact_type != artifact_type:
                continue
            role_key = (state.step_number, export_role, item.artifact_id)
            if (
                role_key in selected_roles
                and selected_roles[role_key] != item.artifact_type
            ):
                msg = "Exported content has conflicting artifact types"
                raise StoreIntegrityError(msg)
            selected_roles[role_key] = item.artifact_type
            id_key = (state.step_number, item.artifact_id)
            if id_key in selected_ids and selected_ids[id_key] != item.artifact_type:
                msg = "Exported content has conflicting artifact types"
                raise StoreIntegrityError(msg)
            selected_ids[id_key] = item.artifact_type

        refs = {
            (ref.current_step_number, ref.artifact_id): ref
            for ref in _references(snapshot, selected_ids, pipeline_run_id)
        }
        items = tuple(
            (export_role, refs[(step_num, artifact_id)])
            for step_num, export_role, artifact_id in sorted(selected_roles)
        )
        return StepArtifactQueryResult(
            state=state,
            available_roles=available,
            items=items,
        )


def _step_exports(
    snapshot: RetainedReadSnapshot, state: StepState, *, role: str | None = None
) -> Iterator[ProjectedOccurrence]:
    for _, item in _step_role_exports(snapshot, state, role=role):
        yield item


def _accepted_source(
    snapshot: RetainedReadSnapshot, state: StepState
) -> StepResultPlan | CuratorCommitPlan:
    """Resolve the original plan behind a step's result, following reuse."""
    plan = snapshot.completed_control_plan(f"step_result:{state.step_run_id}")
    if not isinstance(plan, (StepResultPlan, CuratorCommitPlan, CuratorReusePlan)):
        msg = "Current step has no matching terminal selection plan"
        raise StoreIntegrityError(msg)
    terminal = read_terminal_metadata(snapshot, plan)
    if terminal != state.to_step_result():
        msg = "Current step differs from its exact terminal selection"
        raise StoreIntegrityError(msg)
    if not isinstance(plan, StepResultPlan):
        curator, _ = read_curator_source_metadata(snapshot, plan, terminal)
        return curator
    if not isinstance(plan.selection, WholeStepReuse):
        return plan
    source = snapshot.completed_control_plan(
        f"step_result:{plan.selection.source_step_run_id}"
    )
    if not isinstance(source, StepResultPlan):
        msg = "Whole-step selection has no scientific source"
        raise StoreIntegrityError(msg)
    read_terminal_metadata(snapshot, source)
    return source


def _step_role_exports(
    snapshot: RetainedReadSnapshot, state: StepState, *, role: str | None = None
) -> Iterator[tuple[str, ProjectedOccurrence]]:
    source = _accepted_source(snapshot, state)
    for _, output_role, occurrence in _source_exports(snapshot, state, source):
        if role is None or output_role == role:
            yield output_role, occurrence


def _source_exports(
    snapshot: RetainedReadSnapshot,
    state: StepState,
    source: StepResultPlan | CuratorCommitPlan,
) -> Iterator[tuple[AcceptedProducer, str, ProjectedOccurrence]]:
    """List a step's outputs with their role. ``source`` is its accepted source."""
    if isinstance(source, CuratorCommitPlan):
        members = {
            item.occurrence.address: item.occurrence
            for item in source.projection.occurrences
        }
        for group in source.projection.outputs:
            for address in group.occurrences:
                reference = AcceptedCuratorOccurrence(
                    step_run_id=source.step_run_id,
                    plan_digest=source.plan_digest,
                    address=address,
                )
                yield reference, group.role, members[address]
        return
    plan = snapshot.completed_control_plan(f"step_result:{state.step_run_id}")
    assert isinstance(plan, StepResultPlan)
    for unit in snapshot.accepted_units(plan):
        projection = snapshot.projection_metadata(unit.receipt)
        by_address = {item.address: item for item in projection.occurrences}
        for group in projection.exports:
            for address in group.occurrences:
                yield unit.reference(address), group.role, by_address[address]


def _references(
    snapshot: RetainedReadSnapshot,
    selected: dict[tuple[int, str], str],
    pipeline_run_id: str,
) -> list[ArtifactRef]:
    if not selected:
        return []
    ids = {artifact_id for _, artifact_id in selected}
    path = TablePath.ARTIFACT_INDEX.value
    physical = snapshot.snapshot(path)
    frames = [
        frame.filter(pl.col("artifact_id").is_in(ids))
        for frame in physical.iter_frames()
    ]
    rows = pl.concat(frames) if frames else pl.DataFrame(schema=physical.schema)
    rows = filter_committed_rows(rows, path, snapshot.controls)
    if set(rows["artifact_id"]) != ids or rows.height != len(ids):
        msg = "Exported content has missing or duplicate artifact index metadata"
        raise StoreIntegrityError(msg)
    for owner in rows["logical_commit_id"].unique():
        plan = snapshot.completed_control_plan(owner)
        verify_snapshot_effect(plan, path, physical, snapshot.controls)
    index = {row["artifact_id"]: row for row in rows.iter_rows(named=True)}
    references = []
    for (step_number, artifact_id), kind in sorted(selected.items()):
        row = index[artifact_id]
        if row["artifact_type"] != kind:
            msg = "Exported occurrence type differs from registered index metadata"
            raise StoreIntegrityError(msg)
        references.append(
            ArtifactRef(
                artifact_id=artifact_id,
                artifact_type=kind,
                origin_step_number=row["origin_step_number"],
                current_step_number=step_number,
                pipeline_run_id=pipeline_run_id,
                metadata=_parse_metadata(row["metadata"]),
            )
        )
    return references
