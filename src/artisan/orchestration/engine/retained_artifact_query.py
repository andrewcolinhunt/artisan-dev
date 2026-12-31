"""Current-run artifact references from settled flat tables, without payload hydration."""

from __future__ import annotations

from dataclasses import dataclass

import polars as pl

from artisan.errors import StoreIntegrityError
from artisan.schemas.enums import TablePath
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage.core.artifact_query import ArtifactRef, _parse_metadata
from artisan.storage.core.fixed_store_view import FixedStoreView
from artisan.storage.core.step_history import (
    read_named_current_step,
    read_step_history,
    select_current_steps,
)
from artisan.storage.io.retained_commit import RetainedCommitter


def query_retained_artifacts(
    committer: RetainedCommitter,
    *,
    pipeline_run_id: str,
    artifact_type: str | None = None,
) -> list[ArtifactRef]:
    """List latest-step exported content using flat step, unit, occurrence, and index tables."""
    if not pipeline_run_id:
        msg = "Artifact inspection requires an explicit pipeline run"
        raise ValueError(msg)
    view = FixedStoreView(committer, committer.capture_snapshot())
    _, attempts = read_step_history(view)
    states = select_current_steps(attempts, pipeline_run_id)
    return _references_for_states(
        view,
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
    view = FixedStoreView(committer, committer.capture_snapshot())
    state = read_named_current_step(view, pipeline_run_id, step_name)
    if state is None:
        return []
    return _references_for_states(
        view,
        [state],
        pipeline_run_id=pipeline_run_id,
        artifact_type=artifact_type,
    )


def _references_for_states(
    view: FixedStoreView,
    states: list[StepState],
    *,
    pipeline_run_id: str,
    artifact_type: str | None = None,
) -> list[ArtifactRef]:
    """Build ArtifactRef entries for usable ``states`` at ``view``'s pinned snapshot."""
    usable = [
        state
        for state in states
        if state.status in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}
    ]
    if not usable:
        return []
    step_num_by_run = {state.step_run_id: state.step_number for state in usable}
    exports = _step_output_rows(
        view, list(step_num_by_run), role=None, artifact_type=artifact_type
    )
    if exports.is_empty():
        return []
    selected: dict[tuple[int, str], str] = {}
    for step_run_id, _role, artifact_id, kind in exports.iter_rows():
        key = (step_num_by_run[step_run_id], artifact_id)
        if key in selected and selected[key] != kind:
            msg = "Exported content has conflicting artifact types"
            raise StoreIntegrityError(msg)
        selected[key] = kind
    return _references(view, selected, pipeline_run_id)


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
    """List accepted exports for one selected step attempt, preserving output role."""
    from artisan.visualization._read import select_step_attempt

    view = FixedStoreView(committer, committer.capture_snapshot())
    _, attempts = read_step_history(view)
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
    exports = _step_output_rows(
        view, [state.step_run_id], role=role, artifact_type=artifact_type
    )
    selected_roles: dict[tuple[int, str, str], str] = {}
    selected_ids: dict[tuple[int, str], str] = {}
    for _srid, export_role, artifact_id, kind in exports.iter_rows():
        role_key = (state.step_number, export_role, artifact_id)
        if role_key in selected_roles and selected_roles[role_key] != kind:
            msg = "Exported content has conflicting artifact types"
            raise StoreIntegrityError(msg)
        selected_roles[role_key] = kind
        id_key = (state.step_number, artifact_id)
        if id_key in selected_ids and selected_ids[id_key] != kind:
            msg = "Exported content has conflicting artifact types"
            raise StoreIntegrityError(msg)
        selected_ids[id_key] = kind

    refs = {
        (ref.current_step_number, ref.artifact_id): ref
        for ref in _references(view, selected_ids, pipeline_run_id)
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


def _step_output_rows(
    view: FixedStoreView,
    step_run_ids: list[str],
    *,
    role: str | None,
    artifact_type: str | None,
) -> pl.DataFrame:
    settled = (
        view.scan_raw(TablePath.UNITS)
        .filter(
            pl.col("step_run_id").is_in(step_run_ids)
            & pl.col("status").is_in(["completed", "reused"])
        )
        .select("unit_id", "step_run_id")
    )
    occ = view.scan_raw(TablePath.PROVENANCE_OCCURRENCES).filter(
        pl.col("kind") == "output"
    )
    if role is not None:
        occ = occ.filter(pl.col("role") == role)
    if artifact_type is not None:
        occ = occ.filter(pl.col("artifact_type") == artifact_type)
    return (
        occ.join(settled, on="unit_id", how="inner")
        .select("step_run_id", "role", "artifact_id", "artifact_type")
        .unique()
        .collect()
    )


def _references(
    view: FixedStoreView,
    selected: dict[tuple[int, str], str],
    pipeline_run_id: str,
) -> list[ArtifactRef]:
    if not selected:
        return []
    ids = sorted({artifact_id for _, artifact_id in selected})
    rows = (
        view.scan_raw(TablePath.ARTIFACT_INDEX)
        .filter(pl.col("artifact_id").is_in(ids))
        .unique(subset=["artifact_id"], keep="first")
        .collect()
    )
    if rows.height != len(ids):
        msg = "Exported content has missing artifact index metadata"
        raise StoreIntegrityError(msg)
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
