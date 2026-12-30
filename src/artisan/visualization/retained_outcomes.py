"""Exact retained metric populations and schema discovery over flat tables."""

from __future__ import annotations

import polars as pl
from pydantic import ValidationError

from artisan.errors import OutcomeSelectionError
from artisan.orchestration.engine.retained_artifact_query import (
    _references,
    _step_output_rows,
)
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage.core.fixed_store_view import FixedStoreView
from artisan.storage.core.step_history import read_step_history
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.visualization._read import select_step_attempt
from artisan.visualization.outcomes import (
    MetricObservation,
    MetricObservationSet,
    MetricSchema,
    OutcomeSelection,
    ResolvedOutcomeSelection,
    _observation_set,
    _observations_from_rows,
    _population_state,
    _Projection,
    _resolve_selection,
    _summarize_metric_schema_rows,
)


def read_retained_metric_observations(
    committer: RetainedCommitter,
    selection: OutcomeSelection,
    metric_paths: list[list[str]],
    *,
    metadata_keys: list[str] | None = None,
) -> MetricObservationSet:
    """Read a selected role's inline metrics at one pinned snapshot."""
    return _read_populations(
        committer, (selection,), metric_paths, metadata_keys=metadata_keys
    )[0]


def _read_populations(
    committer: RetainedCommitter,
    selections: tuple[OutcomeSelection, ...],
    metric_paths: list[list[str]],
    *,
    metadata_keys: list[str] | None,
) -> tuple[MetricObservationSet, ...]:
    try:
        selections = tuple(OutcomeSelection.model_validate(item) for item in selections)
        projection = _Projection(
            metric_paths=metric_paths,
            metadata_keys=[] if metadata_keys is None else metadata_keys,
        )
    except ValidationError as error:
        msg = "Invalid observation selection or projection"
        raise OutcomeSelectionError(msg) from error
    view = FixedStoreView(committer, committer.capture_snapshot())
    _, attempts = read_step_history(view)
    resolved = [_resolve_selection(attempts, item) for item in selections]
    return tuple(
        _read_population(view, state, item, projection) for state, item in resolved
    )


def _read_population(
    view: FixedStoreView,
    state: StepState,
    selection: ResolvedOutcomeSelection,
    projection: _Projection,
) -> MetricObservationSet:
    population, role_validation, reason = _population_state(state, selection.role)
    observed = (
        _read_observations(view, state, selection, projection)
        if population == "available"
        else []
    )
    return _observation_set(
        selection,
        projection,
        observed,
        population_status=population,
        role_validation=role_validation,
        reason=reason,
    )


def _read_observations(
    view: FixedStoreView,
    state: StepState,
    selection: ResolvedOutcomeSelection,
    projection: _Projection,
) -> list[MetricObservation]:
    rows, origins = _load_metric_rows_for_role(view, state, selection)
    if not origins:
        return []
    return _observations_from_rows(rows, origins, selection, projection)


def _resolve_metric_role_selection(
    view: FixedStoreView,
    attempts: list[StepState],
    *,
    pipeline_run_id: str,
    step_name: str | None,
    step_number: int | None,
    step_run_id: str | None,
    role: str | None,
) -> tuple[StepState, ResolvedOutcomeSelection, list[str]]:
    """Resolve one step attempt and optional metric role, auto-selecting if unique."""
    state = select_step_attempt(
        attempts,
        pipeline_run_id=pipeline_run_id,
        step_name=step_name,
        step_number=step_number,
        step_run_id=step_run_id,
        allow_missing=False,
    )
    assert state is not None
    available_roles = sorted(state.output_roles)

    resolved_role = role
    if resolved_role is None:
        if state.status in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}:
            metric_roles: list[str] = []
            for candidate in available_roles:
                declared_type = state.output_types.get(candidate)
                if declared_type == "metric":
                    metric_roles.append(candidate)
                elif declared_type in {None, "any"}:
                    exports = _step_output_rows(
                        view, [state.step_run_id], role=candidate, artifact_type=None
                    )
                    if not exports.is_empty() and all(
                        kind == "metric" for kind in exports["artifact_type"].to_list()
                    ):
                        metric_roles.append(candidate)
        else:
            metric_roles = [
                candidate
                for candidate in available_roles
                if state.output_types.get(candidate) == "metric"
            ]

        if len(metric_roles) == 1:
            resolved_role = metric_roles[0]
        elif len(metric_roles) > 1:
            msg = (
                f"Step {state.step_name!r} emits multiple metric roles; specify role explicitly. "
                f"available_roles: {metric_roles}"
            )
            raise OutcomeSelectionError(msg, field="role")
        else:
            msg = (
                f"Step {state.step_name!r} emits no metric role. "
                f"available_roles: {available_roles}"
            )
            raise OutcomeSelectionError(msg, field="role")

    resolved = ResolvedOutcomeSelection(
        pipeline_run_id=state.pipeline_run_id,
        step_name=state.step_name,
        role=resolved_role,
        step_number=state.step_number,
        step_run_id=state.step_run_id,
        execution_status=state.status,
        state_sequence=state.state_sequence,
        disposition=state.disposition,
        cancellation_status=state.cancellation_status,
    )
    return state, resolved, available_roles


def _load_metric_rows_for_role(
    view: FixedStoreView,
    state: StepState,
    selection: ResolvedOutcomeSelection,
) -> tuple[pl.DataFrame, dict[str, int | None]]:
    exports = _step_output_rows(
        view, [state.step_run_id], role=selection.role, artifact_type=None
    )
    selected: dict[tuple[int, str], str] = {}
    for _srid, _role, artifact_id, artifact_type in exports.iter_rows():
        if artifact_type != "metric":
            msg = "Every artifact in the selected role must be a metric"
            raise OutcomeSelectionError(msg, field="role")
        selected[state.step_number, artifact_id] = artifact_type
    if not selected:
        return pl.DataFrame(schema={"artifact_id": pl.String}), {}
    references = _references(view, selected, selection.pipeline_run_id)
    origins = {item.artifact_id: item.origin_step_number for item in references}
    path = ArtifactTypeDef.get_table_path("metric")
    rows = (
        view.scan(path).filter(pl.col("artifact_id").is_in(sorted(origins))).collect()
    )
    return rows, origins


def read_retained_metric_schema(
    committer: RetainedCommitter,
    *,
    pipeline_run_id: str,
    step_name: str | None = None,
    step_number: int | None = None,
    step_run_id: str | None = None,
    role: str | None = None,
) -> MetricSchema:
    """Discover exact JSON paths, types, unrounded ranges, and metadata keys."""
    view = FixedStoreView(committer, committer.capture_snapshot())
    _, attempts = read_step_history(view)
    state, selection, available_roles = _resolve_metric_role_selection(
        view,
        attempts,
        pipeline_run_id=pipeline_run_id,
        step_name=step_name,
        step_number=step_number,
        step_run_id=step_run_id,
        role=role,
    )
    population, role_validation, reason = _population_state(state, selection.role)
    if population != "available":
        return MetricSchema(
            selection=selection,
            available_roles=available_roles,
            population_status=population,
            role_validation=role_validation,
            reason=reason,
            observation_count=None,
            metric_fields=[],
            metadata_keys_present=[],
        )
    rows, origins = _load_metric_rows_for_role(view, state, selection)
    count, fields, metadata_keys = _summarize_metric_schema_rows(rows, origins)
    return MetricSchema(
        selection=selection,
        available_roles=available_roles,
        population_status=population,
        role_validation=role_validation,
        reason=reason,
        observation_count=count,
        metric_fields=fields,
        metadata_keys_present=metadata_keys,
    )
