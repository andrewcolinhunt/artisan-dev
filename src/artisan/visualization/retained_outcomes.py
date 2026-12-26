"""Exact retained metric populations with unchanged assessment and comparison math."""

from __future__ import annotations

import polars as pl
from pydantic import ValidationError

from artisan.errors import AssessmentSpecError, OutcomeSelectionError
from artisan.orchestration.engine.retained_artifact_query import (
    _references,
    _step_exports,
)
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.enums import TablePath
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage.core.committed_scan import filter_committed_rows
from artisan.storage.core.step_history import read_step_history
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_read import RetainedReadSnapshot
from artisan.visualization._read import select_step_attempt
from artisan.visualization.comparison import (
    ComparisonSpec,
    MetadataKeyMatch,
    RunComparison,
    _compare_observations,
    _validated_spec,
)
from artisan.visualization.outcomes import (
    AssessmentSpec,
    MetricObservation,
    MetricObservationSet,
    MetricSchema,
    MetricValueSet,
    OutcomeAssessment,
    OutcomeSelection,
    ResolvedOutcomeSelection,
    _evaluate_observations,
    _observation_set,
    _observations_from_rows,
    _population_state,
    _Projection,
    _resolve_selection,
    _summarize_metric_schema_rows,
    _value_records_from_rows,
)


def read_retained_metric_observations(
    committer: RetainedCommitter,
    selection: OutcomeSelection,
    metric_paths: list[list[str]],
    *,
    metadata_keys: list[str] | None = None,
) -> MetricObservationSet:
    """Read a selected role's inline metrics under one fresh metadata proof.

    Exact historical attempts use their own terminal selection. A name alone
    selects the current attempt at the highest matching position, even when it
    has no usable outputs.
    No unrelated artifact payloads, external carriers or diagnostics are read.
    """
    return _read_populations(
        committer, (selection,), metric_paths, metadata_keys=metadata_keys
    )[0]


def assess_retained_outcomes(
    committer: RetainedCommitter,
    selection: OutcomeSelection,
    spec: AssessmentSpec,
) -> OutcomeAssessment:
    """Apply the existing exact numeric assessment to one verified population."""
    try:
        spec = AssessmentSpec.model_validate(spec)
    except ValidationError as error:
        msg = "Invalid assessment specification"
        raise AssessmentSpecError(msg) from error
    observed = read_retained_metric_observations(
        committer, selection, [check.metric_path for check in spec.checks]
    )
    return _evaluate_observations(observed, spec)


def compare_retained_runs(
    committer: RetainedCommitter,
    baseline: OutcomeSelection,
    candidate: OutcomeSelection,
    spec: ComparisonSpec,
) -> RunComparison:
    """Compare two populations selected and acquired from the same fresh read."""
    spec = _validated_spec(spec)
    paths = [metric.metric_path for metric in spec.metrics]
    if spec.assessment is not None:
        paths.extend(check.metric_path for check in spec.assessment.checks)
    metadata_keys = (
        list(spec.matching.match_keys)
        if isinstance(spec.matching, MetadataKeyMatch)
        else []
    )
    sides = _read_populations(
        committer, (baseline, candidate), paths, metadata_keys=metadata_keys
    )
    return _compare_observations(sides[0], sides[1], spec)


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
    with committer._read_snapshot() as snapshot:
        _, attempts = read_step_history(snapshot)
        resolved = [_resolve_selection(attempts, item) for item in selections]
        if any(
            _population_state(state, item.role)[0] == "available"
            for state, item in resolved
        ):
            snapshot.snapshot(TablePath.ARTIFACT_INDEX.value)
            snapshot.snapshot(ArtifactTypeDef.get_table_path("metric"))
        return tuple(
            _read_population(snapshot, state, item, projection)
            for state, item in resolved
        )


def _read_population(
    snapshot: RetainedReadSnapshot,
    state: StepState,
    selection: ResolvedOutcomeSelection,
    projection: _Projection,
) -> MetricObservationSet:
    population, role_validation, reason = _population_state(state, selection.role)
    observed = (
        _read_observations(snapshot, state, selection, projection)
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
    snapshot: RetainedReadSnapshot,
    state: StepState,
    selection: ResolvedOutcomeSelection,
    projection: _Projection,
) -> list[MetricObservation]:
    selected = {}
    for item in _step_exports(snapshot, state, role=selection.role):
        if item.artifact_type != "metric":
            msg = "Every artifact in the selected role must be a metric"
            raise OutcomeSelectionError(msg)
        selected[state.step_number, item.artifact_id] = item.artifact_type
    if not selected:
        return []
    references = _references(snapshot, selected, selection.pipeline_run_id)
    origins = {item.artifact_id: item.origin_step_number for item in references}
    path = ArtifactTypeDef.get_table_path("metric")
    physical = snapshot.snapshot(path)
    frames = [
        frame.filter(pl.col("artifact_id").is_in(list(origins)))
        for frame in physical.iter_frames()
    ]
    rows = pl.concat(frames) if frames else pl.DataFrame(schema=physical.schema)
    rows = filter_committed_rows(rows, path, snapshot.controls)
    for owner in rows["logical_commit_id"].unique():
        snapshot.verify_effect(snapshot.completed_control_plan(owner), path)
    return _observations_from_rows(rows, origins, selection, projection)


def _resolve_metric_role_selection(
    snapshot: RetainedReadSnapshot,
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
                    exports = list(_step_exports(snapshot, state, role=candidate))
                    if exports and all(
                        item.artifact_type == "metric" for item in exports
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
    snapshot: RetainedReadSnapshot,
    state: StepState,
    selection: ResolvedOutcomeSelection,
) -> tuple[pl.DataFrame, dict[str, int | None]]:
    selected: dict[tuple[int, str], str] = {}
    for item in _step_exports(snapshot, state, role=selection.role):
        if item.artifact_type != "metric":
            msg = "Every artifact in the selected role must be a metric"
            raise OutcomeSelectionError(msg, field="role")
        selected[state.step_number, item.artifact_id] = item.artifact_type
    if not selected:
        return pl.DataFrame(schema={"artifact_id": pl.String}), {}
    references = _references(snapshot, selected, selection.pipeline_run_id)
    origins = {item.artifact_id: item.origin_step_number for item in references}
    path = ArtifactTypeDef.get_table_path("metric")
    physical = snapshot.snapshot(path)
    frames = [
        frame.filter(pl.col("artifact_id").is_in(list(origins)))
        for frame in physical.iter_frames()
    ]
    rows = pl.concat(frames) if frames else pl.DataFrame(schema=physical.schema)
    rows = filter_committed_rows(rows, path, snapshot.controls)
    for owner in rows["logical_commit_id"].unique():
        snapshot.verify_effect(snapshot.completed_control_plan(owner), path)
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
    with committer._read_snapshot() as snapshot:
        _, attempts = read_step_history(snapshot)
        state, selection, available_roles = _resolve_metric_role_selection(
            snapshot,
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
        rows, origins = _load_metric_rows_for_role(snapshot, state, selection)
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


def read_retained_metric_values(
    committer: RetainedCommitter,
    *,
    pipeline_run_id: str,
    step_name: str | None = None,
    step_number: int | None = None,
    step_run_id: str | None = None,
    role: str | None = None,
    metric_paths: list[list[str]] | None = None,
    metadata_keys: list[str] | None = None,
) -> MetricValueSet:
    """Read exact unrounded metric values for one resolved step attempt and role."""
    with committer._read_snapshot() as snapshot:
        _, attempts = read_step_history(snapshot)
        state, selection, available_roles = _resolve_metric_role_selection(
            snapshot,
            attempts,
            pipeline_run_id=pipeline_run_id,
            step_name=step_name,
            step_number=step_number,
            step_run_id=step_run_id,
            role=role,
        )
        population, role_validation, reason = _population_state(state, selection.role)
        if population != "available":
            return MetricValueSet(
                selection=selection,
                available_roles=available_roles,
                population_status=population,
                role_validation=role_validation,
                reason=reason,
                records=[],
            )
        rows, origins = _load_metric_rows_for_role(snapshot, state, selection)
        records = _value_records_from_rows(
            rows,
            origins,
            metric_paths=metric_paths,
            metadata_keys=metadata_keys,
        )
        return MetricValueSet(
            selection=selection,
            available_roles=available_roles,
            population_status=population,
            role_validation=role_validation,
            reason=reason,
            records=records,
        )
