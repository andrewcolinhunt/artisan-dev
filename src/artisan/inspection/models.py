"""Typed inspection projections and schemas, independent of protocol result objects."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    TypeAdapter,
    model_validator,
)

from artisan.inspection._boundary import CommitErrorPayload, ErrorPayload
from artisan.operations.base.operation_example import OperationExample
from artisan.orchestration.run_status import RunStepStatus
from artisan.registry.models import (
    DefinitionKind,
    DiscoveryError,
    DiscoverySource,
    InputSpecMetadata,
    NameCollision,
    OperationMetadata,
    OperationSummary,
    OutputSpecMetadata,
)
from artisan.registry.retention import (
    DiagnosticsRetention,
    EphemeralCallbackRetention,
    EphemeralCompositeOutputRetention,
    PersistedOutputRetention,
)
from artisan.schemas.execution.cache_reuse import CacheReuse
from artisan.schemas.execution.command_record import CommandRecording
from artisan.schemas.execution.delivery_diagnostics import ExecutionResourcesObservation
from artisan.schemas.execution.gpu import ObservedGPUHost
from artisan.schemas.orchestration.step_lifecycle import StepDisposition, StepStatus
from artisan.visualization.comparison import (
    ComparisonCoverage,
    ComparisonDiagnostic,
    ComparisonMetricSummary,
    ComparisonPair,
    ComparisonSide,
    ComparisonSpec,
    ComparisonStatus,
)
from artisan.visualization.inspect import DiagnosisUpstreamScope
from artisan.visualization.outcomes import (
    AssessmentCheckSummary,
    AssessmentObservation,
    AssessmentSpec,
    CountAssessment,
    CountingBasis,
    MetricFieldSchema,
    ResolvedOutcomeSelection,
)


class Projection(BaseModel):
    """A concrete transport projection rejects unexpected fields."""

    model_config = ConfigDict(extra="forbid")


class FollowUp(Projection):
    """A portable capability invocation continuing the selected evidence."""

    capability: str
    arguments: dict[str, JsonValue]


class Response(Projection):
    """Transport contract version, distinct from a registry schema version."""

    projection_version: Literal["1"] = "1"
    follow_up: FollowUp | None = None


class Page[T](Projection):
    """One selected collection; totals precede response pagination."""

    items: list[T]
    returned_items: int
    total_items: int | None
    has_more: bool
    next_cursor: str | None
    view_id: str
    omitted_fields: list[str]


class PageResponse[T](Page[T], Response):
    """A response whose sole paged collection is top-level items."""


class OperationIdentity(Projection):
    """Smallest useful registered-operation identity."""

    name: str
    kind: DefinitionKind


class OperationList(PageResponse[OperationSummary | OperationIdentity]):
    """Selected catalogue summaries or identities."""

    detail: Literal["summary", "identity"]


class CapabilityBase(Response):
    """Installed package identity and bounded discovery counts."""

    artisan_version: str
    read_only: Literal[True]
    delta_root: None = None
    files_root: None = None
    operations_count: int
    composites_count: int = 0
    source_count: int
    error_count: int
    name_collision_count: int


class CapabilitySummary(CapabilityBase):
    """Discovery summary without arbitrary module/exception lists."""

    view: Literal["summary"] = "summary"


class CapabilitySources(CapabilityBase, Page[DiscoverySource]):
    """One page of imported discovery sources."""

    view: Literal["sources"] = "sources"


class CapabilityErrors(CapabilityBase, Page[DiscoveryError]):
    """One page of discovery import errors."""

    view: Literal["errors"] = "errors"


class CapabilityCollisions(CapabilityBase, Page[NameCollision]):
    """One page of operation-name collisions."""

    view: Literal["name_collisions"] = "name_collisions"


CapabilityResult = (
    CapabilitySummary | CapabilitySources | CapabilityErrors | CapabilityCollisions
)


class OperationAll(OperationMetadata, Response):
    """Complete registry metadata in a versioned inspection projection."""

    section: Literal["all"] = "all"


class OperationHeader(Response):
    """Identity needed to interpret one metadata section."""

    name: str
    kind: DefinitionKind
    source_module: str


class OperationOverview(OperationHeader):
    """Operation identity, description and section counts."""

    section: Literal["summary"] = "summary"
    description: str
    input_count: int
    output_count: int
    example_count: int
    tag_count: int
    calls_operations: bool = False
    composition_status: Literal["compiled_defaults", "requires_params"] | None = None


class OperationParameters(OperationHeader):
    """An indivisible parameter schema retaining its references."""

    section: Literal["params"] = "params"
    params_schema: dict[str, JsonValue]


class InputRole(Projection):
    """One named input contract."""

    role: str
    spec: InputSpecMetadata


class OutputRole(Projection):
    """One named output contract."""

    role: str
    spec: OutputSpecMetadata


class OperationInputs(OperationHeader, Page[InputRole]):
    """One page of named input contracts."""

    section: Literal["inputs"] = "inputs"


class OperationOutputs(OperationHeader, Page[OutputRole]):
    """One page of named output contracts."""

    section: Literal["outputs"] = "outputs"


class OperationExamples(OperationHeader, Page[OperationExample]):
    """One page of declared usage examples."""

    section: Literal["examples"] = "examples"


class OperationTags(OperationHeader, Page[str]):
    """One page of operation tags."""

    section: Literal["tags"] = "tags"


class OperationRetention(OperationHeader):
    """Static pre-execution retention boundary for one operation or composite."""

    section: Literal["retention"] = "retention"
    calls_operations: bool = False
    persisted_outputs: list[PersistedOutputRetention]
    ephemeral_composite_outputs: list[EphemeralCompositeOutputRetention]
    ephemeral_callback_outputs: list[EphemeralCallbackRetention]
    callback_note: str | None = None
    diagnostics_only: DiagnosticsRetention


OperationDescription = (
    OperationAll
    | OperationOverview
    | OperationParameters
    | OperationInputs
    | OperationOutputs
    | OperationExamples
    | OperationTags
    | OperationRetention
)


class ArtifactIdentity(Projection):
    """Artifact occurrence with explicitly selected metadata only."""

    artifact_id: str
    artifact_type: str
    origin_step_number: int | None
    current_step_number: int | None
    pipeline_run_id: str | None


class ArtifactSelected(ArtifactIdentity):
    """An artifact occurrence carrying only requested metadata keys."""

    metadata: dict[str, JsonValue]


class StepArtifactIdentity(ArtifactIdentity):
    """One accepted step output occurrence preserving its exact output role."""

    role: str


class StepArtifactSelected(ArtifactSelected):
    """One accepted step output occurrence carrying its role and selected metadata."""

    role: str


class StepResultResponse(PageResponse[StepArtifactIdentity | StepArtifactSelected]):
    """Accepted step outputs with resolved attempt identity and available roles."""

    pipeline_run_id: str
    step_name: str | None = None
    step_number: int | None = None
    step_run_id: str | None = None
    available_roles: list[str]


class RunRow(Projection):
    """An authoritative run rollup, not an outcome assessment."""

    pipeline_run_id: str
    step_count: int
    last_status: str | None
    started_at: datetime | None
    ended_at: datetime | None


class ListedRun(RunRow):
    """A run rollup with the name its pipeline was given."""

    run_name: str | None


class HistoryRow(Projection):
    """One accepted output of one run, with the settings recorded for its step."""

    pipeline_run_id: str
    run_name: str | None
    step_number: int
    step_name: str
    step_run_id: str
    operation: str
    params: str
    called_params: str | None
    other_settings: str
    role: str
    artifact_type: str
    artifact_id: str
    produced: bool
    reused_from: str | None
    finished_at: datetime


class ReuseExplanation(Response):
    """Why one step's units ran, beside the latest earlier attempt."""

    pipeline_run_id: str
    step_name: str
    step_number: int
    step_run_id: str
    operation: str
    cache_reuse: CacheReuse | None
    compared_pipeline_run_id: str | None = None
    compared_step_run_id: str | None = None
    software_changed: bool | None = None
    settings_changed: list[str] = Field(default_factory=list)
    inputs_changed: list[str] = Field(default_factory=list)
    omitted_setting_count: int = 0
    note: str | None = None


class StatusResponse(RunRow, Response):
    """A run rollup and one page of current steps."""

    steps: Page[RunStepStatus]


class Edge(Projection):
    """One directed artifact provenance edge."""

    source_artifact_id: str
    target_artifact_id: str


class ProvenanceResponse(Response):
    """Paged selected edges with a separate depth-coverage flag."""

    artifact_id: str
    direction: Literal["backward", "forward"]
    depth: int
    traversal_truncated: bool
    edges: Page[Edge]


class FailureIdentity(Projection):
    """Failure reference without potentially large diagnostics.

    ``execution_run_id`` is set only for ``execution`` scope and ``units`` only
    for ``unit`` scope.
    """

    step: int
    operation: str
    scope: Literal["execution", "unit", "step"]
    execution_run_id: str | None
    timestamp_start: datetime | None
    code: str | None
    recovery_hint: str | None
    field: str | None
    units: str | None
    log: str | None


class FailureRow(FailureIdentity):
    """Failure identity plus its diagnostics.

    A long ``error`` of a unit or step row is cut short and says so at its end.
    """

    suggestions: list[str] | None
    error: str | None


class InvocationCommands(Projection):
    """One observed invocation's unchanged command indices and coverage."""

    invocation_id: str = Field(min_length=1, strict=True)
    call_path: tuple[str, ...]
    operation_name: str = Field(min_length=1, strict=True)
    operation_version: str = Field(min_length=1, strict=True)
    recording: CommandRecording


class ExecutionCommands(Projection):
    """Command observations under one original execution, without new child nodes.

    A direct curator recording and grouped scientific observations are exclusive.
    A null omission count denotes absent diagnostics. A present zero count keeps
    an observed empty invocation collection distinct from unavailable evidence.
    """

    execution_run_id: str = Field(min_length=1, strict=True)
    status: Literal["complete", "partial", "unavailable"]
    recording: CommandRecording | None
    invocations: tuple[InvocationCommands, ...]
    omitted_invocations: int | None = Field(strict=True, ge=0)

    @model_validator(mode="after")
    def _validate_coverage(self) -> ExecutionCommands:
        if self.recording is not None and (
            self.invocations or self.omitted_invocations != 0
        ):
            msg = "Direct command evidence cannot coexist with invocation groups"
            raise ValueError(msg)
        if self.omitted_invocations is None and self.invocations:
            msg = "Absent diagnostics cannot contain invocation observations"
            raise ValueError(msg)
        ids = [item.invocation_id for item in self.invocations]
        if len(ids) != len(set(ids)):
            msg = "Command observations repeat an invocation identity"
            raise ValueError(msg)
        if self.status != _command_coverage(
            self.recording, self.invocations, self.omitted_invocations
        ):
            msg = "Command coverage differs from its available observations"
            raise ValueError(msg)
        return self


def _command_coverage(
    recording: CommandRecording | None,
    invocations: tuple[InvocationCommands, ...],
    omitted: int | None,
) -> Literal["complete", "partial", "unavailable"]:
    if recording is not None:
        return recording.status
    if omitted is None:
        return "unavailable"
    statuses = [item.recording.status for item in invocations]
    if omitted == 0 and all(status == "complete" for status in statuses):
        return "complete"
    return (
        "partial"
        if any(status != "unavailable" for status in statuses)
        else "unavailable"
    )


class DiagnosisHeader(Response):
    """Coverage facts shared by every diagnosis view."""

    pipeline_run_id: str
    last_status: str | None
    failed_execution_count: int
    affected_step_count: int
    similar_run_count: int
    matching_failed_run_count: int
    similar_run_limit: int
    upstream_edge_count: int
    upstream_scope: DiagnosisUpstreamScope


class DiagnosisSummary(DiagnosisHeader):
    """Diagnosis counts and advisory actions without hidden evidence samples."""

    view: Literal["summary"] = "summary"
    suggested_actions: list[str]
    detail_views: list[Literal["failures", "similar_runs", "upstream_edges"]]
    evidence_note: str


class DiagnosisFailures(DiagnosisHeader, Page[FailureRow | FailureIdentity]):
    """One page of selected execution, unit and step failures."""

    view: Literal["failures"] = "failures"
    detail: Literal["full", "identity"]


class DiagnosisRuns(DiagnosisHeader, Page[ListedRun]):
    """A page within the most recent matching failed-run window."""

    view: Literal["similar_runs"] = "similar_runs"


class DiagnosisEdges(DiagnosisHeader, Page[Edge]):
    """A page within the selected seed/depth provenance union."""

    view: Literal["upstream_edges"] = "upstream_edges"


DiagnosisResult = DiagnosisSummary | DiagnosisFailures | DiagnosisRuns | DiagnosisEdges


class LogsResponse(Response):
    """A bounded failure-log excerpt, never a complete-log assertion."""

    step_name: str | None = None
    step_number: int | None = None
    step_run_id: str | None = None
    lines: list[str]
    truncated: bool
    truncation_reasons: list[Literal["bytes", "lines", "files"]]
    partial_first_line: bool


class MetricValueIdentity(Projection):
    """One accepted metric artifact with exact unrounded JSON values."""

    artifact_id: str
    original_name: str | None = None
    origin_step_number: int | None = None
    values: dict[str, JsonValue]


class MetricValueSelected(MetricValueIdentity):
    """One accepted metric artifact with selected metadata keys."""

    metadata: dict[str, JsonValue]


class InspectMetricsHeader(Response):
    """Resolved step attempt and metric role header shared by schema and values views."""

    selection: ResolvedOutcomeSelection
    available_roles: list[str]
    population_status: Literal["available", "unavailable"]
    role_validation: Literal["validated", "deferred", "unavailable"]
    reason: str | None = None


class InspectMetricsSchemaResponse(InspectMetricsHeader):
    """Complete metric-key schema and metadata-key discovery for one metric role."""

    view: Literal["schema"] = "schema"
    observation_count: int | None
    metric_fields: list[MetricFieldSchema]
    metadata_keys_present: list[str]


class InspectMetricsValuesResponse(
    InspectMetricsHeader, Page[MetricValueIdentity | MetricValueSelected]
):
    """One page of exact unrounded metric values."""

    view: Literal["values"] = "values"


InspectMetricsResult = InspectMetricsSchemaResponse | InspectMetricsValuesResponse


class ArtifactDetailHeader(Response):
    """Identity and metadata summary shared across single-artifact inspection views."""

    artifact_id: str
    artifact_type: str
    original_name: str | None = None
    extension: str | None = None
    origin_step_number: int | None = None
    metadata_keys_present: list[str]
    metadata: dict[str, JsonValue] | None = None
    content_available_inline: bool


class ArtifactSummaryResponse(ArtifactDetailHeader):
    """Bounded descriptor summary for one committed artifact without raw payloads."""

    view: Literal["summary"] = "summary"
    summary: dict[str, JsonValue]


class ArtifactJsonContentResponse(ArtifactDetailHeader):
    """Complete inline JSON payload for a metric or execution-config artifact."""

    view: Literal["content"] = "content"
    content_kind: Literal["metric", "config"]
    artifact_references: list[str] | None = None
    content: dict[str, JsonValue]


class ArtifactCsvContentResponse(ArtifactDetailHeader, Page[dict[str, JsonValue]]):
    """Paged CSV rows with column names and dtypes for a CSV artifact."""

    view: Literal["content"] = "content"
    content_kind: Literal["csv"] = "csv"
    columns: list[str]
    dtypes: dict[str, str]
    row_count: int


InspectArtifactResult = (
    ArtifactSummaryResponse | ArtifactJsonContentResponse | ArtifactCsvContentResponse
)


class ArrayDescriptorRow(Projection):
    """Descriptor metadata for one ArrayArtifact without reading binary buffers."""

    artifact_id: str
    name: str
    artifact_type: str
    step: int | None
    array_name: str | None = None
    n_body: int | None = None
    layout: str | None = None
    dtype: str | None = None
    shape: list[int] | None = None
    value_shape: list[int] | None = None
    axis_types: list[str] | None = None
    units: str | None = None
    symmetry: str | None = None
    missing_semantics: str | None = None
    categories: list[str] | None = None


class InspectArraysResponse(PageResponse[ArrayDescriptorRow]):
    """Paged ArrayArtifact descriptors across a run or selected step."""

    pipeline_run_id: str
    step_name: str | None = None
    step_number: int | None = None
    step_run_id: str | None = None


class StepTimingRow(Projection):
    """Step-level timing summary for one current or selected step attempt."""

    step_number: int
    step_name: str
    step_run_id: str
    status: StepStatus
    disposition: StepDisposition | None = None
    duration_seconds: float | None = None
    timings: dict[str, float]


class ExecutionPhaseStatRow(Projection):
    """Aggregate phase statistics across fresh successful executions of a step."""

    step_number: int
    step_name: str
    step_run_id: str
    phase: str
    mean: float | None = None
    std: float | None = None
    min: float | None = None
    max: float | None = None
    observed_count: int
    total_count: int


class ExecutionTimingRow(Projection):
    """One outer execution's identity, cache status, duration, and hardware summary."""

    step_number: int
    step_name: str
    step_run_id: str
    execution_run_id: str
    operation_name: str
    unit_index: int | None = None
    cache_hit: bool
    outcome: str
    duration_seconds: float | None = None
    diagnostics_status: Literal["complete", "partial", "unavailable"]
    gpu_host: ObservedGPUHost | None = None
    execution_resources: ExecutionResourcesObservation | None = None


class RunTimingsStepsResponse(PageResponse[StepTimingRow]):
    """Paged step-level timings and dispositions."""

    pipeline_run_id: str
    view: Literal["steps"] = "steps"


class RunTimingsStatsResponse(PageResponse[ExecutionPhaseStatRow]):
    """Paged execution phase statistics."""

    pipeline_run_id: str
    view: Literal["execution_stats"] = "execution_stats"


class RunTimingsExecutionsResponse(PageResponse[ExecutionTimingRow]):
    """Paged outer execution membership, including succeeded and failed units."""

    pipeline_run_id: str
    view: Literal["executions"] = "executions"


RunTimingsResult = (
    RunTimingsStepsResponse | RunTimingsStatsResponse | RunTimingsExecutionsResponse
)


class InvocationDiagnosticSummary(Projection):
    """Header summary for one observed invocation without raw tool output text."""

    invocation_id: str
    call_path: list[str]
    operation_name: str
    operation_version: str
    succeeded: bool
    cleanup: Literal["closed", "unknown"]
    duration_seconds: float
    timings: dict[str, float]
    command_status: Literal["complete", "partial", "unavailable"]
    command_count: int
    has_tool_output: bool
    phase: str | None = None
    error: str | None = None


class ExecutionDiagnosticSummaryResponse(Response):
    """Delivery diagnostic header for one execution without raw log bodies."""

    view: Literal["summary"] = "summary"
    execution_run_id: str
    execution_kind: Literal["scientific", "curator"]
    operation_name: str
    diagnostics_status: Literal["complete", "partial", "unavailable"]
    outcome: str | None = None
    cleanup: Literal["closed", "unknown"] | None = None
    timestamp_start: datetime | None = None
    duration_seconds: float | None = None
    gpu_host: ObservedGPUHost | None = None
    execution_resources: ExecutionResourcesObservation | None = None
    omitted_invocations: int | None = None
    invocations: list[InvocationDiagnosticSummary]
    worker_log_available: bool


class ExecutionCommandsResponse(PageResponse[InvocationCommands]):
    """Validated command recordings for one execution, paged by invocation."""

    view: Literal["commands"] = "commands"
    execution_run_id: str
    status: Literal["complete", "partial", "unavailable"]
    recording: CommandRecording | None = None
    omitted_invocations: int | None = None


class ExecutionTextLogResponse(Response):
    """Bounded tail excerpt of sanitized tool_output or provider worker_log."""

    view: Literal["tool_output", "worker_log"]
    execution_run_id: str
    diagnostics_status: Literal["complete", "partial", "unavailable"]
    invocation_id: str | None = None
    available: bool
    lines: list[str]
    truncated: bool
    truncation_reasons: list[Literal["bytes", "lines", "files"]]
    partial_first_line: bool


ExecutionDiagnosticsResult = (
    ExecutionDiagnosticSummaryResponse
    | ExecutionCommandsResponse
    | ExecutionTextLogResponse
)


class AssessmentFacts(Projection):
    """Full-population assessment facts without criterion or observation copies."""

    spec_id: str
    evidence_id: str
    reader_version: Literal["1"]
    evaluator_version: Literal["1"]
    selection: ResolvedOutcomeSelection
    execution_status: StepStatus
    population_status: Literal["available", "unavailable"]
    role_validation: Literal["validated", "deferred", "unavailable"]
    counting_basis: CountingBasis
    observation_count: int | None
    checks: list[AssessmentCheckSummary]
    count_check: CountAssessment | None
    assessment_status: Literal["pass", "fail", "incomplete", "unassessed"]
    reason: str | None


class AssessmentHeader(AssessmentFacts, Response):
    """Declared criteria and aggregate facts shared by assessment views."""

    spec: AssessmentSpec


class AssessmentSummary(AssessmentHeader):
    """Complete assessment aggregates without supporting observation rows."""

    view: Literal["summary"] = "summary"


class AssessmentObservations(AssessmentHeader, Page[AssessmentObservation]):
    """One evidence page; aggregates still describe the complete population."""

    view: Literal["observations"] = "observations"


AssessmentResult = AssessmentSummary | AssessmentObservations


class ComparisonHeader(Response):
    """Complete comparison aggregates; each optional assessment shares one spec."""

    spec: ComparisonSpec
    spec_id: str
    evidence_id: str
    reader_version: str
    evaluator_version: str
    comparability_basis: Literal["caller_declared"]
    counting_basis: CountingBasis
    baseline: ComparisonSide
    candidate: ComparisonSide
    comparison_status: ComparisonStatus
    coverage: ComparisonCoverage
    metrics: list[ComparisonMetricSummary]
    assessment_population: Literal["complete_selected_role"] | None
    baseline_assessment: AssessmentFacts | None
    candidate_assessment: AssessmentFacts | None


class ComparisonSummary(ComparisonHeader):
    """Comparison counts and numeric summaries without supporting rows."""

    view: Literal["summary"] = "summary"


class ComparisonPairs(ComparisonHeader, Page[ComparisonPair]):
    """One page of structural matches, including incomparable measurements."""

    view: Literal["pairs"] = "pairs"


class ComparisonUnmatched(ComparisonHeader, Page[ComparisonDiagnostic]):
    """One page of observations outside the explicit correspondence."""

    view: Literal["unmatched"] = "unmatched"


class ComparisonInvalid(ComparisonHeader, Page[ComparisonDiagnostic]):
    """One page of invalid or ambiguous matching keys."""

    view: Literal["invalid"] = "invalid"


ComparisonResult = (
    ComparisonSummary | ComparisonPairs | ComparisonUnmatched | ComparisonInvalid
)


def output_schema(success_type: Any) -> dict[str, Any]:
    """Generate the actual success/error schema advertised to MCP clients."""
    schema = TypeAdapter(success_type | ErrorPayload | CommitErrorPayload).json_schema()
    return {**_without_titles(schema), "type": "object"}


def _without_titles(schema: Any) -> Any:
    """Drop titles, which validate nothing, without touching stated values."""
    if isinstance(schema, list):
        return [_without_titles(item) for item in schema]
    if not isinstance(schema, dict):
        return schema
    return {
        key: value
        if key in {"const", "default", "enum", "examples"}
        else _without_titles(value)
        for key, value in schema.items()
        # A property may itself be called "title"; its value is a schema.
        if key != "title" or not isinstance(value, str)
    }
