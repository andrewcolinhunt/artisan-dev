"""Authoritative strict requests for the fixed bounded inspection surface."""

from __future__ import annotations

from typing import Annotated, Literal, Self

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    JsonValue,
    field_validator,
    model_validator,
)

from artisan.errors import ErrorCode
from artisan.inspection._boundary import invalid_input
from artisan.inspection._evidence import evidence_error
from artisan.inspection._pagination import reject_cursor
from artisan.provenance.projection import (
    AncestorSpec,
    AnchorSpec,
    DescendantSpec,
    _validate_projection_inputs,
)
from artisan.visualization.comparison import ComparisonSpec
from artisan.visualization.outcomes import (
    ArtifactId,
    AssessmentSpec,
    Label,
    MetadataKey,
    MetricPath,
    OutcomeSelection,
)

PageLimit = Annotated[int, Field(strict=True, ge=1, le=100)]
RowLimit = Annotated[int, Field(strict=True, ge=1, le=100)]
StepNumber = Annotated[int, Field(strict=True, ge=0)]
TailLines = Annotated[int, Field(strict=True, ge=1, le=1_000)]
ProvenanceDepth = Annotated[int, Field(strict=True, ge=1, le=10)]
CapabilityView = Literal["summary", "sources", "errors", "name_collisions"]
OperationSection = Literal[
    "all", "summary", "inputs", "outputs", "params", "examples", "tags", "retention"
]
DiagnosisView = Literal["summary", "failures", "similar_runs", "upstream_edges"]
MetricsView = Literal["schema", "values"]
ArtifactView = Literal["summary", "content"]
TimingsView = Literal["steps", "execution_stats", "executions"]
DiagnosticsView = Literal["summary", "commands", "tool_output", "worker_log"]


class Request(BaseModel):
    """Reject coercion and undeclared caller fields before any reads."""

    model_config = ConfigDict(extra="forbid", strict=True, validate_default=True)


class PagedRequest(Request):
    """Shared page controls, excluded from evidence selection identity."""

    limit: PageLimit = 50
    cursor: str | None = None


class CapabilitiesRequest(PagedRequest):
    """Select a startup discovery summary or one complete collection."""

    view: CapabilityView = "summary"

    @model_validator(mode="after")
    def validate_view(self) -> Self:
        if self.view == "summary":
            reject_cursor(self.cursor)
        return self


class ListOperationsRequest(PagedRequest):
    """Select registered operations with normalized case-insensitive queries."""

    query: str | None = None
    kind: Literal["creator", "curator", "composite"] | None = None
    tag: str | None = None
    detail: Literal["summary", "identity"] = "summary"

    @field_validator("query")
    @classmethod
    def normalize_query(cls, value: str | None) -> str | None:
        return value.lower() if value is not None else None


class DescribeOperationRequest(PagedRequest):
    """Select complete operation metadata, retention preview, or one paged section."""

    name: str
    section: OperationSection = "all"
    params: dict[str, JsonValue] | None = None

    @model_validator(mode="after")
    def validate_section(self) -> Self:
        if self.section in {"all", "summary", "params", "retention"}:
            reject_cursor(self.cursor)
        if self.params is not None and self.section != "retention":
            invalid_input(
                "params",
                "Parameters are accepted only when section is 'retention'",
            )
        return self


class ListRunsRequest(PagedRequest):
    """Select persisted run rollups."""

    limit: PageLimit = 20


class QueryHistoryRequest(PagedRequest):
    """Select accepted outputs of every run by step, artifact and parameter."""

    pipeline_run_id: str | None = None
    run_name: str | None = None
    operation: str | None = None
    step_name: str | None = None
    artifact_type: str | None = None
    artifact_ids: list[str] | None = None
    params: dict[str, JsonValue] | None = None


class ProjectLineageRequest(PagedRequest):
    """Select lineage anchors and the ancestors and descendants to set beside them."""

    anchor: AnchorSpec
    ancestors: dict[str, AncestorSpec] | None = None
    descendants: dict[str, DescendantSpec] | None = None

    @model_validator(mode="after")
    def validate_aliases(self) -> Self:
        _validate_projection_inputs(self.ancestors or {}, self.descendants or {}, "::")
        return self


class RunStatusRequest(PagedRequest):
    """Select one run's current status and steps."""

    pipeline_run_id: str


class DiagnoseRunRequest(RunStatusRequest):
    """Select diagnosis evidence without treating status as termination proof."""

    view: DiagnosisView = "summary"
    detail: Literal["full", "identity"] = "full"

    @model_validator(mode="after")
    def validate_view(self) -> Self:
        if self.view == "summary":
            reject_cursor(self.cursor)
        if self.detail == "identity" and self.view != "failures":
            invalid_input(
                "detail", "Identity detail is available only in the failures view"
            )
        return self


class QueryArtifactsRequest(PagedRequest):
    """Select accepted artifact references and exact metadata keys."""

    artifact_type: str | None = None
    pipeline_run_id: str | None = None
    metadata_keys: list[str] | None = None

    @field_validator("metadata_keys")
    @classmethod
    def normalize_keys(cls, value: list[str] | None) -> list[str]:
        return sorted(set(value or []))


class StepResultRequest(QueryArtifactsRequest):
    """Select accepted artifact references for one step attempt and optional role."""

    pipeline_run_id: str
    step_name: str | None = None
    step_number: StepNumber | None = None
    step_run_id: ArtifactId | None = None
    role: str | None = None

    @model_validator(mode="after")
    def validate_step_selector(self) -> Self:
        _require_step_selector(self.step_name, self.step_number, self.step_run_id)
        return self


class ExplainReuseRequest(Request):
    """Select one step attempt whose reuse to explain."""

    pipeline_run_id: str
    step_name: str | None = None
    step_number: StepNumber | None = None
    step_run_id: ArtifactId | None = None

    @model_validator(mode="after")
    def validate_step_selector(self) -> Self:
        _require_step_selector(self.step_name, self.step_number, self.step_run_id)
        return self


class StepLogsRequest(Request):
    """Request a bounded failure-log excerpt for one selected step attempt."""

    pipeline_run_id: str
    step_name: str | None = None
    step_number: StepNumber | None = None
    step_run_id: ArtifactId | None = None
    tail_lines: TailLines = 200

    @model_validator(mode="after")
    def validate_step_selector(self) -> Self:
        _require_step_selector(self.step_name, self.step_number, self.step_run_id)
        return self


class InspectMetricsRequest(PagedRequest):
    """Discover metric schema or read exact unrounded values for one step attempt."""

    pipeline_run_id: Label
    step_name: Label | None = None
    step_number: StepNumber | None = None
    step_run_id: ArtifactId | None = None
    role: Label | None = None
    view: MetricsView = "schema"
    metric_paths: list[MetricPath] | None = None
    metadata_keys: list[MetadataKey] | None = None

    @field_validator("metadata_keys")
    @classmethod
    def normalize_keys(cls, value: list[MetadataKey] | None) -> list[MetadataKey]:
        return sorted(set(value or []))

    @field_validator("metric_paths")
    @classmethod
    def normalize_paths(cls, value: list[MetricPath] | None) -> list[MetricPath] | None:
        if value is None:
            return None
        unique = [list(path) for path in sorted({tuple(path) for path in value})]
        if len(unique) > 40:
            invalid_input(
                "metric_paths", "At most 40 distinct metric_paths may be selected"
            )
        return unique

    @model_validator(mode="after")
    def validate_request(self) -> Self:
        _require_step_selector(self.step_name, self.step_number, self.step_run_id)
        if self.view == "schema":
            reject_cursor(self.cursor)
        elif self.cursor is not None and self.step_run_id is None:
            raise evidence_error(
                ErrorCode.INVALID_EVIDENCE_CURSOR,
                field="cursor",
                hint="Continue with the exact step_run_id from the previous response.",
            )
        return self


class InspectArtifactRequest(Request):
    """Inspect one committed artifact's summary descriptors or bounded inline content."""

    artifact_id: ArtifactId
    view: ArtifactView = "summary"
    metadata_keys: list[MetadataKey] | None = None
    row_limit: RowLimit = 25
    cursor: str | None = None

    @field_validator("metadata_keys")
    @classmethod
    def normalize_keys(cls, value: list[MetadataKey] | None) -> list[MetadataKey]:
        return sorted(set(value or []))

    @model_validator(mode="after")
    def validate_view(self) -> Self:
        if self.view == "summary":
            reject_cursor(self.cursor)
        return self


class InspectArraysRequest(PagedRequest):
    """List ArrayArtifact descriptors across a run or selected step without payload reads."""

    pipeline_run_id: Label
    step_name: Label | None = None
    step_number: StepNumber | None = None
    step_run_id: ArtifactId | None = None
    array_name: str | None = None
    artifact_type: str | None = None


class RunTimingsRequest(PagedRequest):
    """Inspect step timings, execution phase stats, or outer execution membership."""

    pipeline_run_id: Label
    view: TimingsView = "steps"
    step_name: Label | None = None
    step_number: StepNumber | None = None
    step_run_id: ArtifactId | None = None


class ExecutionDiagnosticsRequest(PagedRequest):
    """Inspect delivery diagnostics, commands, tool output, or worker log for one execution."""

    execution_run_id: Label
    view: DiagnosticsView = "summary"
    invocation_id: Label | None = None
    tail_lines: TailLines = 200

    @model_validator(mode="after")
    def validate_view(self) -> Self:
        if self.view in {"summary", "tool_output", "worker_log"}:
            reject_cursor(self.cursor)
        if self.invocation_id is not None and self.view not in {
            "commands",
            "tool_output",
        }:
            invalid_input(
                "invocation_id",
                "invocation_id is available only for commands and tool_output views",
            )
        return self


class ProvenanceRequest(PagedRequest):
    """Select a depth-bounded walk independently of edge pagination."""

    artifact_id: str
    direction: Literal["backward", "forward"] = "backward"
    depth: ProvenanceDepth = 3


class AssessmentRequest(OutcomeSelection, PagedRequest):
    """Reuse the domain selection contract with explicit assessment criteria."""

    spec: AssessmentSpec
    view: Literal["summary", "observations"] = "summary"

    @model_validator(mode="after")
    def validate_view(self) -> Self:
        _validate_attempts(self.view, self.cursor, self)
        return self


class ComparisonRequest(PagedRequest):
    """Compare declared populations, preserving both exact attempt selectors."""

    baseline: OutcomeSelection
    candidate: OutcomeSelection
    spec: ComparisonSpec
    view: Literal["summary", "pairs", "unmatched", "invalid"] = "summary"

    @model_validator(mode="after")
    def validate_view(self) -> Self:
        _validate_attempts(self.view, self.cursor, self.baseline, self.candidate)
        return self


def _require_step_selector(
    step_name: str | None,
    step_number: int | None,
    step_run_id: str | None,
) -> None:
    if step_name is None and step_number is None and step_run_id is None:
        invalid_input(
            "step_name",
            "Provide at least one of step_name, step_number, or step_run_id",
        )


def _validate_attempts(
    view: str, cursor: str | None, *selections: OutcomeSelection
) -> None:
    if view == "summary":
        reject_cursor(cursor)
    elif cursor is not None and any(item.step_run_id is None for item in selections):
        raise evidence_error(
            ErrorCode.INVALID_EVIDENCE_CURSOR,
            field="cursor",
            hint="Continue with every exact step_run_id from the previous response.",
        )
