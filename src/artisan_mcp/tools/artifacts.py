"""Thin named MCP adapters for shared bounded inspections."""

from __future__ import annotations

from fastmcp import Context, FastMCP
from fastmcp.tools import ToolResult

from artisan.inspection.catalog import ArtifactPage
from artisan.inspection.models import (
    InspectArraysResponse,
    InspectArtifactResult,
    StepResultResponse,
    output_schema,
)
from artisan.inspection.requests import (
    ArtifactView,
    PageLimit,
    RowLimit,
    StepNumber,
)
from artisan.visualization.outcomes import ArtifactId, Label, MetadataKey
from artisan_mcp._boundary import inspection_tool
from artisan_mcp._common import READ_ONLY


def register(mcp: FastMCP) -> None:
    """Register individual read-only tools using the core request definitions."""

    @mcp.tool(annotations=READ_ONLY, output_schema=output_schema(ArtifactPage))
    def artisan_query_artifacts(
        ctx: Context,
        artifact_type: str | None = None,
        pipeline_run_id: str | None = None,
        metadata_keys: list[str] | None = None,
        limit: PageLimit = 50,
        cursor: str | None = None,
    ) -> ToolResult:
        """Find artifact references by type and/or accepted run membership.

        References preserve origin and current step numbers; cached and passthrough
        outputs can have different origins. Metadata is omitted unless exact
        top-level metadata_keys are selected. No artifact content is returned.
        Follow the cursor for all selected occurrences and use IDs for provenance.
        """
        return inspection_tool(
            "query_artifacts",
            {
                "artifact_type": artifact_type,
                "pipeline_run_id": pipeline_run_id,
                "metadata_keys": metadata_keys,
                "limit": limit,
                "cursor": cursor,
            },
            ctx=ctx,
        )

    @mcp.tool(annotations=READ_ONLY, output_schema=output_schema(StepResultResponse))
    def artisan_get_step_result(
        ctx: Context,
        pipeline_run_id: str,
        step_name: str | None = None,
        step_number: StepNumber | None = None,
        step_run_id: ArtifactId | None = None,
        role: str | None = None,
        artifact_type: str | None = None,
        metadata_keys: list[str] | None = None,
        limit: PageLimit = 50,
        cursor: str | None = None,
    ) -> ToolResult:
        """Get accepted output references and roles for one selected step attempt.

        Provide at least one of step_name, step_number, or step_run_id; step_name
        alone selects the highest current position with that name. Each returned
        item carries its exact output role and the header lists available_roles.
        Filter by role or artifact_type and request metadata_keys explicitly.
        """
        return inspection_tool(
            "get_step_result",
            {
                "pipeline_run_id": pipeline_run_id,
                "step_name": step_name,
                "step_number": step_number,
                "step_run_id": step_run_id,
                "role": role,
                "artifact_type": artifact_type,
                "metadata_keys": metadata_keys,
                "limit": limit,
                "cursor": cursor,
            },
            ctx=ctx,
        )

    @mcp.tool(annotations=READ_ONLY, output_schema=output_schema(InspectArtifactResult))
    def artisan_inspect_artifact(
        ctx: Context,
        artifact_id: ArtifactId,
        view: ArtifactView = "summary",
        metadata_keys: list[MetadataKey] | None = None,
        row_limit: RowLimit = 25,
        cursor: str | None = None,
    ) -> ToolResult:
        """Describe one committed artifact's metadata or read bounded inline content.

        Summary view returns descriptors and metadata_keys_present for every
        artifact type without loading binary array buffers. Content view returns
        exact unrounded JSON for metrics, reference-preserving JSON for configs,
        or paged rows for CSVs; binary and array payloads require Python hydration.
        """
        return inspection_tool(
            "inspect_artifact",
            {
                "artifact_id": artifact_id,
                "view": view,
                "metadata_keys": metadata_keys,
                "row_limit": row_limit,
                "cursor": cursor,
            },
            ctx=ctx,
        )

    @mcp.tool(annotations=READ_ONLY, output_schema=output_schema(InspectArraysResponse))
    def artisan_inspect_arrays(
        ctx: Context,
        pipeline_run_id: Label,
        step_name: Label | None = None,
        step_number: StepNumber | None = None,
        step_run_id: ArtifactId | None = None,
        array_name: str | None = None,
        artifact_type: str | None = None,
        limit: PageLimit = 50,
        cursor: str | None = None,
    ) -> ToolResult:
        """List ArrayArtifact descriptors across a run or step without payload reads.

        Returns array_name, n_body, layout, dtype, shape, value_shape, axis_types,
        units, symmetry, missing_semantics, and categories for ArrayArtifact and
        registered subclasses without touching binary array buffers. An artifact
        of an unregistered type may be an array, so it is listed without these
        fields. Filter by step selector, array_name, or artifact_type and page
        with follow_up.
        """
        return inspection_tool(
            "inspect_arrays",
            {
                "pipeline_run_id": pipeline_run_id,
                "step_name": step_name,
                "step_number": step_number,
                "step_run_id": step_run_id,
                "array_name": array_name,
                "artifact_type": artifact_type,
                "limit": limit,
                "cursor": cursor,
            },
            ctx=ctx,
        )
