"""Thin named MCP adapters for shared bounded inspections."""

from __future__ import annotations

from typing import Literal

from fastmcp import Context, FastMCP
from fastmcp.tools import ToolResult
from pydantic import JsonValue

from artisan.inspection.models import (
    DiagnosisResult,
    HistoryRow,
    ListedRun,
    PageResponse,
    RunTimingsResult,
    StatusResponse,
    output_schema,
)
from artisan.inspection.requests import (
    DiagnosisView,
    PageLimit,
    StepNumber,
    TimingsView,
)
from artisan.visualization.outcomes import ArtifactId, Label
from artisan_mcp._boundary import inspection_tool
from artisan_mcp._common import READ_ONLY


def register(mcp: FastMCP) -> None:
    """Register individual read-only tools using the core request definitions."""

    @mcp.tool(
        annotations=READ_ONLY, output_schema=output_schema(PageResponse[ListedRun])
    )
    def artisan_list_runs(
        ctx: Context, limit: PageLimit = 20, cursor: str | None = None
    ) -> ToolResult:
        """List persisted pipeline runs in deterministic recency order to select a run.

        Each bounded page contains rollups and continuation metadata. The latest
        updated step determines last_status, which is not a whole-run quality
        verdict. Equal start times use run ID order. Changing selected evidence
        invalidates the cursor; restart rather than combining different views.
        """
        return inspection_tool("list_runs", {"limit": limit, "cursor": cursor}, ctx=ctx)

    @mcp.tool(
        annotations=READ_ONLY, output_schema=output_schema(PageResponse[HistoryRow])
    )
    def artisan_query_history(
        ctx: Context,
        pipeline_run_id: str | None = None,
        run_name: str | None = None,
        operation: str | None = None,
        step_name: str | None = None,
        artifact_type: str | None = None,
        artifact_ids: list[str] | None = None,
        params: dict[str, JsonValue] | None = None,
        limit: PageLimit = 50,
        cursor: str | None = None,
    ) -> ToolResult:
        """Find which run and settings produced each accepted output of the store.

        One row per run, step, role and artifact, across every run. Filters
        combine with AND; operation takes a class name or import path, and
        params matches top-level parameters of the step itself, and a nested
        value must be complete as recorded. params, called_params (fixed
        parameters of composite and configured inner calls) and other_settings
        (versions, tools, grouping and the rest of the recorded definition) are
        JSON text; compare all three before calling two settings equal.
        produced is false for an input passed through, so select
        produced rows to find the settings that made an artifact; reused_from
        names the run that first executed it. Unfinished and failed steps add
        no rows.
        """
        return inspection_tool(
            "query_history",
            {
                "pipeline_run_id": pipeline_run_id,
                "run_name": run_name,
                "operation": operation,
                "step_name": step_name,
                "artifact_type": artifact_type,
                "artifact_ids": artifact_ids,
                "params": params,
                "limit": limit,
                "cursor": cursor,
            },
            ctx=ctx,
        )

    @mcp.tool(annotations=READ_ONLY, output_schema=output_schema(StatusResponse))
    def artisan_get_run_status(
        ctx: Context,
        pipeline_run_id: str,
        limit: PageLimit = 50,
        cursor: str | None = None,
    ) -> ToolResult:
        """Get the run rollup and a page of current per-step lifecycle statuses.

        Pending and running attempts remain visible, including durable unit
        counts, live elapsed time, cancellation_status, ownership_resolved, and
        bounded best-effort active_progress heartbeats from local diagnostics.
        An unknown run has an empty steps page. last_status is the latest
        updated step, not overall success. This tool reads only local store and
        diagnostic files and never queries remote cloud providers; failed or
        unknown status does not prove remote work stopped. Use diagnosis to
        inspect failures.
        """
        return inspection_tool(
            "get_run_status",
            {"pipeline_run_id": pipeline_run_id, "limit": limit, "cursor": cursor},
            ctx=ctx,
        )

    @mcp.tool(annotations=READ_ONLY, output_schema=output_schema(DiagnosisResult))
    def artisan_diagnose_run(
        ctx: Context,
        pipeline_run_id: str,
        view: DiagnosisView = "summary",
        detail: Literal["full", "identity"] = "full",
        limit: PageLimit = 50,
        cursor: str | None = None,
    ) -> ToolResult:
        """Diagnose a run's failures with explicit counts and graph coverage.

        Summary returns advisory actions and coverage, not hidden samples. Page
        failures, similar_runs or upstream_edges for evidence; identity failure
        detail omits large diagnostics. Each failure row has a scope: execution,
        unit (units without an execution record, listed in units) or step. Only
        execution rows have an execution_run_id. Recent-run windows and seed/depth limits
        remain separate from page exhaustion. Empty failures do not prove cleanup.
        """
        return inspection_tool(
            "diagnose_run",
            {
                "pipeline_run_id": pipeline_run_id,
                "view": view,
                "detail": detail,
                "limit": limit,
                "cursor": cursor,
            },
            ctx=ctx,
        )

    @mcp.tool(annotations=READ_ONLY, output_schema=output_schema(RunTimingsResult))
    def artisan_get_run_timings(
        ctx: Context,
        pipeline_run_id: Label,
        view: TimingsView = "steps",
        step_name: Label | None = None,
        step_number: StepNumber | None = None,
        step_run_id: ArtifactId | None = None,
        limit: PageLimit = 50,
        cursor: str | None = None,
    ) -> ToolResult:
        """Report step timings, execution phase stats, or outer execution membership.

        Use view='steps' for per-step durations and phase timings, view='execution_stats'
        for fresh-execution mean/std/min/max phase breakdowns, and view='executions' to
        discover outer execution_run_id values (including successful units), cache hits,
        and gpu_host or execution_resources summaries before calling diagnostics.
        """
        return inspection_tool(
            "get_run_timings",
            {
                "pipeline_run_id": pipeline_run_id,
                "view": view,
                "step_name": step_name,
                "step_number": step_number,
                "step_run_id": step_run_id,
                "limit": limit,
                "cursor": cursor,
            },
            ctx=ctx,
        )
