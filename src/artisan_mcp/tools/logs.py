"""Thin named MCP adapters for shared bounded inspections."""

from __future__ import annotations

from fastmcp import Context, FastMCP
from fastmcp.tools import ToolResult

from artisan.inspection.models import (
    ExecutionDiagnosticsResult,
    LogsResponse,
    output_schema,
)
from artisan.inspection.requests import (
    DiagnosticsView,
    PageLimit,
    StepNumber,
    TailLines,
)
from artisan.visualization.outcomes import ArtifactId, Label
from artisan_mcp._boundary import inspection_tool
from artisan_mcp._common import READ_ONLY


def register(mcp: FastMCP) -> None:
    """Register individual read-only tools using the core request definitions."""

    @mcp.tool(annotations=READ_ONLY, output_schema=output_schema(LogsResponse))
    def artisan_get_step_logs(
        ctx: Context,
        pipeline_run_id: str,
        step_name: str | None = None,
        step_number: StepNumber | None = None,
        step_run_id: ArtifactId | None = None,
        tail_lines: TailLines = 200,
    ) -> ToolResult:
        """Tail the failure logs of one selected step attempt to read its error output.

        Provide at least one of step_name, step_number, or step_run_id; step_name
        alone selects the highest current position with that name. Returns up to
        tail_lines lines (capped at 1,000 lines and 256 KiB) with truncation flags.
        For succeeded-unit tool_output or worker logs, use artisan_get_execution_diagnostics.
        """
        return inspection_tool(
            "get_step_logs",
            {
                "pipeline_run_id": pipeline_run_id,
                "step_name": step_name,
                "step_number": step_number,
                "step_run_id": step_run_id,
                "tail_lines": tail_lines,
            },
            ctx=ctx,
        )

    @mcp.tool(
        annotations=READ_ONLY, output_schema=output_schema(ExecutionDiagnosticsResult)
    )
    def artisan_get_execution_diagnostics(
        ctx: Context,
        execution_run_id: Label,
        view: DiagnosticsView = "summary",
        invocation_id: Label | None = None,
        tail_lines: TailLines = 200,
        limit: PageLimit = 50,
        cursor: str | None = None,
    ) -> ToolResult:
        """Get DeliveryDiagnostics, commands, tool_output, or worker_log for one execution.

        Discover execution_run_id values (including successful units) through
        artisan_get_run_timings(view='executions') or artisan_diagnose_run. Summary
        exposes gpu_host, execution_resources, duration, and invocation headers without
        raw log bodies; use commands, tool_output, or worker_log views for bounded detail.
        """
        return inspection_tool(
            "get_execution_diagnostics",
            {
                "execution_run_id": execution_run_id,
                "view": view,
                "invocation_id": invocation_id,
                "tail_lines": tail_lines,
                "limit": limit,
                "cursor": cursor,
            },
            ctx=ctx,
        )
