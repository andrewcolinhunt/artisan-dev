"""Run resources share tool pages and actual capability continuations."""

from __future__ import annotations

import asyncio

from fastmcp import Context, FastMCP

from artisan.inspection._evidence import encode_json
from artisan.inspection.models import ListedRun, PageResponse, StatusResponse
from artisan.inspection.runs import runs_payload, status_payload
from artisan_mcp._boundary import evidence_payload, require_store_roots


def register(mcp: FastMCP) -> None:
    """Register one-shot JSON run resources without subscriptions."""

    @mcp.resource("artisan://runs", mime_type="application/json")
    async def runs_list(ctx: Context) -> str:
        """Read the default run page; continue through its returned capability call."""

        def _fetch() -> object:
            root, files_root = require_store_roots(ctx.lifespan_context)
            return runs_payload(root, files_root=files_root)

        payload = await asyncio.to_thread(
            evidence_payload,
            _fetch,
            PageResponse[ListedRun],
        )
        return encode_json(payload).decode("utf-8")

    @mcp.resource("artisan://runs/{pipeline_run_id}", mime_type="application/json")
    async def run_detail(pipeline_run_id: str, ctx: Context) -> str:
        """Read a run rollup and default step page with capability continuation."""

        def _fetch() -> object:
            root, files_root = require_store_roots(ctx.lifespan_context)
            return status_payload(root, pipeline_run_id, files_root=files_root)

        payload = await asyncio.to_thread(
            evidence_payload,
            _fetch,
            StatusResponse,
        )
        return encode_json(payload).decode("utf-8")
