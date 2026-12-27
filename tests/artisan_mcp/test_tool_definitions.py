"""The advertised tool definitions stay small enough to show to a model."""

from __future__ import annotations

import asyncio

from fastmcp import Client

from artisan.inspection._evidence import encode_json
from artisan.inspection.models import HistoryRow, PageResponse, output_schema
from artisan_mcp.server import build_mcp_app

_MAX_BYTES = 294 * 1024


def test_tool_definitions_stay_within_their_budget() -> None:
    async def definitions() -> list[dict]:
        async with Client(build_mcp_app()) as client:
            tools = await client.list_tools()
        return [tool.model_dump(mode="json", exclude_none=True) for tool in tools]

    assert len(encode_json(asyncio.run(definitions()))) < _MAX_BYTES


def test_output_schema_drops_generated_titles_and_keeps_properties() -> None:
    schema = output_schema(PageResponse[HistoryRow])

    assert "title" not in schema
    assert all("title" not in item for item in schema["$defs"].values())
    assert "HistoryRow" in schema["$defs"]
