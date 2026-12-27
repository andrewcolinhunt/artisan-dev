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


def test_query_history_tool_returns_one_row_per_accepted_output(
    make_app, invoke, seeded_run
) -> None:
    result = invoke(
        make_app(delta_root=seeded_run.delta_root),
        "artisan_query_history",
        {"pipeline_run_id": seeded_run.run_id, "limit": 100},
    )

    rows = result["items"]
    assert rows
    assert {row["pipeline_run_id"] for row in rows} == {seeded_run.run_id}
    assert all(row["params"] and row["produced"] for row in rows)
