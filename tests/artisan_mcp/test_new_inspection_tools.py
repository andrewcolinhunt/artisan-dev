"""MCP parity, --files-root threading, instructions, and SkillsDirectoryProvider tests."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

from fastmcp import Client

from artisan.inspection import inspect_evidence
from artisan.inspection._evidence import json_ready
from artisan.operations.curator import IngestCSV
from artisan.operations.examples import DataGenerator, MetricCalculator
from artisan.orchestration import PipelineManager, StepStatus


def test_mcp_initialize_instructions_and_skills_provider(make_app) -> None:
    async def check_enabled() -> None:
        async with Client(make_app(enable_skills=True)) as client:
            instructions = client.initialize_result.instructions
            assert instructions is not None
            assert 150 <= len(instructions) <= 1000
            assert "read-only" in instructions
            assert "artisan_inspect_metrics" in instructions
            assert "artisan_get_run_timings" in instructions
            assert "artisan_get_execution_diagnostics" in instructions

            resources = await client.list_resources()
            uris = {str(r.uri) for r in resources}
            assert "skill://pipeline-operate/SKILL.md" in uris
            assert "skill://pipeline-write/SKILL.md" in uris

    async def check_disabled() -> None:
        async with Client(make_app(enable_skills=False)) as client:
            resources = await client.list_resources()
            uris = {str(r.uri) for r in resources}
            assert not any(uri.startswith("skill://") for uri in uris)

    asyncio.run(check_enabled())
    asyncio.run(check_disabled())


def test_mcp_custom_files_root_threads_everywhere_and_is_withheld(
    tmp_path: Path, make_app
) -> None:
    delta_root = tmp_path / "delta"
    custom_files = tmp_path / "external_managed_files"
    csv_input = tmp_path / "sample.csv"
    csv_input.write_text("id,x,y,score\n1,10,20,0.9\n2,20,30,0.5\n", encoding="utf-8")

    with PipelineManager.create(
        name="custom-files-run",
        delta_root=str(delta_root),
        staging_root=str(tmp_path / "staging"),
        working_root=str(tmp_path / "working"),
        files_root=str(custom_files),
    ) as pipeline:
        ingested = pipeline.run(IngestCSV, name="ingest", inputs=[str(csv_input)])
        scored = pipeline.run(
            MetricCalculator,
            name="score",
            inputs={"dataset": ingested.output("csv")},
        )
        run_id = pipeline.config.pipeline_run_id

    assert ingested.status is StepStatus.SUCCEEDED
    assert scored.status is StepStatus.SUCCEEDED
    assert custom_files.is_dir()

    app = make_app(delta_root=delta_root, files_root=custom_files)

    async def check() -> None:
        async with Client(app) as client:
            # Capabilities must withhold BOTH delta_root and files_root.
            caps = (
                await client.call_tool("artisan_capabilities", {})
            ).structured_content
            assert caps["delta_root"] is None
            assert caps["files_root"] is None
            assert str(delta_root) not in json.dumps(caps)
            assert str(custom_files) not in json.dumps(caps)

            # Tools read cleanly using the custom files_root.
            step_res = (
                await client.call_tool(
                    "artisan_get_step_result",
                    {"pipeline_run_id": run_id, "step_name": "ingest"},
                )
            ).structured_content
            assert step_res["available_roles"] == ["csv"]
            csv_id = step_res["items"][0]["artifact_id"]

            art_content = (
                await client.call_tool(
                    "artisan_inspect_artifact",
                    {"artifact_id": csv_id, "view": "content"},
                )
            ).structured_content
            assert art_content["row_count"] == 2

            # Resources and prompts read cleanly with the custom files_root.
            runs_res = json.loads(
                (await client.read_resource("artisan://runs"))[0].text
            )
            assert any(r["pipeline_run_id"] == run_id for r in runs_res["items"])

            dot = (await client.read_resource(f"artisan://lineage/run/{run_id}"))[
                0
            ].text
            assert "digraph" in dot

            prompt = await client.get_prompt(
                "artisan/explain-run", {"pipeline_run_id": run_id}
            )
            assert run_id in prompt.messages[0].content.text

    asyncio.run(check())


def test_mcp_and_python_parity_for_five_new_capabilities(
    tmp_path: Path, make_app
) -> None:
    delta = tmp_path / "delta"
    with PipelineManager.create(
        name="parity-run",
        delta_root=str(delta),
        staging_root=str(tmp_path / "staging"),
        working_root=str(tmp_path / "working"),
    ) as pipeline:
        gen = pipeline.run(
            DataGenerator, name="generate", params={"count": 2, "seed": 5}
        )
        scored = pipeline.run(
            MetricCalculator,
            name="score",
            inputs={"dataset": gen.output("datasets")},
        )
        run_id = pipeline.config.pipeline_run_id
    assert gen.status is StepStatus.SUCCEEDED
    assert scored.status is StepStatus.SUCCEEDED

    step_res = inspect_evidence(
        "get_step_result",
        {"pipeline_run_id": run_id, "step_name": "score"},
        delta_root=str(delta),
    )
    metric_id = step_res.items[0].artifact_id
    execs = inspect_evidence(
        "get_run_timings",
        {"pipeline_run_id": run_id, "view": "executions", "step_name": "score"},
        delta_root=str(delta),
    )
    exec_id = execs.items[0].execution_run_id

    cases: list[tuple[str, dict[str, Any]]] = [
        (
            "inspect_metrics",
            {"pipeline_run_id": run_id, "step_name": "score", "view": "schema"},
        ),
        (
            "inspect_metrics",
            {
                "pipeline_run_id": run_id,
                "step_name": "score",
                "view": "values",
                "limit": 1,
            },
        ),
        ("inspect_artifact", {"artifact_id": metric_id, "view": "summary"}),
        ("inspect_artifact", {"artifact_id": metric_id, "view": "content"}),
        ("inspect_arrays", {"pipeline_run_id": run_id}),
        ("get_run_timings", {"pipeline_run_id": run_id, "view": "steps"}),
        ("get_run_timings", {"pipeline_run_id": run_id, "view": "executions"}),
        ("get_execution_diagnostics", {"execution_run_id": exec_id, "view": "summary"}),
        (
            "get_execution_diagnostics",
            {"execution_run_id": exec_id, "view": "commands"},
        ),
        (
            "get_execution_diagnostics",
            {"execution_run_id": exec_id, "view": "tool_output"},
        ),
    ]

    app = make_app(delta_root=delta)

    async def check() -> None:
        async with Client(app) as client:
            for capability, arguments in cases:
                expected = json_ready(
                    inspect_evidence(capability, arguments, delta_root=str(delta))
                )
                result = await client.call_tool("artisan_" + capability, arguments)
                assert not result.is_error, (capability, arguments)
                assert result.structured_content == expected, (capability, arguments)

    asyncio.run(check())
