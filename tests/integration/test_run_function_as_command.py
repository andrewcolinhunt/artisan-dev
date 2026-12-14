"""End-to-end pipeline test for run_function_as_command ops.

CsvHead's Python body runs as a framework-generated subprocess
(``artisan op run``) — the pipeline results must be indistinguishable
from an in-process function op: outputs committed, per-artifact
dispatch fanned out, lineage tied to each source artifact.
"""

from __future__ import annotations

import polars as pl
import pytest
from fixtures.pipeline_store import pipeline_store

pytestmark = pytest.mark.integration

from artisan.operations.examples import CsvHead, DataGenerator

from .conftest import (
    count_artifacts_by_step,
    count_executions_by_step,
    create_native_pipeline,
    load_artifact_edges,
    read_table,
)


def test_flag_op_runs_as_subprocess_in_pipeline(pipeline_env: dict[str, str]):
    """Flag-flip is a non-event for results: the subprocess-executed body
    produces committed artifacts with correct content and lineage."""
    delta_root = pipeline_env["delta_root"]

    pipeline = create_native_pipeline(
        name="test_run_function_as_command",
        delta_root=delta_root,
        staging_root=pipeline_env["staging_root"],
        working_root=pipeline_env["working_root"],
    )

    step0 = pipeline.run(
        definition=DataGenerator,
        params={"count": 2, "rows_per_file": 10, "seed": 42},
    )
    pipeline.run(
        definition=CsvHead,
        inputs={"dataset": step0.output("datasets")},
        params={"rows": 3},
    )
    result = pipeline.finalize()

    assert result["overall_success"], "Pipeline should complete successfully"
    assert count_artifacts_by_step(delta_root, 0) == 2
    assert count_artifacts_by_step(delta_root, 1) == 2, "one head per input"
    assert count_executions_by_step(delta_root, 1) == 2

    data = read_table(delta_root, "artifacts/csvs")
    heads = data.filter(pl.col("origin_step_number") == 1)
    assert heads.height == 2
    for name, content in zip(
        heads["original_name"].to_list(), heads["content"].to_list(), strict=True
    ):
        assert name.endswith("_head")
        lines = bytes(content).decode().strip().splitlines()
        assert len(lines) == 4, "header + 3 data rows"

    head_ids = set(heads["artifact_id"].to_list())
    source_ids = set(
        data.filter(pl.col("origin_step_number") == 0)["artifact_id"].to_list()
    )
    edges = load_artifact_edges(delta_root, head_ids)
    assert set(edges["target_artifact_id"].to_list()) == head_ids
    assert set(edges["source_artifact_id"].to_list()) == source_ids

    from artisan.execution.recording.delivery_diagnostics import (
        read_delivery_diagnostics,
    )
    from artisan.orchestration.engine.retained_execution_query import (
        read_retained_execution_membership,
    )
    from artisan.storage.core.execution_source import ScientificExecutionSource

    selected = [
        member.source
        for member in read_retained_execution_membership(
            pipeline_store(pipeline), pipeline_run_id=pipeline.config.pipeline_run_id
        )
        if member.state.step_number == 1
    ]
    assert len(selected) == 2
    for source in selected:
        assert isinstance(source, ScientificExecutionSource)
        receipt = source.plan.receipt
        observed = read_delivery_diagnostics(
            receipt.delivery,
            delta_root=pipeline.config.delta_root,
            fs=pipeline.config.storage.filesystem(),
            expected_seal_digest=receipt.seal_digest,
        )
        assert observed is not None
        assert observed.cleanup == "closed"
        assert len(observed.invocations) == 1
        invocation = observed.invocations[0]
        assert invocation.succeeded
        assert "csv_head: wrote" in (invocation.tool_output or "")
        assert len(invocation.command_recording.commands) == 1
        assert invocation.command_recording.commands[0].outcome == "succeeded"


class _StderrCsvHead(CsvHead):
    """Subclass of CsvHead that emits diagnostic progress to stderr."""

    name = "csv_head_stderr"

    def execute_function(self, inputs):
        import sys

        super().execute_function(inputs)
        sys.stderr.write("csv_head_stderr: completed stderr trace\n")
        sys.stderr.flush()


def test_flag_op_stderr_captured_in_delivery_diagnostics(
    pipeline_env: dict[str, str], monkeypatch: pytest.MonkeyPatch
):
    """Exit-0 stderr from a run_function_as_command op lands in tool_output."""
    import os
    from pathlib import Path

    from artisan.execution.recording.delivery_diagnostics import (
        read_delivery_diagnostics,
    )
    from artisan.orchestration.engine.retained_execution_query import (
        read_retained_execution_membership,
    )
    from artisan.storage.core.execution_source import ScientificExecutionSource

    monkeypatch.setenv(
        "PYTHONPATH",
        os.pathsep.join(
            filter(
                None,
                [str(Path(__file__).parents[1]), os.environ.get("PYTHONPATH", "")],
            )
        ),
    )
    pipeline = create_native_pipeline(
        name="test_run_function_as_command_stderr",
        delta_root=pipeline_env["delta_root"],
        staging_root=pipeline_env["staging_root"],
        working_root=pipeline_env["working_root"],
    )
    step0 = pipeline.run(
        definition=DataGenerator,
        params={"count": 1, "rows_per_file": 5, "seed": 7},
    )
    pipeline.run(
        definition=_StderrCsvHead,
        inputs={"dataset": step0.output("datasets")},
        params={"rows": 2},
    )
    result = pipeline.finalize()
    assert result["overall_success"]

    selected = [
        member.source
        for member in read_retained_execution_membership(
            pipeline_store(pipeline), pipeline_run_id=pipeline.config.pipeline_run_id
        )
        if member.state.step_number == 1
    ]
    assert len(selected) == 1
    source = selected[0]
    assert isinstance(source, ScientificExecutionSource)
    receipt = source.plan.receipt
    observed = read_delivery_diagnostics(
        receipt.delivery,
        delta_root=pipeline.config.delta_root,
        fs=pipeline.config.storage.filesystem(),
        expected_seal_digest=receipt.seal_digest,
    )
    assert observed is not None
    assert observed.cleanup == "closed"
    assert len(observed.invocations) == 1
    tool_output = observed.invocations[0].tool_output or ""
    assert "csv_head: wrote" in tool_output
    assert "csv_head_stderr: completed stderr trace" in tool_output
