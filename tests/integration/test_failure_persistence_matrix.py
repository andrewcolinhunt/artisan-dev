"""Closed phase failures retain public failure metadata and immutable owned logs.

The real admitted worker/controller runs with explicit synthetic in-process
software. Installed transport and process-death ownership have separate gates;
unobserved crashes are never promoted into invented scientific executions.
"""

from __future__ import annotations

import os
import signal
import time
from pathlib import Path

import polars as pl
import pytest
from fixtures.pipeline_store import pipeline_store

pytestmark = pytest.mark.integration

from fixtures import failure_ops

from artisan.operations.curator import IngestCSV, Merge
from artisan.operations.examples import DataGenerator, DataTransformer, Wait
from artisan.orchestration import PipelineManager
from artisan.schemas.enums import FailurePolicy
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.storage.core.artifact_store import ArtifactStore
from artisan.visualization.inspect import (
    diagnose_run,
    inspect_failures,
    inspect_pipeline,
)

from .conftest import (
    FailingTransformer,
    create_native_pipeline,
    get_execution_outputs,
    get_failed_executions,
    get_successful_executions,
)


def _pipeline(pipeline_env: dict[str, str], policy: FailurePolicy) -> PipelineManager:
    return create_native_pipeline(
        name="fp_matrix",
        delta_root=pipeline_env["delta_root"],
        staging_root=pipeline_env["staging_root"],
        working_root=pipeline_env["working_root"],
        failure_policy=policy,
    )


def _worker_pipeline(pipeline_env: dict[str, str]) -> PipelineManager:
    """Create a pipeline whose units run in separate worker processes."""
    return PipelineManager.create(
        name="fp_worker",
        delta_root=pipeline_env["delta_root"],
        staging_root=pipeline_env["staging_root"],
        working_root=pipeline_env["working_root"],
    )


def _wait_for_worker(pipeline_env: dict[str, str]) -> int:
    """Return the process ID of this pipeline's packed worker once it starts."""
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        for process in Path("/proc").glob("[0-9]*"):
            try:
                command = (process / "cmdline").read_bytes().decode()
            except OSError:
                continue
            if "local_packing" in command and pipeline_env["working_root"] in command:
                return int(process.name)
        time.sleep(0.02)
    msg = "Packed local worker did not start"
    raise TimeoutError(msg)


def _failure_log(pipeline_env: dict[str, str], row: dict) -> Path:
    """Resolve the on-disk failure log for one ``inspect_failures`` row."""
    runs_dir = Path(pipeline_env["delta_root"]).parent
    return runs_dir / "logs" / "failures" / row["log"]


def _assert_short_error(pipeline_env: dict[str, str], step: int) -> None:
    """Assert the pipeline overview gives a bounded, single-line reason."""
    overview = inspect_pipeline(pipeline_env["delta_root"])
    error = overview.row(by_predicate=pl.col("step") == step, named=True)["error"]
    assert error
    assert len(error) <= 200
    assert "\n" not in error
    assert "Traceback" not in error


def _assert_one_failure(
    pipeline_env: dict[str, str],
    *,
    operation: str,
    step: int,
    code_populated: bool,
) -> dict:
    """Assert the run reports one failure, of one execution, with a log."""
    rows = inspect_failures(pipeline_env["delta_root"]).to_dicts()
    assert len(rows) == 1, f"expected 1 failure row for {operation}, got {rows}"
    row = rows[0]
    assert (row["operation"], row["step"]) == (operation, step)
    assert row["scope"] == "execution"
    assert row["units"] is None
    if code_populated:
        assert row["code"] is not None, f"expected populated envelope: {row}"
    else:
        assert row["code"] is None, f"expected null envelope: {row}"
    assert row["error"]
    _assert_short_error(pipeline_env, step)
    log_path = _failure_log(pipeline_env, row)
    assert log_path.exists(), f"missing failure log at {log_path}"
    return row


@pytest.mark.parametrize(
    ("op", "code_populated"),
    [
        (failure_ops.FailPreprocess, False),
        (failure_ops.FailExecute, False),
        (failure_ops.FailExecuteArtisan, True),
        (failure_ops.FailPostprocessRaise, False),
        (failure_ops.FailPostprocessReturn, False),
    ],
    ids=[
        "preprocess",
        "execute-valueerror",
        "execute-artisanerror",
        "postprocess-raise",
        "postprocess-return-false",
    ],
)
def test_creator_continue_records_failure(
    pipeline_env: dict[str, str], op, code_populated: bool
) -> None:
    """CONTINUE creator failure: one readable row + log, correct envelope."""
    pipeline = _pipeline(pipeline_env, FailurePolicy.CONTINUE)
    step = pipeline.run(op)
    assert step.status is StepStatus.FAILED
    pipeline.finalize()

    _assert_one_failure(
        pipeline_env, operation=op.name, step=0, code_populated=code_populated
    )


def test_creator_fail_fast_commits_failure_row(pipeline_env: dict[str, str]) -> None:
    """FAIL_FAST publishes a readable failure row before returning."""
    pipeline = _pipeline(pipeline_env, FailurePolicy.FAIL_FAST)
    step = pipeline.run(failure_ops.FailExecute)
    assert step.status is StepStatus.FAILED
    pipeline.finalize()

    _assert_one_failure(
        pipeline_env,
        operation=failure_ops.FailExecute.name,
        step=0,
        code_populated=False,
    )


@pytest.mark.parametrize(
    "policy",
    [FailurePolicy.CONTINUE, FailurePolicy.FAIL_FAST],
    ids=["continue", "fail_fast"],
)
def test_creator_partial_keeps_sibling_success(
    pipeline_env: dict[str, str], policy: FailurePolicy
) -> None:
    """A completed sibling stays selected when the next unit fails."""
    delta_root = pipeline_env["delta_root"]
    pipeline = _pipeline(pipeline_env, policy)

    gen = pipeline.run(DataGenerator, params={"count": 2, "seed": 42})
    assert gen.status == StepStatus.SUCCEEDED
    store = ArtifactStore(delta_root)
    sources = [
        store.get_artifact(artifact_id)
        for artifact_id in get_execution_outputs(delta_root, 0, "datasets")
    ]
    assert all(source is not None for source in sources)
    ordered_ids = [
        source.artifact_id
        for source in sorted(sources, key=lambda source: source.original_name)
    ]
    step1 = pipeline.run(
        FailingTransformer,
        inputs={"dataset": ordered_ids},
        params={"fail_on_index": 1},
        batch_strategy={"max_workers": 1, "units_per_worker": 1},
    )
    expected = (
        StepStatus.PARTIAL if policy is FailurePolicy.CONTINUE else StepStatus.FAILED
    )
    assert step1.status is expected
    pipeline.finalize()

    _assert_one_failure(
        pipeline_env,
        operation="failing_transformer",
        step=1,
        code_populated=False,
    )
    assert get_successful_executions(delta_root, 1) == 1
    assert get_failed_executions(delta_root, 1) == 1


def test_fail_fast_reports_the_failure_and_the_units_it_stopped(
    pipeline_env: dict[str, str],
) -> None:
    pipeline = _pipeline(pipeline_env, FailurePolicy.FAIL_FAST)
    gen = pipeline.run(DataGenerator, params={"count": 5, "seed": 42})
    step = pipeline.run(
        FailingTransformer,
        inputs={"dataset": gen.output("datasets")},
        params={"fail_on_all": True},
        batch_strategy={"max_workers": 1, "units_per_worker": 1},
    )
    assert step.status is StepStatus.FAILED
    pipeline.finalize()

    rows = inspect_failures(pipeline_env["delta_root"]).to_dicts()
    failed = [row for row in rows if row["scope"] == "execution"]
    (stopped,) = [row for row in rows if row["scope"] != "execution"]
    assert failed
    assert stopped["scope"] == "unit"
    assert stopped["error"] == "Assignment was not dispatched after execution stopped"
    first, _, last = stopped["units"].partition("-")
    assert len(failed) + int(last or first) - int(first) + 1 == 5
    _assert_short_error(pipeline_env, 1)


def test_inputs_rejected_before_units_run_report_the_step(
    pipeline_env: dict[str, str],
) -> None:
    pipeline = _pipeline(pipeline_env, FailurePolicy.CONTINUE)
    raw = pipeline.run(IngestCSV, inputs=["/nonexistent/values.csv"])
    registered = pipeline.run(DataTransformer, inputs={"dataset": ["f" * 32]})
    assert raw.status is registered.status is StepStatus.FAILED
    pipeline.finalize()

    rows = inspect_failures(pipeline_env["delta_root"]).to_dicts()
    assert [(r["step"], r["operation"], r["scope"], r["error"]) for r in rows] == [
        (0, "ingest_csv", "step", raw.error),
        (1, "data_transformer", "step", registered.error),
    ]
    assert "values.csv" in rows[0]["error"]
    _assert_short_error(pipeline_env, 0)
    _assert_short_error(pipeline_env, 1)


@pytest.mark.skipif(not Path("/proc").is_dir(), reason="finds the worker in /proc")
def test_crashed_worker_reports_its_units(
    pipeline_env: dict[str, str],
) -> None:
    with _worker_pipeline(pipeline_env) as pipeline:
        gen = pipeline.run(DataGenerator, params={"count": 4, "seed": 1})
        future = pipeline.submit(
            DataTransformer,
            inputs={"dataset": gen.output("datasets")},
            batch_strategy={"max_workers": 1, "units_per_worker": 4},
        )
        os.kill(_wait_for_worker(pipeline_env), signal.SIGKILL)
        assert future.result().status is StepStatus.FAILED

    (row,) = inspect_failures(pipeline_env["delta_root"]).to_dicts()
    assert (row["step"], row["scope"], row["units"]) == (1, "unit", "0-3")
    assert row["error"] == "Packed local worker exited before completing its units"
    assert row["execution_run_id"] is None
    _assert_short_error(pipeline_env, 1)
    diagnosis = diagnose_run(
        pipeline_env["delta_root"], pipeline.config.pipeline_run_id
    )
    assert diagnosis.failed_steps == [row]
    assert diagnosis.upstream_edges == []


@pytest.mark.skipif(not Path("/proc").is_dir(), reason="finds the worker in /proc")
def test_cancelled_steps_report_the_reasons_that_were_stored(
    pipeline_env: dict[str, str],
) -> None:
    with _worker_pipeline(pipeline_env) as pipeline:
        running = pipeline.submit(Wait, params={"duration": 60.0})
        _wait_for_worker(pipeline_env)
        curator = pipeline.submit(Merge, inputs={"a": running.output("output")})
        creator = pipeline.submit(
            DataTransformer, inputs={"dataset": curator.output("merged")}
        )
        pipeline.cancel()
        for future in (running, curator, creator):
            assert future.result().status is StepStatus.CANCELLED

    rows = inspect_failures(pipeline_env["delta_root"]).to_dicts()
    assert [(row["step"], row["scope"], row["units"]) for row in rows] == [
        (0, "unit", "0"),
        (1, "step", None),
        (2, "step", None),
    ]
    assert all(row["error"] for row in rows)
    assert rows[2]["error"] == "Step cancelled before its units were admitted"
    for step in range(3):
        _assert_short_error(pipeline_env, step)


def test_unqualified_command_exit_does_not_claim_scientific_failure(
    pipeline_env: dict[str, str],
) -> None:
    """A command without the prepared exit witness remains infrastructure evidence."""
    from artisan.orchestration.engine.retained_execution_query import (
        read_retained_execution_membership,
    )
    from artisan.schemas.execution.worker_ownership import OwnershipState

    with _pipeline(pipeline_env, FailurePolicy.CONTINUE) as pipeline:
        future = pipeline.submit(failure_ops.FailCommand)
        result = future.result()
    assert result.status is StepStatus.FAILED
    assert "Command failed with exit code 1" in (result.error or "")
    assert pipeline.ownership_state() is OwnershipState.CLOSED
    assert (
        read_retained_execution_membership(
            pipeline_store(pipeline), pipeline_run_id=pipeline.config.pipeline_run_id
        )
        == ()
    )
    (failure,) = inspect_failures(pipeline_env["delta_root"]).to_dicts()
    assert (failure["scope"], failure["units"]) == ("unit", "0")
    assert failure["execution_run_id"] is None
    assert "Command failed with exit code 1" in failure["error"]
    _assert_short_error(pipeline_env, 0)
    (attempt,) = future.dispatched_attempts()
    decision = pipeline_store(pipeline).journal.state(attempt.assignment)
    assert decision is not None
    assert decision.cancelled
    assert decision.winner is None


@pytest.mark.parametrize(
    ("op", "code_populated"),
    [
        (failure_ops.FailCuratorRaise, False),
        (failure_ops.FailCuratorArtisan, True),
        (failure_ops.FailCuratorReturn, False),
    ],
    ids=["body-raise", "body-artisanerror", "body-return-false"],
)
def test_curator_continue_records_failure(
    pipeline_env: dict[str, str], op, code_populated: bool
) -> None:
    """CONTINUE curator failure: one readable row + log, correct envelope."""
    pipeline = _pipeline(pipeline_env, FailurePolicy.CONTINUE)
    gen = pipeline.run(DataGenerator, params={"count": 2, "seed": 5})
    step1 = pipeline.run(op, inputs={"passthrough": gen.output("datasets")})
    assert step1.status is StepStatus.FAILED
    pipeline.finalize()

    _assert_one_failure(
        pipeline_env, operation=op.name, step=1, code_populated=code_populated
    )


def test_curator_fail_fast_commits_failure_row(pipeline_env: dict[str, str]) -> None:
    """FAIL_FAST publishes a readable curator failure row."""
    pipeline = _pipeline(pipeline_env, FailurePolicy.FAIL_FAST)
    gen = pipeline.run(DataGenerator, params={"count": 2, "seed": 5})
    step1 = pipeline.run(
        failure_ops.FailCuratorRaise,
        inputs={"passthrough": gen.output("datasets")},
    )
    assert step1.status is StepStatus.FAILED
    pipeline.finalize()

    _assert_one_failure(
        pipeline_env,
        operation=failure_ops.FailCuratorRaise.name,
        step=1,
        code_populated=False,
    )


@pytest.mark.parametrize(
    "policy",
    [FailurePolicy.CONTINUE, FailurePolicy.FAIL_FAST],
    ids=["continue", "fail_fast"],
)
def test_composite_internal_failure_recorded(
    pipeline_env: dict[str, str], policy: FailurePolicy
) -> None:
    """A failing internal composite step records a readable failure row."""
    pipeline = _pipeline(pipeline_env, policy)
    result = pipeline.submit(failure_ops.FailingComposite)
    assert result.result().status == StepStatus.FAILED
    pipeline.finalize()

    _assert_one_failure(
        pipeline_env,
        operation=failure_ops.FailingComposite.name,
        step=0,
        code_populated=False,
    )


def test_display_links_the_selected_scientific_failure(
    pipeline_env: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    import logging

    logger = logging.getLogger("artisan")
    monkeypatch.setattr(logger, "handlers", [])
    monkeypatch.setattr(logger, "propagate", False)
    monkeypatch.setattr(logger, "level", logging.NOTSET)
    with create_native_pipeline(
        name="display",
        delta_root=pipeline_env["delta_root"],
        staging_root=pipeline_env["staging_root"],
        working_root=pipeline_env["working_root"],
    ) as pipeline:
        failed = pipeline.run(failure_ops.FailExecute)
    assert failed.status == StepStatus.FAILED, failed.error
    report = capsys.readouterr().err
    log = report.partition("First failure log: ")[2].splitlines()[0]
    assert pipeline_store(pipeline).fs.exists(log)
    assert "boom in execute" in pipeline_store(pipeline).fs.cat(log).decode()
