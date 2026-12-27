"""One process writes to a store at a time, and its managers share that access."""

from __future__ import annotations

import gc
import json
import signal
import threading
import time
from collections.abc import Callable
from contextlib import suppress
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from fixtures.competing_writer import competing_writer, is_locked
from fixtures.interrupted_pipeline import (
    interrupt_pipeline,
    open_pipeline,
    submit_group,
    submit_source,
)
from fsspec.implementations.local import LocalFileSystem

from artisan import cli
from artisan.errors import (
    PersistenceIntegrityError,
    StoreIntegrityError,
    StoreInUseError,
)
from artisan.operations.examples import Wait
from artisan.orchestration import (
    PipelineManager,
    StepStatus,
    list_runs,
    replay_execution,
)
from artisan.schemas.orchestration.step_lifecycle import CancellationStatus
from artisan.storage.core.assignment_schema import ASSIGNMENT_DECISIONS_PATH
from artisan.storage.io.repair import (
    AbandonStepResult,
    RepairReport,
    abandon_unfinished_step,
    repair_store,
)
from artisan.storage.io.retained_commit import RetainedCommitter

pytestmark = pytest.mark.integration


def _duplicate_artifacts(root: Path) -> list[str]:
    return [
        table
        for table in ("artifacts/csvs", "artifacts/index", "artifacts/metrics")
        if pl.read_delta(f"{root}/delta/{table}")["artifact_id"].is_duplicated().any()
    ]


def _repair(root: Path, *, apply: bool = True) -> RepairReport:
    return repair_store(
        delta_root=str(root / "delta"),
        staging_root=str(root / "staging"),
        fs=LocalFileSystem(),
        apply=apply,
    )


def _abandon(
    root: Path, step_run_id: str, *, take_over: bool = False
) -> AbandonStepResult:
    return abandon_unfinished_step(
        str(root / "delta"),
        step_run_id=step_run_id,
        staging_root=str(root / "staging"),
        confirmed_terminated=True,
        reason="controller was killed",
        take_over=take_over,
    )


def _resume(root: Path, run_id: str | None = None) -> PipelineManager:
    return PipelineManager.resume(
        str(root / "delta"),
        str(root / "staging"),
        pipeline_run_id=run_id,
        working_root=str(root / "working"),
        display=False,
    )


def _only_step(root: Path) -> str:
    return pl.read_delta(str(root / "delta/orchestration/steps"))["step_run_id"][0]


def _group_step(root: Path) -> str:
    steps = pl.read_delta(str(root / "delta/orchestration/steps"))
    return steps.filter(pl.col("step_name") == "group")["step_run_id"][0]


def _winners(root: Path, step_run_id: str) -> int:
    decisions = pl.read_delta(f"{root}/delta/{ASSIGNMENT_DECISIONS_PATH}")
    return decisions.filter(
        (pl.col("action") == "claim") & (pl.col("step_run_id") == step_run_id)
    ).height


def test_repair_is_refused_while_another_run_writes(tmp_path: Path) -> None:
    interrupt_pipeline(tmp_path, "generate", None, "planned")
    with competing_writer(tmp_path, "commit") as (process, _):
        with pytest.raises(StoreInUseError):
            _repair(tmp_path)
        process.communicate("\n", timeout=60)

    assert process.returncode == 0
    assert not _repair(tmp_path).blocking
    assert _duplicate_artifacts(tmp_path) == []


def test_every_writer_is_refused_and_readers_continue(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    with competing_writer(tmp_path, "worker") as (_, held):
        step_run_id = _only_step(tmp_path)
        attempts: list[Callable[[], object]] = [
            lambda: open_pipeline(tmp_path, "second"),
            lambda: _resume(tmp_path),
            lambda: _repair(tmp_path),
            lambda: _abandon(tmp_path, step_run_id),
            lambda: replay_execution(
                "0" * 32, delta_root=str(tmp_path / "delta"), operation=Wait
            ),
        ]
        for attempt in attempts:
            with pytest.raises(StoreInUseError) as refused:
                attempt()
            assert f"run '{held['run_id']}'" in str(refused.value)
            assert f"process {held['pid']}" in str(refused.value)

        roots = [f"--{name}-root={tmp_path / name}" for name in ("delta", "staging")]
        assert cli.main(["store", "repair", "--apply", "--json", *roots]) == 1
        assert json.loads(capsys.readouterr().out)["code"] == "store_in_use"

        runs = list_runs(str(tmp_path / "delta"))
        assert runs["pipeline_run_id"].to_list() == [held["run_id"]]
        assert not _repair(tmp_path, apply=False).blocking


def test_killed_controller_with_a_running_worker_frees_the_store(
    tmp_path: Path,
) -> None:
    with competing_writer(tmp_path, "worker") as (process, held):
        process.send_signal(signal.SIGKILL)
        process.wait()
        _abandon(tmp_path, _only_step(tmp_path))
        with _resume(tmp_path, held["run_id"]) as pipeline:
            assert submit_source(pipeline, "generate", tmp_path).result().status is (
                StepStatus.SUCCEEDED
            )


def test_take_over_abandons_the_step_of_a_controller_that_hangs(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    with competing_writer(tmp_path, "worker") as (process, held):
        process.send_signal(signal.SIGSTOP)
        command = [
            *("store", "abandon-step", "--confirm-terminated", "--json"),
            *("--reason", "controller hangs", "--step-run-id", _only_step(tmp_path)),
            *(f"--{name}-root={tmp_path / name}" for name in ("delta", "staging")),
        ]
        assert cli.main(command) == 1
        assert json.loads(capsys.readouterr().out)["code"] == "store_in_use"
        assert cli.main([*command, "--take-over"]) == 0
        assert json.loads(capsys.readouterr().out)["fenced_units"] == 1
        with pytest.raises(StoreInUseError):
            _resume(tmp_path, held["run_id"])
        process.kill()
        process.wait()
        _resume(tmp_path, held["run_id"]).close()


@pytest.mark.parametrize("source", ["generate", "ingest"])
def test_controller_that_continues_after_take_over_cannot_change_its_step(
    tmp_path: Path, source: str
) -> None:
    (tmp_path / "source.csv").write_text("value\n1\n2\n")
    with competing_writer(tmp_path, f"step row of {source}") as (process, _held):
        abandoned = _abandon(tmp_path, _only_step(tmp_path), take_over=True)
        output, _ = process.communicate("continue\n", timeout=60)
        assert json.loads(output.splitlines()[-1]) == {
            "status": "failed",
            "error": "Abandoned by operator: controller was killed",
        }
        assert process.returncode == 0

    assert abandoned.new_status is StepStatus.FAILED
    assert list_runs(str(tmp_path / "delta"))["last_status"].to_list() == ["failed"]
    assert not _repair(tmp_path).blocking
    with open_pipeline(tmp_path, "next") as following:
        result = submit_source(following, source, tmp_path).result()
    assert result.status is StepStatus.SUCCEEDED


def test_controller_that_continues_after_take_over_cannot_commit_a_group(
    tmp_path: Path,
) -> None:
    with competing_writer(tmp_path, "before group claim") as (process, _held):
        step_run_id = _group_step(tmp_path)
        assert _abandon(tmp_path, step_run_id, take_over=True).fenced_units == 2
        output, _ = process.communicate("continue\n", timeout=60)
    assert json.loads(output.splitlines()[-1]) == {
        "status": "failed",
        "error": "Abandoned by operator: controller was killed",
    }
    assert _winners(tmp_path, step_run_id) == 0
    assert not _repair(tmp_path).blocking


def test_resume_accepts_every_unit_of_a_killed_group_commit(tmp_path: Path) -> None:
    with competing_writer(tmp_path, "after group claim") as (process, held):
        process.kill()
        process.wait()
    step_run_id = _group_step(tmp_path)
    with pytest.raises(PersistenceIntegrityError, match="Resolve unfinished"):
        _resume(tmp_path, held["run_id"])
    assert pl.read_delta(f"{tmp_path}/delta/orchestration/logical_commits")[
        "state"
    ].unique().to_list() == ["complete"]
    assert _abandon(tmp_path, step_run_id).preserved_units == 2
    _resume(tmp_path, held["run_id"]).close()
    assert _winners(tmp_path, step_run_id) == 2
    assert not _repair(tmp_path).blocking


def test_pipeline_cancel_during_a_group_commit_keeps_its_units(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    committing, release = threading.Event(), threading.Event()
    with open_pipeline(tmp_path, "cancelled") as pipeline:
        source = submit_source(pipeline, "generate", tmp_path)
        assert source.result().status is StepStatus.SUCCEEDED

        def checkpoint(reached: str, _receipt: Any, _table_path: str | None) -> None:
            if reached == "planned" and not committing.is_set():
                committing.set()
                assert release.wait(30)

        monkeypatch.setattr(RetainedCommitter, "_checkpoint", staticmethod(checkpoint))
        step = submit_group(pipeline, source)
        assert committing.wait(30)
        cancel = threading.Thread(target=pipeline.cancel)
        cancel.start()
        release.set()
        cancel.join(30)
        result = step.result()
    assert not cancel.is_alive()
    assert result.status is StepStatus.CANCELLED
    assert result.cancellation_status is CancellationStatus.CONFIRMED
    assert _winners(tmp_path, result.step_run_id) == 2
    assert not _repair(tmp_path).blocking


def test_take_over_during_a_commit_asks_to_stop_the_controller_and_repair(
    tmp_path: Path,
) -> None:
    with competing_writer(tmp_path, "commit") as (process, _held):
        step_run_id = _only_step(tmp_path)
        with pytest.raises(
            StoreIntegrityError,
            match=r"controller has stopped, then run `artisan store repair --apply`",
        ):
            _abandon(tmp_path, step_run_id, take_over=True)
        process.kill()
        process.wait()
        _repair(tmp_path)
        assert _abandon(tmp_path, step_run_id).preserved_units == 1


@pytest.mark.parametrize("error", [RuntimeError, KeyboardInterrupt])
def test_pipeline_that_stops_early_releases_the_store(
    tmp_path: Path, error: type[BaseException]
) -> None:
    with pytest.raises(error), open_pipeline(tmp_path, "stopped") as pipeline:
        step = pipeline.submit(Wait, params={"duration": 600})
        while not step.dispatched_attempts():
            time.sleep(0.05)
        assert is_locked(tmp_path)
        raise error
    assert not is_locked(tmp_path)
    acknowledgement = pipeline.cancel_unit(step.dispatched_attempts()[0])
    assert acknowledgement.message == "This pipeline is closed"


def test_pipeline_that_is_never_closed_releases_the_store_when_collected(
    tmp_path: Path,
) -> None:
    pipeline = open_pipeline(tmp_path, "unclosed")
    result = submit_source(pipeline, "generate", tmp_path).result()
    with open_pipeline(tmp_path, "next") as following:
        following_result = submit_source(following, "generate", tmp_path).result()
    assert is_locked(tmp_path)

    del pipeline
    gc.collect()
    assert not is_locked(tmp_path)
    assert result.status is following_result.status is StepStatus.SUCCEEDED


def test_resume_that_fails_releases_the_store(tmp_path: Path) -> None:
    open_pipeline(tmp_path, "empty").close()
    with pytest.raises(ValueError, match="No step attempts") as failure:
        _resume(tmp_path)
    assert failure.traceback
    assert not is_locked(tmp_path)


def test_managers_in_one_process_commit_equal_content_at_the_same_time(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    together = threading.Barrier(2)

    def checkpoint(reached: str, _receipt: Any, _table_path: str | None) -> None:
        if reached == "planned":
            with suppress(threading.BrokenBarrierError):
                together.wait(timeout=2)

    monkeypatch.setattr(RetainedCommitter, "_checkpoint", staticmethod(checkpoint))
    with (
        open_pipeline(tmp_path, "first") as first,
        open_pipeline(tmp_path, "second") as second,
    ):
        steps = [submit_source(item, "generate", tmp_path) for item in (first, second)]
        statuses = [step.result().status for step in steps]

    assert _duplicate_artifacts(tmp_path) == []
    assert statuses == [StepStatus.SUCCEEDED, StepStatus.SUCCEEDED]
