"""A local worker that dies or runs too long costs only the unit it was running."""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from fixtures.installed_application import install_application

from artisan.visualization.inspect import (
    inspect_failures,
    inspect_pipeline,
)

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(not Path("/proc").is_dir(), reason="inspects processes"),
]

SECRET = "synthetic-private-token-0001"
PROLOGUE = """
import os, signal, time
from artisan.operations.examples import DataTransformer
from artisan.schemas.enums import FailurePolicy
from artisan.utils.command_supervisor import CommandOwnershipError
from crash_application import *
"""

type Run = Callable[[str], dict[str, Any]]


@pytest.fixture(scope="module")
def _application(tmp_path_factory: pytest.TempPathFactory) -> Callable[..., str]:
    return install_application(
        tmp_path_factory.mktemp("application"), "crash_application"
    )


@pytest.fixture
def run(tmp_path: Path, _application: Callable[..., str]) -> Run:
    def execute(program: str) -> dict[str, Any]:
        output = _application(PROLOGUE + program, tmp_path, EXAMPLE_API_TOKEN=SECRET)
        return json.loads(output.splitlines()[-1])

    return execute


def _failures(root: Path) -> list[dict[str, Any]]:
    return inspect_failures(str(root / "delta")).to_dicts()


def _starts(report: dict[str, Any]) -> Counter[int]:
    return Counter(start["unit"] for start in report["starts"])


@pytest.mark.parametrize(
    ("mode", "cause"),
    [
        ("raise", "ordinary Python failure"),
        ("segfault", "killed by SIGSEGV"),
        ("exit", "exited with code 7"),
        ("exit_zero", "exited with code 0"),
        ("kill", "killed by SIGKILL"),
    ],
)
@pytest.mark.parametrize(("workers", "pack"), [(8, 1), (2, 4)])
def test_one_dead_worker_keeps_every_other_unit(
    tmp_path: Path, run: Run, mode: str, cause: str, workers: int, pack: int
) -> None:
    report = run(f"""
run = UnstableRun(8)
with run.pipeline as pipeline:
    params = {{"crash": (1,), "mode": {mode!r}, "wait": "all", "seconds": 0.3}}
    future = run.submit(workers={workers}, pack={pack}, params=params)
    after = pipeline.run(DataTransformer, inputs={{"dataset": future.output("copy")}})
run.report(future, downstream=after.succeeded_count)
""")
    assert report["status"] == "partial"
    assert (report["succeeded"], report["failed"]) == (7, 1)
    assert report["downstream"] == 7
    assert _starts(report) == Counter(range(8))
    assert report["attempts"] == [0]
    assert report["ownership"] == "closed"
    assert report["workers"] == []

    (failure,) = _failures(tmp_path)
    assert cause in failure["error"]
    if mode != "raise":
        assert (failure["scope"], failure["units"]) == ("unit", "1")
        assert failure["error"].startswith("Unit 1: ")
        assert "native library gave up, token <redacted>" in failure["error"]
    delta_root = str(tmp_path / "delta")
    assert cause in inspect_pipeline(delta_root).to_dicts()[1]["error"]
    assert inspect_failures(delta_root, pipeline_run_id=report["run"]).to_dicts() == [
        failure
    ]


def test_a_worker_killed_before_its_first_unit_blames_no_unit(
    tmp_path: Path, run: Run
) -> None:
    report = run("""
run = UnstableRun(4)
with run.pipeline as pipeline:
    pipeline.close_idle_workers()
    future = run.submit(workers=1, pack=4, params={})
    (worker,) = wait_for(run.workers)
    os.kill(worker, signal.SIGKILL)
run.report(future, killed=worker)
""")
    assert (report["status"], report["succeeded"]) == ("succeeded", 4)
    assert _starts(report) == Counter(range(4))
    assert report["killed"] not in {start["pid"] for start in report["starts"]}
    assert report["attempts"] == [0]
    assert _failures(tmp_path) == []


def test_fail_fast_stops_on_a_worker_that_dies_before_its_first_unit(
    tmp_path: Path, run: Run
) -> None:
    report = run("""
run = UnstableRun(4)
with run.pipeline as pipeline:
    pipeline.close_idle_workers()
    future = run.submit(workers=1, pack=2, params={}, failure_policy=FailurePolicy.FAIL_FAST)
    (worker,) = wait_for(run.workers)
    os.kill(worker, signal.SIGKILL)
run.report(future)
""")
    assert (report["status"], report["failed"]) == ("failed", 4)
    assert report["error"] == "worker killed by SIGKILL"
    assert report["starts"] == []
    unit, step = sorted(_failures(tmp_path), key=lambda row: row["scope"] == "step")
    assert (unit["units"], unit["error"]) == ("0-3", "not started: execution stopped")
    assert (step["scope"], step["error"]) == ("step", "worker killed by SIGKILL")


def test_fail_fast_cancels_healthy_workers(tmp_path: Path, run: Run) -> None:
    report = run("""
run = UnstableRun(8)
with run.pipeline as pipeline:
    params = {"crash": (1,), "wait": (0, 2, 3, 4, 5, 6, 7),
        "wait_in": "command", "seconds": 600.125}
    future = run.submit(workers=8, params=params, failure_policy=FailurePolicy.FAIL_FAST)
run.report(future)
""")
    assert (report["status"], report["succeeded"]) == ("failed", 0)
    assert report["ownership"] == "closed"
    assert report["workers"] == []
    assert any(
        row["units"] == "1" and "exited with code 7" in row["error"]
        for row in _failures(tmp_path)
    )


@pytest.mark.parametrize("pack", [1, 4])
def test_an_operation_that_always_crashes_stops_early(
    tmp_path: Path, run: Run, pack: int
) -> None:
    report = run(f"""
run = UnstableRun(100)
with run.pipeline as pipeline:
    params = {{"crash": "all", "mode": "segfault"}}
    future = run.submit(workers=8, pack={pack}, params=params)
run.report(future)
""")
    started = _starts(report)
    assert 3 <= len(started) <= 10
    assert set(started.values()) == {1}
    assert (report["status"], report["failed"]) == ("failed", 100)
    assert report["error"].startswith(
        "3 worker crashes in a row stopped dispatch. Last: worker killed by SIGSEGV"
    )
    rows = _failures(tmp_path)
    crashed = {row["units"] for row in rows if "SIGSEGV" in row["error"]}
    assert {str(unit) for unit in started} <= crashed
    assert any(row["error"].startswith("not started: 3 worker crashes") for row in rows)


def test_a_success_restarts_the_crash_count(run: Run) -> None:
    report = run("""
run = UnstableRun(6)
with run.pipeline as pipeline:
    future = run.submit(workers=1, params={"crash": (0, 1, 3, 4)})
run.report(future)
""")
    assert (report["status"], report["succeeded"]) == ("partial", 2)
    assert _starts(report) == Counter(range(6))


def test_cancelling_a_requeued_unit_stops_its_new_worker(
    tmp_path: Path, run: Run
) -> None:
    report = run("""
run = UnstableRun(2)
with run.pipeline as pipeline:
    params = {"crash": (0,), "wait": (1,), "wait_in": "command", "seconds": 600.25}
    future = run.submit(workers=1, pack=2, params=params)
    (command,) = wait_for(lambda: processes("sleep", "600.25"))
    (worker,) = run.workers()
    unit = run.attempt(future, 1)
    first = pipeline.cancel_unit(unit).status
    future.result()
    last = pipeline.cancel_unit(unit).status
left = sorted(processes("sleep", "600.25"))
run.report(future, worker=worker, acknowledged=[first, last], left=left)
""")
    assert report["acknowledged"][0] in {"requested", "confirmed"}
    assert report["acknowledged"][1] == "confirmed"
    assert report["left"] == report["workers"] == []
    assert _starts(report) == Counter(range(2))
    assert len({start["pid"] for start in report["starts"]}) == 2
    assert (report["status"], report["failed"]) == ("failed", 2)
    crashed, cancelled = _failures(tmp_path)
    assert crashed["error"].startswith("Unit 0: worker exited with code 7")
    assert cancelled["units"] == "1"
    assert cancelled["error"] == "Unit cancelled before controller acceptance"


def test_a_unit_cancelled_while_requeued_never_starts(run: Run) -> None:
    report = run("""
run = UnstableRun(4)
with run.pipeline as pipeline:
    params = {"crash": (0,), "wait": (2,), "seconds": 3}
    future = run.submit(workers=1, pack=2, params=params)
    wait_for(lambda: any(start["unit"] == 2 for start in run.starts()))
    status = pipeline.cancel_unit(run.attempt(future, 1)).status
run.report(future, acknowledged=status)
""")
    assert report["acknowledged"] == "confirmed"
    assert _starts(report) == Counter([0, 2, 3])
    assert (report["status"], report["succeeded"]) == ("partial", 2)


def test_a_lost_worker_with_unconfirmed_cleanup_still_fails_the_step(run: Run) -> None:
    report = run("""
run = UnstableRun(3)
try:
    with run.pipeline as pipeline:
        params = {"wait": (0,), "wait_in": "external_command", "seconds": 600.5}
        future = run.submit(workers=1, pack=3, params=params)
        wait_for(lambda: processes("sleep", "600.5"))
        (worker,) = run.workers()
        os.kill(worker, signal.SIGKILL)
        future.result()
        refused = run.submit(workers=1, params={}).result()
except* CommandOwnershipError:
    pass
run.report(future, refused=refused.error)
""")
    assert (report["status"], report["cancellation"]) == ("failed", "unknown")
    assert report["ownership"] == "unknown"
    assert _starts(report) == Counter([0])
    assert "unresolved ownership" in report["refused"]


@pytest.mark.parametrize(
    ("wait_in", "seconds"), [("python", 600.75), ("command", 600.875)]
)
def test_a_unit_past_its_time_limit_fails_alone(
    tmp_path: Path, run: Run, wait_in: str, seconds: float
) -> None:
    report = run(f"""
run = UnstableRun(4)
with run.pipeline as pipeline:
    params = {{"wait": (1,), "wait_in": {wait_in!r}, "seconds": {seconds}}}
    limit = {{"time_limit": "00:00:08"}}
    future = run.submit(workers=1, pack=4, params=params, runner_resources=limit)
run.report(future, left=sorted(processes("sleep", "{seconds}")))
""")
    assert (report["status"], report["succeeded"]) == ("partial", 3)
    assert _starts(report) == Counter(range(4))
    assert report["left"] == report["workers"] == []
    assert report["ownership"] == "closed"
    (failure,) = _failures(tmp_path)
    assert failure["error"] == "Unit 1: time_limit exceeded (0:00:08)"


def test_the_time_limit_applies_to_each_unit_and_not_to_the_pack(run: Run) -> None:
    report = run("""
run = UnstableRun(3)
with run.pipeline as pipeline:
    future = run.submit(workers=1, pack=3, params={"wait": "all", "seconds": 3},
        runner_resources={"time_limit": "00:00:08"})
run.report(future)
""")
    assert (report["status"], report["succeeded"]) == ("succeeded", 3)
    assert len({start["pid"] for start in report["starts"]}) == 1


def test_a_late_reply_does_not_undo_a_time_out(tmp_path: Path, run: Run) -> None:
    report = run("""
run = UnstableRun(4)
with run.pipeline as pipeline:
    params = {"wait": (1,), "wait_in": "stubborn", "seconds": 10}
    limit = {"time_limit": "00:00:08"}
    future = run.submit(workers=1, pack=4, params=params, runner_resources=limit)
run.report(future)
""")
    assert (report["status"], report["succeeded"]) == ("partial", 3)
    assert _starts(report) == Counter(range(4))
    assert report["ownership"] == "closed"
    (failure,) = _failures(tmp_path)
    assert failure["error"] == "Unit 1: time_limit exceeded (0:00:08)"


@pytest.mark.parametrize("leaves_thread", [(0,), (1,)])
def test_the_time_limit_ends_a_worker_that_outlives_its_last_unit(
    tmp_path: Path, run: Run, leaves_thread: tuple[int, ...]
) -> None:
    report = run(f"""
run = UnstableRun(2)
with run.pipeline as pipeline:
    params = {{"wait": {leaves_thread}, "wait_in": "leftover_thread", "seconds": 60}}
    limit = {{"time_limit": "00:00:08"}}
    future = run.submit(workers=1, pack=2, params=params, runner_resources=limit)
    began = time.monotonic()
    future.result()
run.report(future, elapsed=time.monotonic() - began)
""")
    assert (report["status"], report["succeeded"]) == ("succeeded", 2)
    assert report["elapsed"] < 45
    assert _starts(report) == Counter(range(2))
    assert report["ownership"] == "closed"
    assert report["workers"] == []
    assert _failures(tmp_path) == []
