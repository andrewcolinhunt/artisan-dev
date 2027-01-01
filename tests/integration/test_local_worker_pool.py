"""End-to-end tests for pipeline-scoped warm local worker pooling."""

from __future__ import annotations

import importlib
import os
import signal
import sys
import time
from pathlib import Path
from textwrap import dedent
from typing import Any

import pytest
from fixtures.pipeline_store import pipeline_store

from artisan.composites.base.compiler import compile_definition
from artisan.execution.assignment_transport import (
    AdmittedAssignment,
    AssignmentDispatch,
)
from artisan.operations.base import OperationDefinition
from artisan.orchestration import PipelineManager
from artisan.orchestration.engine.current_outputs import read_current_step_outputs
from artisan.orchestration.runners import LocalRunner
from artisan.orchestration.runners.assignment import (
    AssignmentHandle,
    AssignmentSoftware,
)
from artisan.schemas.enums import FailurePolicy
from artisan.schemas.execution.assignment import AssignmentAttempt
from artisan.schemas.execution.worker_ownership import OwnershipState
from artisan.schemas.operation_config.runner_resources import RunnerResources
from artisan.schemas.orchestration.step_lifecycle import (
    CancellationStatus,
    StepStatus,
)
from artisan.utils.command_supervisor import CommandOwnershipError
from artisan.visualization.inspect import inspect_failures

pytestmark = pytest.mark.integration


def _write_pool_ops(ops_dir: Path) -> None:
    ops_dir.mkdir(parents=True, exist_ok=True)
    (ops_dir / "pool_test_ops.py").write_text(
        dedent(
            """\
            import contextvars
            import os
            import sys
            import tempfile
            import time
            from enum import StrEnum
            from pathlib import Path
            from typing import Any, ClassVar

            from pydantic import BaseModel

            from artisan.operations.base import OperationDefinition
            from artisan.schemas import (
                ArtifactResult,
                ExecuteInput,
                InputSpec,
                MetricArtifact,
                OutputSpec,
                PostprocessInput,
                PreprocessInput,
            )
            from artisan.utils import command_supervisor

            _TEST_CVAR: contextvars.ContextVar[str] = contextvars.ContextVar(
                "pool_test_cvar", default="clean"
            )


            class RecordPidOp(OperationDefinition):
                name = "pool_record_pid"

                class OutputRole(StrEnum):
                    metrics = "metrics"

                outputs: ClassVar = {
                    "metrics": OutputSpec(
                        artifact_type="metric",
                        derives_from={"inputs": []},
                    )
                }

                class Params(BaseModel):
                    tag: str = "a"
                    mutate_state: bool = False
                    sleep_seconds: float = 0.0
                    noisy_stdout: bool = False
                    crash_stderr: str = ""
                    fail_science: bool = False
                    uncertain_cleanup: bool = False
                    marker_dir: str = ""
                    wait_file: str = ""

                params: Params = Params()

                def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
                    pid = os.getpid()
                    if self.params.marker_dir:
                        marker = Path(self.params.marker_dir) / f"{self.params.tag}.pid"
                        marker.write_text(str(pid), encoding="utf-8")
                    if self.params.wait_file:
                        target = Path(self.params.wait_file)
                        deadline = time.monotonic() + 30.0
                        while not target.exists() and time.monotonic() < deadline:
                            time.sleep(0.02)
                    if self.params.sleep_seconds > 0:
                        time.sleep(self.params.sleep_seconds)
                    observed = {
                        "pid": pid,
                        "leak_env": os.environ.get("POOL_LEAK_VAR", "absent"),
                        "cwd": os.getcwd(),
                        "has_leak_path": "/pool/leak/path" in sys.path,
                        "tempdir": tempfile.tempdir or "none",
                        "cvar": _TEST_CVAR.get(),
                    }
                    if self.params.mutate_state:
                        os.environ["POOL_LEAK_VAR"] = "leaked"
                        os.chdir(tempfile.gettempdir())
                        sys.path.append("/pool/leak/path")
                        mutated_tmp = Path(inputs.execute_dir or tempfile.gettempdir()) / "mutated_tmp"
                        mutated_tmp.mkdir(exist_ok=True)
                        tempfile.tempdir = str(mutated_tmp)
                        _TEST_CVAR.set("mutated")
                    if self.params.noisy_stdout:
                        sys.stdout.write("X" * 150000 + "\\n" + "Y" * 150000)
                        sys.stdout.flush()
                    if self.params.crash_stderr:
                        sys.stderr.write(self.params.crash_stderr + "\\n")
                        sys.stderr.flush()
                        os._exit(9)
                    if self.params.uncertain_cleanup:
                        command_supervisor.mark_active_invocation_uncertain()
                        raise ValueError("uncertain cleanup failure")
                    if self.params.fail_science:
                        raise ValueError(f"scientific boom {self.params.tag}")
                    return observed

                def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
                    values = {k: v[0] for k, v in inputs.memory_outputs.items()}
                    values["step_number"] = inputs.step_number
                    result = ArtifactResult()
                    result.add_artifact(
                        "metrics",
                        MetricArtifact.draft(
                            values, f"pid_{self.params.tag}", step_number=inputs.step_number
                        ),
                        sources={},
                    )
                    return result


            class RecordPidCurator(OperationDefinition):
                name = "pool_record_pid_curator"

                class InputRole(StrEnum):
                    metrics = "metrics"

                class OutputRole(StrEnum):
                    metrics = "metrics"

                inputs: ClassVar = {"metrics": InputSpec(artifact_type="metric")}
                outputs: ClassVar = {
                    "metrics": OutputSpec(
                        artifact_type="metric",
                        derives_from={"inputs": ["metrics"]},
                    )
                }

                def execute_curator(
                    self, inputs: dict[str, Any], step_number: int, artifact_store: Any
                ) -> ArtifactResult:
                    ids = inputs["metrics"]["artifact_id"].to_list()
                    result = ArtifactResult()
                    result.add_artifact(
                        "metrics",
                        MetricArtifact.draft(
                            {"pid": os.getpid(), "step_number": step_number},
                            "curator_pid",
                            step_number=step_number,
                        ),
                        sources={"metrics": ids},
                    )
                    return result


            class FanoutPidOp(OperationDefinition):
                name = "pool_fanout_pid"

                class InputRole(StrEnum):
                    metrics = "metrics"

                class OutputRole(StrEnum):
                    metrics = "metrics"

                inputs: ClassVar = {"metrics": InputSpec(artifact_type="metric")}
                outputs: ClassVar = {
                    "metrics": OutputSpec(
                        artifact_type="metric",
                        derives_from={"inputs": ["metrics"]},
                    )
                }

                class Params(BaseModel):
                    fail_indices: tuple[int, ...] = ()
                    sleep_indices: tuple[int, ...] = ()
                    sleep_seconds: float = 0.0
                    marker_dir: str = ""
                    subprocess_sleep: float = 0.0

                params: Params = Params()

                def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
                    src = inputs.input_artifacts["metrics"][0]
                    return {"idx": int(src.values["idx"]), "src_id": src.artifact_id}

                def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
                    idx = int(inputs.inputs["idx"])
                    src_id = str(inputs.inputs["src_id"])
                    pid = os.getpid()
                    if self.params.marker_dir:
                        (Path(self.params.marker_dir) / f"unit_{idx}.pid").write_text(
                            str(pid), encoding="utf-8"
                        )
                    if idx in self.params.sleep_indices:
                        if self.params.subprocess_sleep > 0:
                            from artisan.utils.external_tools import run_command

                            run_command(
                                [sys.executable, "-c", f"import time; time.sleep({self.params.subprocess_sleep})"],
                                cwd=Path(inputs.execute_dir or os.getcwd()),
                            )
                        else:
                            time.sleep(self.params.sleep_seconds)
                    if idx in self.params.fail_indices:
                        raise ValueError(f"unit {idx} failed scientifically")
                    return {"idx": idx, "pid": pid, "src_id": src_id}

                def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
                    idx = inputs.memory_outputs["idx"][0]
                    pid = inputs.memory_outputs["pid"][0]
                    src_id = inputs.memory_outputs["src_id"][0]
                    result = ArtifactResult()
                    result.add_artifact(
                        "metrics",
                        MetricArtifact.draft(
                            {"idx": idx, "pid": pid},
                            f"fan_{idx}",
                            step_number=inputs.step_number,
                        ),
                        sources={"metrics": [src_id]},
                    )
                    return result


            class SeedMetricsOp(OperationDefinition):
                name = "pool_seed_metrics"

                class OutputRole(StrEnum):
                    metrics = "metrics"

                outputs: ClassVar = {
                    "metrics": OutputSpec(
                        artifact_type="metric",
                        derives_from={"inputs": []},
                    )
                }

                class Params(BaseModel):
                    count: int = 6

                params: Params = Params()

                def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
                    return {"count": self.params.count}

                def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
                    count = inputs.memory_outputs["count"][0]
                    result = ArtifactResult()
                    for idx in range(count):
                        result.add_artifact(
                            "metrics",
                            MetricArtifact.draft(
                                {"idx": idx},
                                f"seed_{idx}",
                                step_number=inputs.step_number,
                            ),
                            sources={},
                        )
                    return result
            """
        ),
        encoding="utf-8",
    )


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _wait_pid_dead(pid: int, timeout: float = 5.0) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if not _pid_alive(pid):
            return True
        time.sleep(0.02)
    return not _pid_alive(pid)


def _read_metrics(pipeline: PipelineManager, step_run_id: str) -> list[dict[str, Any]]:
    (role,) = read_current_step_outputs(pipeline_store(pipeline), step_run_id)
    return [dict(occ.artifact.values) for occ in role.occurrences]


@pytest.fixture
def pool_ops(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Any:
    ops_dir = tmp_path / "pool_ops_pkg"
    _write_pool_ops(ops_dir)
    monkeypatch.syspath_prepend(str(ops_dir))
    mod = importlib.import_module("pool_test_ops")
    try:
        yield mod
    finally:
        for op_name in (
            "pool_record_pid",
            "pool_record_pid_curator",
            "pool_fanout_pid",
            "pool_seed_metrics",
        ):
            OperationDefinition._registry.pop(op_name, None)
        sys.modules.pop("pool_test_ops", None)


def test_warm_reuse_hygiene_waves_and_cleanup(
    tmp_path: Path,
    pipeline_env: dict[str, str],
    pool_ops: Any,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    runner = LocalRunner(cache_root=tmp_path / "env_cache")
    assert LocalRunner(cache_root=tmp_path / "env_cache") == runner

    seen_runners: list[LocalRunner] = []
    orig_launch = LocalRunner.launch

    def track_launch(
        self: LocalRunner,
        assignments: Any,
        *,
        software: AssignmentSoftware,
        dispatch: AssignmentDispatch,
    ) -> tuple[AssignmentHandle, ...]:
        seen_runners.append(self)
        return orig_launch(self, assignments, software=software, dispatch=dispatch)

    monkeypatch.setattr(LocalRunner, "launch", track_launch)

    working_root = Path(pipeline_env["working_root"])
    with PipelineManager.create(
        "warm-reuse-hygiene",
        **pipeline_env,
        default_step_runner=runner,
        display=False,
    ) as pipeline:
        assert pipeline.runner is runner
        # Step 0 (creator) mutates env, cwd, sys.path, tempdir, ContextVar.
        s0 = pipeline.run(
            pool_ops.RecordPidOp,
            params={"tag": "s0", "mutate_state": True},
            runner_resources={"time_limit": "00:01:00"},
        )
        assert s0.status == StepStatus.SUCCEEDED, s0.error
        m0 = _read_metrics(pipeline, s0.step_run_id)[0]
        pid0 = int(m0["pid"])
        assert pid0 != os.getpid()

        # Step 1 (curator) reuses exact same warm worker PID.
        s1 = pipeline.run(
            pool_ops.RecordPidCurator, inputs={"metrics": s0.output("metrics")}
        )
        assert s1.status == StepStatus.SUCCEEDED, s1.error
        m1 = _read_metrics(pipeline, s1.step_run_id)[0]
        assert int(m1["pid"]) == pid0
        assert int(m1["step_number"]) == 1

        # Step 2 (creator) reuses same PID and observes completely clean state!
        s2 = pipeline.run(
            pool_ops.RecordPidOp,
            params={"tag": "s2"},
            runner_resources={"time_limit": "00:02:00"},
        )
        assert s2.status == StepStatus.SUCCEEDED, s2.error
        m2 = _read_metrics(pipeline, s2.step_run_id)[0]
        assert int(m2["pid"]) == pid0
        assert m2["leak_env"] == "absent"
        assert m2["cwd"] == m0["cwd"]
        assert m2["has_leak_path"] is False
        assert m2["tempdir"] == m0["tempdir"]
        assert "mutated_tmp" not in str(m2["tempdir"])
        assert m2["cvar"] == "clean"
        assert int(m2["step_number"]) == 2
        assert all(item is runner for item in seen_runners)

        # Multi-wave step: 6 units, units_per_worker=1, max_workers=2 -> <= 2 PIDs total.
        seeded = pipeline.run(pool_ops.SeedMetricsOp, params={"count": 6})
        assert seeded.status == StepStatus.SUCCEEDED, seeded.error
        fan = pipeline.run(
            pool_ops.FanoutPidOp,
            inputs={"metrics": seeded.output("metrics")},
            params={"sleep_indices": (0, 1), "sleep_seconds": 0.1},
            batch_strategy={
                "artifacts_per_unit": 1,
                "units_per_worker": 1,
                "max_workers": 2,
            },
        )
        assert fan.status == StepStatus.SUCCEEDED, fan.error
        fan_pids = {int(row["pid"]) for row in _read_metrics(pipeline, fan.step_run_id)}
        assert 1 <= len(fan_pids) <= 2
        assert pid0 in fan_pids

        # close_idle_workers() kills warm workers and deletes artisan-worker-* scratch dirs.
        pipeline.close_idle_workers()
        for pid in fan_pids:
            assert _wait_pid_dead(pid)
        assert list(working_root.glob("artisan-worker-*")) == []

        # Changing sys.path spawns a distinct profile worker PID.
        extra_dir = tmp_path / "extra_profile_dir"
        extra_dir.mkdir()
        monkeypatch.syspath_prepend(str(extra_dir))
        s_new = pipeline.run(pool_ops.RecordPidOp, params={"tag": "new_profile"})
        assert s_new.status == StepStatus.SUCCEEDED, s_new.error
        pid_new = int(_read_metrics(pipeline, s_new.step_run_id)[0]["pid"])
        assert pid_new not in fan_pids

    assert pipeline.ownership_state() == OwnershipState.CLOSED
    assert _wait_pid_dead(pid_new)
    assert list(working_root.glob("artisan-worker-*")) == []


def test_bounded_stdio_drain_and_stderr_crash_reporting(
    tmp_path: Path,
    pipeline_env: dict[str, str],
    pool_ops: Any,
) -> None:
    runner = LocalRunner(cache_root=tmp_path / "env_cache")
    with PipelineManager.create(
        "bounded-stdio",
        **pipeline_env,
        default_step_runner=runner,
        display=False,
    ) as pipeline:
        s0 = pipeline.run(
            pool_ops.RecordPidOp,
            params={"tag": "noisy", "noisy_stdout": True},
        )
        assert s0.status == StepStatus.SUCCEEDED, s0.error
        pid0 = int(_read_metrics(pipeline, s0.step_run_id)[0]["pid"])

        # Step 1 reuses same PID, writes stderr traceback, and crashes with exit code 9.
        s1 = pipeline.run(
            pool_ops.RecordPidOp,
            params={
                "tag": "crash",
                "crash_stderr": "fatal_pool_traceback_marker",
            },
        )
        assert s1.status == StepStatus.FAILED
        assert _wait_pid_dead(pid0)

    assert pipeline.ownership_state() == OwnershipState.CLOSED
    failures = inspect_failures(pipeline_env["delta_root"]).to_dicts()
    assert any(
        "exited with code 9" in row["error"]
        and "fatal_pool_traceback_marker" in row["error"]
        for row in failures
    )


def test_dead_idle_worker_retries_transparently_and_scientific_failure_evicts(
    tmp_path: Path,
    pipeline_env: dict[str, str],
    pool_ops: Any,
) -> None:
    runner = LocalRunner(cache_root=tmp_path / "env_cache")
    with PipelineManager.create(
        "eviction-and-retry",
        **pipeline_env,
        default_step_runner=runner,
        display=False,
    ) as pipeline:
        # Warm 1 worker, then kill it while idle -> next step succeeds transparently on new PID.
        s0 = pipeline.run(pool_ops.RecordPidOp, params={"tag": "warm"})
        assert s0.status == StepStatus.SUCCEEDED, s0.error
        pid0 = int(_read_metrics(pipeline, s0.step_run_id)[0]["pid"])
        os.kill(pid0, signal.SIGKILL)
        assert _wait_pid_dead(pid0)

        s1 = pipeline.run(pool_ops.RecordPidOp, params={"tag": "recovered"})
        assert s1.status == StepStatus.SUCCEEDED, s1.error
        pid1 = int(_read_metrics(pipeline, s1.step_run_id)[0]["pid"])
        assert pid1 != pid0

        # Scientific failure evicts worker; subsequent step gets a fresh PID.
        s_fail = pipeline.run(
            pool_ops.RecordPidOp, params={"tag": "sci", "fail_science": True}
        )
        assert s_fail.status == StepStatus.FAILED
        assert _wait_pid_dead(pid1)

        s_after = pipeline.run(pool_ops.RecordPidOp, params={"tag": "after_sci"})
        assert s_after.status == StepStatus.SUCCEEDED, s_after.error
        pid_after = int(_read_metrics(pipeline, s_after.step_run_id)[0]["pid"])
        assert pid_after != pid1

        # units_per_worker=2 under CONTINUE: unit 0 fails scientifically -> unit 1 runs on fresh PID.
        seeded = pipeline.run(pool_ops.SeedMetricsOp, params={"count": 2})
        assert seeded.status == StepStatus.SUCCEEDED, seeded.error
        marker_dir = tmp_path / "sci_pack_markers"
        marker_dir.mkdir()
        pack_fut = pipeline.submit(
            pool_ops.FanoutPidOp,
            inputs={"metrics": seeded.output("metrics")},
            params={"fail_indices": (0,), "marker_dir": str(marker_dir)},
            batch_strategy={
                "artifacts_per_unit": 1,
                "units_per_worker": 2,
                "max_workers": 1,
            },
            failure_policy=FailurePolicy.CONTINUE,
        )
        pack_res = pack_fut.result()
        assert pack_res.status == StepStatus.PARTIAL
        assert pack_res.succeeded_count == 1
        assert pack_res.failed_count == 1
        pid_u0 = int((marker_dir / "unit_0.pid").read_text(encoding="utf-8"))
        pid_u1 = int((marker_dir / "unit_1.pid").read_text(encoding="utf-8"))
        assert pid_u0 != pid_u1
        assert _wait_pid_dead(pid_u0)
        step_obj = pipeline._steps.attempts[pack_res.step_run_id]
        assert step_obj._worker_crashes_in_a_row == 0

    assert pipeline.ownership_state() == OwnershipState.CLOSED


def test_sibling_safe_cancel_unit_unstarted_and_active(
    tmp_path: Path,
    pipeline_env: dict[str, str],
    pool_ops: Any,
) -> None:
    runner = LocalRunner(cache_root=tmp_path / "env_cache")
    with PipelineManager.create(
        "sibling-cancel",
        **pipeline_env,
        default_step_runner=runner,
        display=False,
    ) as pipeline:
        # Case A: cancel unstarted sibling (unit 1) in units_per_worker=3.
        # Unit 0 and unit 2 must share the exact same PID without evicting the worker.
        seeded3 = pipeline.run(pool_ops.SeedMetricsOp, params={"count": 3})
        assert seeded3.status == StepStatus.SUCCEEDED, seeded3.error
        markers_a = tmp_path / "markers_a"
        markers_a.mkdir()
        fut_a = pipeline.submit(
            pool_ops.FanoutPidOp,
            inputs={"metrics": seeded3.output("metrics")},
            params={
                "sleep_indices": (0,),
                "sleep_seconds": 1.5,
                "marker_dir": str(markers_a),
            },
            batch_strategy={
                "artifacts_per_unit": 1,
                "units_per_worker": 3,
                "max_workers": 1,
            },
            failure_policy=FailurePolicy.CONTINUE,
        )
        deadline = time.monotonic() + 30.0
        while not (markers_a / "unit_0.pid").exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        assert (markers_a / "unit_0.pid").exists()
        attempt_1 = next(
            a for a in fut_a.dispatched_attempts() if a.assignment.unit_index == 1
        )
        ack_a = pipeline.cancel_unit(attempt_1)
        assert ack_a.status in {
            CancellationStatus.REQUESTED,
            CancellationStatus.CONFIRMED,
        }
        res_a = fut_a.result()
        assert res_a.status == StepStatus.PARTIAL
        assert res_a.succeeded_count == 2
        assert res_a.failed_count == 1
        out_a = {
            int(row["idx"]): int(row["pid"])
            for row in _read_metrics(pipeline, res_a.step_run_id)
        }
        assert set(out_a) == {0, 2}
        assert out_a[0] == out_a[2]

        # Case B: cancel active unit 0 (running a subprocess) in units_per_worker=2.
        # Active worker cleans up & is evicted; uncancelled unit 1 runs on a fresh PID
        # with _worker_crashes_in_a_row == 0.
        seeded2 = pipeline.run(pool_ops.SeedMetricsOp, params={"count": 2})
        assert seeded2.status == StepStatus.SUCCEEDED, seeded2.error
        markers_b = tmp_path / "markers_b"
        markers_b.mkdir()
        fut_b = pipeline.submit(
            pool_ops.FanoutPidOp,
            inputs={"metrics": seeded2.output("metrics")},
            params={
                "sleep_indices": (0,),
                "subprocess_sleep": 60.0,
                "marker_dir": str(markers_b),
            },
            batch_strategy={
                "artifacts_per_unit": 1,
                "units_per_worker": 2,
                "max_workers": 1,
            },
            failure_policy=FailurePolicy.CONTINUE,
        )
        deadline = time.monotonic() + 30.0
        while not (markers_b / "unit_0.pid").exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        assert (markers_b / "unit_0.pid").exists()
        pid_b0 = int((markers_b / "unit_0.pid").read_text(encoding="utf-8"))
        # Brief pause so the child sleep subprocess starts inside execute_function.
        time.sleep(0.25)
        attempt_0 = next(
            a for a in fut_b.dispatched_attempts() if a.assignment.unit_index == 0
        )
        ack_b = pipeline.cancel_unit(attempt_0)
        assert ack_b.status in {
            CancellationStatus.REQUESTED,
            CancellationStatus.CONFIRMED,
        }
        res_b = fut_b.result()
        assert res_b.status == StepStatus.PARTIAL
        assert res_b.succeeded_count == 1
        assert res_b.failed_count == 1
        out_b = _read_metrics(pipeline, res_b.step_run_id)
        assert len(out_b) == 1
        assert int(out_b[0]["idx"]) == 1
        assert int(out_b[0]["pid"]) != pid_b0
        assert _wait_pid_dead(pid_b0)
        step_b = pipeline._steps.attempts[res_b.step_run_id]
        assert step_b._worker_crashes_in_a_row == 0

    assert pipeline.ownership_state() == OwnershipState.CLOSED


def test_timeout_eviction_and_uncertain_cleanup_unknown_ownership(
    tmp_path: Path,
    pipeline_env: dict[str, str],
    pool_ops: Any,
) -> None:
    runner = LocalRunner(cache_root=tmp_path / "env_cache")
    with PipelineManager.create(
        "timeout-eviction",
        **pipeline_env,
        default_step_runner=runner,
        display=False,
    ) as pipeline:
        s0 = pipeline.run(pool_ops.RecordPidOp, params={"tag": "pre_timeout"})
        assert s0.status == StepStatus.SUCCEEDED, s0.error
        pid0 = int(_read_metrics(pipeline, s0.step_run_id)[0]["pid"])

        s_to = pipeline.run(
            pool_ops.RecordPidOp,
            params={"tag": "slow", "sleep_seconds": 30.0},
            runner_resources={"time_limit": "00:00:02"},
        )
        assert s_to.status == StepStatus.FAILED
        assert _wait_pid_dead(pid0)

        s_next = pipeline.run(pool_ops.RecordPidOp, params={"tag": "post_timeout"})
        assert s_next.status == StepStatus.SUCCEEDED, s_next.error
        pid_next = int(_read_metrics(pipeline, s_next.step_run_id)[0]["pid"])
        assert pid_next != pid0
    assert pipeline.ownership_state() == OwnershipState.CLOSED

    # Uncertain cleanup marks ownership UNKNOWN and refuses to release store lock.
    uncertain_root = tmp_path / "uncertain"
    pipeline_u = PipelineManager.create(
        "uncertain-pool",
        delta_root=str(uncertain_root / "delta"),
        staging_root=str(uncertain_root / "staging"),
        working_root=str(uncertain_root / "working"),
        default_step_runner=runner,
        display=False,
    )
    res_u = pipeline_u.run(
        pool_ops.RecordPidOp, params={"tag": "unc", "uncertain_cleanup": True}
    )
    assert res_u.status == StepStatus.FAILED
    assert pipeline_u.ownership_state() == OwnershipState.UNKNOWN
    with pytest.raises(CommandOwnershipError):
        pipeline_u.close()
    assert pipeline_u._committer.closed is False


def test_concurrent_pipeline_isolation_and_standalone_launch_exits(
    tmp_path: Path,
    pool_ops: Any,
) -> None:
    shared_runner = LocalRunner(cache_root=tmp_path / "env_cache")
    root1 = tmp_path / "p1"
    root2 = tmp_path / "p2"
    p1 = PipelineManager.create(
        "iso-p1",
        delta_root=str(root1 / "delta"),
        staging_root=str(root1 / "staging"),
        working_root=str(root1 / "work"),
        default_step_runner=shared_runner,
        display=False,
    )
    p2 = PipelineManager.create(
        "iso-p2",
        delta_root=str(root2 / "delta"),
        staging_root=str(root2 / "staging"),
        working_root=str(root2 / "work"),
        default_step_runner=shared_runner,
        display=False,
    )
    try:
        r1 = p1.run(pool_ops.RecordPidOp, params={"tag": "p1_a"})
        r2 = p2.run(pool_ops.RecordPidOp, params={"tag": "p2_a"})
        pid1 = int(_read_metrics(p1, r1.step_run_id)[0]["pid"])
        pid2 = int(_read_metrics(p2, r2.step_run_id)[0]["pid"])
        assert pid1 != pid2

        # Closing p1 kills p1's worker without disturbing p2's idle warm worker!
        p1.finalize()
        assert _wait_pid_dead(pid1)
        assert _pid_alive(pid2)

        r2_b = p2.run(pool_ops.RecordPidOp, params={"tag": "p2_b"})
        assert int(_read_metrics(p2, r2_b.step_run_id)[0]["pid"]) == pid2
    finally:
        p2.close()
    assert _wait_pid_dead(pid2)
    assert p1.ownership_state() == OwnershipState.CLOSED
    assert p2.ownership_state() == OwnershipState.CLOSED

    # Standalone LocalRunner().launch() outside PipelineManager stays one-shot and exits cleanly.
    from fsspec.implementations.local import LocalFileSystem

    from artisan.schemas.execution.assignment import AssignmentIdentity
    from artisan.schemas.provenance.projection import BoundaryProjection
    from artisan.storage.io.admission import stage_unit_inputs

    standalone_root = tmp_path / "standalone"
    for sub in ("admissions", "staging", "work", "files"):
        (standalone_root / sub).mkdir(parents=True)
    plan = compile_definition(pool_ops.RecordPidOp, params={"tag": "standalone"})
    software = shared_runner.resolve(plan, RunnerResources())
    dispatch = AssignmentDispatch(
        admissions_root=standalone_root / "admissions",
        files_root=standalone_root / "files",
        staging_root=standalone_root / "staging",
        working_root=standalone_root / "work",
    )
    boundary = BoundaryProjection(
        boundary_inputs=(),
        input_attribution=(),
        occurrences=(),
        exports=(),
    )
    attempt = AssignmentAttempt(
        assignment=AssignmentIdentity(
            step_run_id="f" * 32,
            unit_index=0,
        ),
        attempt=0,
        generation=0,
        recipe_digest=plan.recipe.digest,
        input_context_digest=boundary.input_context_digest,
        software_digest=software.software_digest,
        software_cacheable=software.software_cacheable,
    )
    reference = stage_unit_inputs(
        attempt,
        plan.recipe,
        boundary,
        {},
        pipeline_run_id="standalone-run",
        step_number=0,
        admissions_root=standalone_root / "admissions",
        files_root=str(standalone_root / "files"),
        fs=LocalFileSystem(),
    )
    admitted = AdmittedAssignment(plan, reference)
    (handle,) = shared_runner.launch((admitted,), software=software, dispatch=dispatch)
    receipt = handle.result(timeout=60.0)
    assert receipt.delivery.attempt == attempt
    deadline = time.monotonic() + 5.0
    while (
        handle.ownership_state() == OwnershipState.PENDING
        and time.monotonic() < deadline
    ):
        time.sleep(0.02)
    assert handle.ownership_state() == OwnershipState.CLOSED
    assert list((standalone_root / "work").glob("artisan-worker-*")) == []
    assert list((standalone_root / "work").glob("artisan-pack-*")) == []
