"""A step with streamed payloads larger than the memory limit of its processes."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path

import polars as pl
import pytest
from fixtures.installed_application import install_interpreter
from fixtures.memory import peak_rss_bytes
from fixtures.pipeline_store import pipeline_store

from artisan.orchestration import PipelineManager
from artisan.orchestration.engine.current_outputs import read_current_step_outputs
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.schemas.orchestration.step_result import StepResult
from artisan.storage.io.repair import repair_store
from artisan.storage.io.retained_commit import RetainedCommitter

pytestmark = [
    pytest.mark.integration,
    pytest.mark.skipif(
        not sys.platform.startswith("linux"),
        reason="Memory qualification uses Linux process accounting",
    ),
]
_MIB = 1024 * 1024
_RSS_LIMIT = 768 * _MIB
_PHASES = ("publish", "interrupt", "repair", "retry", "audit")


def _open(root: Path) -> PipelineManager:
    return PipelineManager.create(
        "payloads",
        str(root / "delta"),
        str(root / "staging"),
        working_root=str(root / "working"),
        display=False,
    )


def _run(pipeline: PipelineManager, count: int, size: int, offset: int) -> StepResult:
    from payload_application import StreamPayloads

    params = {"count": count, "size": size, "offset": offset}
    result = pipeline.run(StreamPayloads, params=params)
    assert result.status == StepStatus.SUCCEEDED, result.error
    return result


def _publish(root: Path, count: int, size: int) -> None:
    with _open(root) as pipeline:
        _run(pipeline, count, size, 0)


def _submit_second(root: Path, count: int, size: int, *, interrupt: bool) -> None:
    """Add a step whose first artifacts are already stored by an earlier step."""
    with _open(root) as pipeline:
        _run(pipeline, 1, size, count - 1)
        if interrupt:
            RetainedCommitter._checkpoint = staticmethod(_stop_after_first_table)
        result = _run(pipeline, count, size, count - 1)
        assert not interrupt
        _compare(pipeline, result, count, size, count - 1)


def _stop_after_first_table(stage: str, table_path: str | None) -> None:
    if stage == "phase2_content" and table_path == "artifacts/csvs":
        _report(Path(sys.argv[2]))
        os._exit(0)


def _compare(
    pipeline: PipelineManager, result: StepResult, count: int, size: int, offset: int
) -> None:
    from payload_application import payload_emissions

    expected = payload_emissions(count, size, offset)
    outputs = read_current_step_outputs(pipeline_store(pipeline), result.step_run_id)
    for group in outputs:
        assert len(group.occurrences) == count
        for item, emission in zip(group.occurrences, expected, strict=False):
            artifact = emission.artifact.finalize()
            assert item.artifact.artifact_id == artifact.artifact_id


def _repair(root: Path, *, apply: bool) -> None:
    with _open(root) as pipeline:
        config = pipeline.config
        report = repair_store(
            delta_root=config.delta_root,
            staging_root=config.staging_root,
            files_root=config.files_root,
            fs=config.storage.filesystem(),
            apply=apply,
        )
    assert not report.blocking, report


def _check_index(root: Path, count: int) -> None:
    """Require one row for each artifact of both large steps, with its first origin."""
    index = pl.read_delta(str(root / "delta/artifacts/index"))
    assert index.height == index["artifact_id"].n_unique() == 2 * (2 * count - 1)
    origins = index["origin_step_number"].value_counts().sort("origin_step_number")
    assert origins["count"].to_list() == [2 * count, 2 * (count - 1)]


def _report(root: Path) -> None:
    (root / "peak.json").write_text(json.dumps(peak_rss_bytes()))


def _descendants(pid: int) -> set[int]:
    """Return the processes below one process, however deep."""
    found: set[int] = set()
    pending = [pid]
    while pending:
        for children in Path(f"/proc/{pending.pop()}/task").glob("*/children"):
            try:
                listed = {int(child) for child in children.read_text().split()}
            except OSError:
                continue
            pending.extend(listed - found)
            found |= listed
    return found


def _peak(pid: int) -> int:
    try:
        lines = Path(f"/proc/{pid}/status").read_text().splitlines()
    except OSError:
        return 0
    return next(
        (int(line.split()[1]) * 1024 for line in lines if line.startswith("VmHWM:")), 0
    )


def _run_phase(python: Path, arguments: list[str], root: Path) -> dict[str, float]:
    """Run one phase as a fresh process and return the peak memory of each side."""
    started = time.monotonic()
    log = root.parent / f"{arguments[0]}.log"
    worker = 0
    with log.open("w") as output:
        process = subprocess.Popen(
            [str(python), str(Path(__file__).resolve()), *arguments],
            stdout=output,
            stderr=subprocess.STDOUT,
            env={
                **os.environ,
                "POLARS_MAX_THREADS": "2",
                "RAYON_NUM_THREADS": "2",
                "PYTHONPATH": str(Path(__file__).resolve().parents[1]),
            },
        )
        try:
            while process.poll() is None:
                worker = max([worker, *map(_peak, _descendants(process.pid))])
                assert worker < _RSS_LIMIT, (arguments[0], worker / _MIB)
                assert _peak(process.pid) < _RSS_LIMIT, arguments[0]
                assert time.monotonic() - started < 600, arguments[0]
                time.sleep(0.02)
        finally:
            if process.poll() is None:
                process.kill()
            process.wait()
    assert process.returncode == 0, log.read_text()[-6000:]
    controller = json.loads((root / "peak.json").read_text())
    assert controller < _RSS_LIMIT, (arguments[0], controller / _MIB)
    return {
        "controller_mib": round(controller / _MIB, 1),
        "worker_mib": round(worker / _MIB, 1),
        "elapsed_seconds": round(time.monotonic() - started, 1),
    }


@pytest.mark.parametrize(
    ("count", "size"),
    [
        pytest.param(3, 1024, id="small"),
        pytest.param(192, 3 * _MIB, id="over_1_gib", marks=pytest.mark.large_deposit),
    ],
)
def test_streamed_step_survives_crash_repair_retry_and_audit(
    tmp_path: Path, request: pytest.FixtureRequest, count: int, size: int
) -> None:
    python = install_interpreter(tmp_path, "payload_application")
    root = tmp_path / "store"
    root.mkdir()
    for phase in _PHASES:
        arguments = [phase, str(root), str(count), str(size)]
        measured = _run_phase(python, arguments, root)
        request.node.user_properties.append(
            (f"deposit_{phase}_json", json.dumps(measured, sort_keys=True))
        )
        assert (measured["worker_mib"] > 0) == (phase not in {"repair", "audit"})
        if phase == "publish" and size > _MIB:
            assert 2 * count * size > 1024 * _MIB
            tables = (root / "delta/artifacts").rglob("*.parquet")
            assert sum(path.stat().st_size for path in tables) > _RSS_LIMIT


def main() -> None:
    phase, directory, *numbers = sys.argv[1:]
    root = Path(directory)
    count, size = map(int, numbers)
    if phase == "publish":
        _publish(root, count, size)
    elif phase in {"repair", "audit"}:
        _repair(root, apply=phase == "repair")
        _check_index(root, count)
    else:
        _submit_second(root, count, size, interrupt=phase == "interrupt")
    _report(root)


if __name__ == "__main__":
    main()
