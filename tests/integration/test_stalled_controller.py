"""A controller that stops running for a while does not lose a worker's result."""

from __future__ import annotations

import ctypes
from pathlib import Path
from typing import Any

import pytest
from fixtures.interrupted_pipeline import open_pipeline, submit_merge, submit_source

from artisan.operations.examples import DataTransformer
from artisan.orchestration import StepStatus
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.utils.command_supervisor import CLEANUP_SECONDS

pytestmark = pytest.mark.integration


def _stall_first_acceptance(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """Stop every thread of this process while it accepts its next result."""
    pause = ctypes.PyDLL(None).usleep  # A PyDLL call keeps the interpreter lock.
    pause.argtypes = [ctypes.c_uint]
    accept = RetainedCommitter.commit_completed_batch
    stalls = [CLEANUP_SECONDS + 0.5]
    done: list[float] = []

    def commit_completed_batch(
        self: RetainedCommitter, *args: Any, **kwargs: Any
    ) -> Any:
        if stalls:
            seconds = stalls.pop()
            pause(int(seconds * 1e6))
            done.append(seconds)
        return accept(self, *args, **kwargs)

    monkeypatch.setattr(
        RetainedCommitter, "commit_completed_batch", commit_completed_batch
    )
    return done


@pytest.mark.parametrize("units_per_worker", [1, 2])
def test_units_survive_a_stall_while_their_workers_exit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, units_per_worker: int
) -> None:
    with open_pipeline(tmp_path, "stalled") as pipeline:
        source = submit_source(pipeline, "generate", tmp_path)
        source.result()
        stalled = _stall_first_acceptance(monkeypatch)
        result = pipeline.run(
            DataTransformer,
            inputs={"dataset": source.output("datasets")},
            batch_strategy={
                "artifacts_per_unit": 1,
                "units_per_worker": units_per_worker,
            },
        )
        assert stalled
        assert result.status is StepStatus.SUCCEEDED, result.error
        assert result.succeeded_count == 2


def test_a_curator_survives_a_stall_while_its_worker_exits(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with open_pipeline(tmp_path, "stalled") as pipeline:
        source = submit_source(pipeline, "generate", tmp_path)
        source.result()
        stalled = _stall_first_acceptance(monkeypatch)
        result = submit_merge(pipeline, source, "datasets").result()
        assert stalled
        assert result.status is StepStatus.SUCCEEDED, result.error
