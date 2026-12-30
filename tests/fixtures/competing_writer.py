"""A pipeline process that stops at a chosen moment while another writer starts."""

from __future__ import annotations

import fcntl
import json
import os
import select
import subprocess
import sys
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from artisan.operations.examples import Wait
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.writer_lock import WRITER_LOCK_PATH
from fixtures.interrupted_pipeline import (
    open_pipeline,
    submit_group,
    submit_source,
)

_DEADLINE_SECONDS = 60


@contextmanager
def competing_writer(
    root: Path, moment: str
) -> Iterator[tuple[subprocess.Popen[str], dict[str, Any]]]:
    """Run a pipeline in its own process until it reaches one moment.

    Yields:
        The paused process and what it reported: its run and process identities.
        Writing a line to its standard input lets it continue.
    """
    process = subprocess.Popen(
        [sys.executable, "-m", "fixtures.competing_writer", str(root), moment],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
        env={**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[1])},
    )
    assert process.stdout is not None
    try:
        readable, _, _ = select.select([process.stdout], [], [], _DEADLINE_SECONDS)
        assert readable, "The competing pipeline did not reach its pause"
        yield process, json.loads(process.stdout.readline())
    finally:
        process.kill()
        process.communicate()


def is_locked(root: Path) -> bool:
    """Whether another process would be refused, asked through a separate opening."""
    with (root / "delta" / WRITER_LOCK_PATH).open("rb+") as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
    return False


def _pause(run_id: str) -> None:
    print(json.dumps({"run_id": run_id, "pid": os.getpid()}), flush=True)
    sys.stdin.readline()


def _pause_before_writing_artifacts(run_id: str) -> None:
    paused = False

    def checkpoint(stage: str, _table_path: str | None) -> None:
        nonlocal paused
        if stage == "phase1_files" and not paused:
            paused = True
            _pause(run_id)

    RetainedCommitter._checkpoint = staticmethod(checkpoint)


def _pause_before_group_claim(run_id: str) -> None:
    calls = 0

    def checkpoint(stage: str, _table_path: str | None) -> None:
        nonlocal calls
        if stage == "phase3_provenance":
            calls += 1
            if calls == 2:
                _pause(run_id)

    RetainedCommitter._checkpoint = staticmethod(checkpoint)


def _pause_after_group_claim(run_id: str) -> None:
    calls = 0

    def checkpoint(stage: str, _table_path: str | None) -> None:
        nonlocal calls
        if stage == "phase4_units":
            calls += 1
            if calls == 2:
                _pause(run_id)

    RetainedCommitter._checkpoint = staticmethod(checkpoint)


def _pause_before_second_step_row(run_id: str) -> None:
    append_step = RetainedCommitter.append_step_row
    reached = 0

    def pausing_append(self: RetainedCommitter, row: dict[str, Any]) -> None:
        nonlocal reached
        reached += 1
        if reached == 2:
            _pause(run_id)
        append_step(self, row)

    RetainedCommitter.append_step_row = pausing_append  # type: ignore[method-assign]


def main() -> None:
    root, moment = Path(sys.argv[1]), sys.argv[2]
    with open_pipeline(root, "first") as pipeline:
        run_id = pipeline.config.pipeline_run_id
        if moment == "commit":
            _pause_before_writing_artifacts(run_id)
            submit_source(pipeline, "generate", root).result()
        elif moment.startswith("step row of "):
            _pause_before_second_step_row(run_id)
            source = moment.removeprefix("step row of ")
            result = submit_source(pipeline, source, root).result()
            print(json.dumps({"status": result.status, "error": result.error}))
        elif moment.endswith("group claim"):
            if moment.startswith("before"):
                _pause_before_group_claim(run_id)
            else:
                _pause_after_group_claim(run_id)
            source = submit_source(pipeline, "generate", root)
            result = submit_group(pipeline, source).result()
            print(json.dumps({"status": result.status, "error": result.error}))
        elif moment == "worker":
            step = pipeline.submit(Wait, params={"duration": 600})
            while not step.dispatched_attempts():
                time.sleep(0.05)
            _pause(run_id)
        else:
            _pause(run_id)


if __name__ == "__main__":
    main()
