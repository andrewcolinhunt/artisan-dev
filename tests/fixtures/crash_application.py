"""Units that end their own worker, in a module that a test installs beside Artisan."""

from __future__ import annotations

import ctypes
import json
import os
import signal
import sys
import threading
import time
from collections.abc import Callable
from enum import StrEnum, auto
from pathlib import Path
from typing import Any, ClassVar, Literal
from uuid import uuid4

from pydantic import BaseModel

from artisan.operations.base import OperationDefinition
from artisan.operations.examples import DataGenerator
from artisan.orchestration import PipelineManager
from artisan.orchestration.engine.current_outputs import read_current_step_outputs
from artisan.schemas import (
    ArtifactResult,
    CSVArtifact,
    ExecuteInput,
    InputSpec,
    OutputSpec,
    PostprocessInput,
    PreprocessInput,
)
from artisan.storage.io.retained_store import open_configured_store
from artisan.utils.external_tools import run_command

type Units = tuple[int, ...] | Literal["all"]


class _HostCommand:
    """Run one host command under the unit's command owner."""

    def __init__(self, scope: Literal["process_group", "external"]) -> None:
        self.cancellation_scope = scope

    def wrap_command(self, command: list[str], cwd: str | None = None) -> list[str]:
        return list(command)

    def prepare_env(self) -> dict[str, str]:
        return {"PATH": os.defpath}


class Unstable(OperationDefinition):
    """Copy one dataset per unit. Selected units wait, and selected units crash."""

    name = "unstable"

    class InputRole(StrEnum):
        dataset = auto()

    class OutputRole(StrEnum):
        copy = auto()

    inputs: ClassVar[dict[str, InputSpec]] = {
        InputRole.dataset: InputSpec(artifact_type="csv", materialize=False)
    }
    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.copy: OutputSpec(
            artifact_type="csv", derives_from={"inputs": ["dataset"]}
        )
    }

    class Params(BaseModel):
        """Which units misbehave, and how.

        Attributes:
            order: Dataset IDs in unit order, so that an operation knows its unit.
            starts: Directory that receives one record per unit start.
            crash: Units that end their worker.
            mode: How a crashing unit ends.
            wait: Units that wait before they crash or finish.
            seconds: How long a waiting unit waits.
            wait_in: What a waiting unit runs. A stubborn unit ignores SIGTERM, and a
                leftover thread outlives its unit.
        """

        order: tuple[str, ...]
        starts: str
        crash: Units = ()
        mode: Literal["raise", "segfault", "exit", "exit_zero", "kill"] = "exit"
        wait: Units = ()
        seconds: float = 0.0
        wait_in: Literal[
            "python", "stubborn", "leftover_thread", "command", "external_command"
        ] = "python"

    params: Params

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        (artifact,) = inputs.input_artifacts["dataset"]
        return {
            "id": artifact.artifact_id,
            "content": artifact.content,
        }

    def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
        unit = self.params.order.index(inputs.inputs["id"])
        record = Path(self.params.starts) / uuid4().hex
        record.write_text(json.dumps({"unit": unit, "pid": os.getpid()}))
        record.rename(record.with_suffix(".json"))
        if self.params.wait == "all" or unit in self.params.wait:
            self._wait()
        if self.params.crash == "all" or unit in self.params.crash:
            self._crash()
        return dict(inputs.inputs)

    def _wait(self) -> None:
        if self.params.wait_in == "leftover_thread":
            threading.Thread(target=time.sleep, args=(self.params.seconds,)).start()
            return
        if self.params.wait_in == "stubborn":
            signal.signal(signal.SIGTERM, signal.SIG_IGN)
        if self.params.wait_in in {"python", "stubborn"}:
            time.sleep(self.params.seconds)
            return
        scope = "external" if self.params.wait_in.startswith("ext") else "process_group"
        run_command(_HostCommand(scope), ["sleep", str(self.params.seconds)])

    def _crash(self) -> None:
        if self.params.mode == "raise":
            msg = "ordinary Python failure"
            raise ValueError(msg)
        secret = os.environ.get("EXAMPLE_API_TOKEN", "")
        os.write(2, b"\xff is not text\nnative library gave up, token ")
        os.write(2, f"{secret}\n".encode())
        if self.params.mode == "segfault":
            ctypes.string_at(0)
        if self.params.mode == "kill":
            os.kill(os.getpid(), signal.SIGKILL)
        os._exit(0 if self.params.mode == "exit_zero" else 7)

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        result = ArtifactResult()
        source = {key: values[0] for key, values in inputs.memory_outputs.items()}
        result.add_artifact(
            "copy",
            CSVArtifact.draft(
                content=source["content"],
                original_name=f"{source['id']}.csv",
                step_number=inputs.step_number,
            ),
            sources={"dataset": [source["id"]]},
        )
        return result


class UnstableRun:
    """One pipeline over ``count`` datasets, with a record of every unit start."""

    def __init__(self, count: int) -> None:
        self.root = Path(sys.argv[1])
        self.starts_root = self.root / "starts"
        self.starts_root.mkdir()
        self.working_root = self.root / "working"
        self.pipeline = PipelineManager.create(
            "crash",
            str(self.root / "delta"),
            str(self.root / "staging"),
            working_root=str(self.working_root),
        )
        self.datasets = self.pipeline.run(DataGenerator, params={"count": count})
        config = self.pipeline.config
        store = open_configured_store(
            config.delta_root, files_root=config.files_root, storage=config.storage
        )
        (role,) = read_current_step_outputs(store, self.datasets.step_run_id)
        self.order = tuple(item.artifact.artifact_id for item in role.occurrences)

    def submit(
        self, *, workers: int, pack: int = 1, params: Any, **options: Any
    ) -> Any:
        return self.pipeline.submit(
            Unstable,
            inputs={"dataset": self.datasets.output("datasets")},
            params={
                "order": self.order,
                "starts": str(self.starts_root),
                **params,
            },
            batch_strategy={"max_workers": workers, "units_per_worker": pack},
            **options,
        )

    def starts(self) -> list[dict[str, int]]:
        return [
            json.loads(item.read_text()) for item in self.starts_root.glob("*.json")
        ]

    def attempt(self, future: Any, unit: int) -> Any:
        """Return the identity that ``cancel_unit`` needs."""
        (selected,) = (
            attempt
            for attempt in future.dispatched_attempts()
            if attempt.assignment.unit_index == unit
        )
        return selected

    def workers(self) -> set[int]:
        """Return the running pack workers of this pipeline."""
        return processes("artisan.execution.local_packing", str(self.working_root))

    def report(self, future: Any, **more: Any) -> None:
        """Print what the test compares, once the step and its workers are done."""
        result = future.result()
        attempts = {attempt.attempt for attempt in future.dispatched_attempts()}
        summary = {
            "run": self.pipeline.config.pipeline_run_id,
            "status": result.status,
            "cancellation": result.cancellation_status,
            "succeeded": result.succeeded_count,
            "failed": result.failed_count,
            "error": result.error,
            "attempts": sorted(attempts),
            "ownership": self.pipeline.ownership_state(),
            "starts": self.starts(),
            "workers": sorted(self.workers()),
        }
        print(json.dumps({**summary, **more}))


def processes(program: str, argument: str) -> set[int]:
    """Return the processes that run ``program`` with this argument, or below it."""
    found = set()
    for process in Path("/proc").glob("[0-9]*"):
        try:
            command = (process / "cmdline").read_bytes().decode().split("\0")
        except OSError:
            continue
        if program in command and any(
            item == argument or item.startswith(f"{argument}/") for item in command
        ):
            found.add(int(process.name))
    return found


def wait_for[T](condition: Callable[[], T], seconds: float = 60) -> T:
    """Poll until ``condition`` returns something true."""
    deadline = time.monotonic() + seconds
    while not (value := condition()):
        if time.monotonic() >= deadline:
            msg = "The expected state was not reached"
            raise TimeoutError(msg)
        time.sleep(0.005)
    return value
