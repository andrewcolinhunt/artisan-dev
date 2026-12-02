"""Report the actual worker and command interpreters and their configured results."""

from __future__ import annotations

import json
import os
import sys
from enum import StrEnum
from pathlib import Path
from typing import Any, ClassVar
from unittest.mock import patch

from pydantic import BaseModel, Field

from artisan.execution import run_operation
from artisan.operations.base import OperationDefinition
from artisan.operations.examples import DataGenerator
from artisan.schemas import (
    ArtifactResult,
    Environment,
    MetricArtifact,
    OutputSpec,
    ToolSpec,
)
from artisan.schemas.specs.input_models import PostprocessInput, PreprocessInput


def generated_count(seed: int, work: Path) -> int:
    result = run_operation(
        DataGenerator, selection_key="generator", params={"seed": seed}, work_dir=work
    )
    return len(result.artifacts["datasets"])


class ConfiguredCommand(OperationDefinition):
    name = "prepared_configured_command"
    calls_operations = True

    class OutputRole(StrEnum):
        metrics = "metrics"

    outputs: ClassVar = {
        "metrics": OutputSpec(artifact_type="metric", derives_from={"inputs": []})
    }
    tool: ToolSpec = ToolSpec(executable="python")

    class Params(BaseModel):
        manifest: str = Field(description="Pixi manifest for the command interpreter.")

    params: Params

    def model_post_init(self, _context: Any) -> None:
        self.environment = Environment.from_pixi(
            Path(self.params.manifest), name="worker"
        )

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        assert inputs.preprocess_dir is not None
        return {"worker_count": generated_count(0, Path(inputs.preprocess_dir))}

    def execute_command(self, inputs: dict[str, Any]) -> list[str]:
        return [
            *self.tool.parts(),
            "-I",
            "-m",
            "prepared_local_application.configured_command",
            str(inputs["worker_count"]),
        ]

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        path = next(Path(p) for p in inputs.file_outputs if p.endswith("result.json"))
        values = {
            **json.loads(path.read_text()),
            "worker_python": sys.executable,
            "worker_pid": os.getpid(),
        }
        return ArtifactResult(
            artifacts={"metrics": [MetricArtifact.draft(values, path.name)]},
            lineage={"metrics": []},
        )


if __name__ == "__main__":
    with patch(
        "artisan.execution.local_execution.select_local_software",
        side_effect=AssertionError("Configured call looked up software"),
    ):
        counts = [generated_count(seed, Path.cwd()) for seed in (1, 2)]
    Path("result.json").write_text(
        json.dumps(
            {
                "command_python": sys.executable,
                "command_pid": os.getpid(),
                "command_counts": counts,
                "worker_count": int(sys.argv[1]),
            }
        )
    )
