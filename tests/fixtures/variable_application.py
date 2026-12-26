"""Operations that a test installs beside Artisan, so that fresh workers import them."""

from __future__ import annotations

import os
import sys
from collections.abc import Mapping
from dataclasses import replace
from typing import Any, ClassVar

import polars as pl
from pydantic import Field, RootModel, SecretStr

from artisan.execution.local_software import local_software
from artisan.operations.base import OperationDefinition
from artisan.operations.examples import DataGenerator
from artisan.orchestration.runners import LocalRunner
from artisan.schemas.execution.curator_result import ArtifactResult
from artisan.schemas.specs.input_models import ExecuteInput
from artisan.storage.core.artifact_store import ArtifactStore

SECRET = "synthetic-private-token-0001"
SCHEDULER_ENV = {
    "SLURM_PROCID": "0",
    "SLURM_NTASKS": "1",
    "EXAMPLE_API_TOKEN": SECRET,
}
PUBLIC_ENV = ("SLURM_PROCID", "SLURM_NTASKS")


class SchedulerRunner(LocalRunner):
    """Add variables at launch, as a provider for a batch scheduler does."""

    def launch(self, assignments: Any, *, software: Any, dispatch: Any) -> Any:
        dispatch = replace(
            dispatch, runtime_env=SCHEDULER_ENV, public_runtime_env=PUBLIC_ENV
        )
        return super().launch(assignments, software=software, dispatch=dispatch)

    def launch_curator(self, curator: Any, *, software: Any, dispatch: Any) -> Any:
        dispatch = replace(
            dispatch, runtime_env=SCHEDULER_ENV, public_runtime_env=PUBLIC_ENV
        )
        return super().launch_curator(curator, software=software, dispatch=dispatch)


def message() -> str:
    """Combine numbers and a path with the only value that is private."""
    private = os.environ["EXAMPLE_API_TOKEN"]
    return f"parallel=false part 1 of 10 in /root/run1/part-01.csv: {private}"


class RaisesInCreator(DataGenerator):
    name = "raises_in_creator"

    def execute_function(self, inputs: ExecuteInput) -> Any:
        raise RuntimeError(message())


class ExitsInCurator(OperationDefinition):
    name: ClassVar[str] = "exits_in_curator"

    def execute_curator(
        self,
        inputs: Mapping[str, pl.DataFrame],
        step_number: int,
        artifact_store: ArtifactStore,
    ) -> ArtifactResult:
        sys.exit(message())


class RaisesInCallback(DataGenerator):
    name = "raises_in_callback"

    def execute_function(self, inputs: ExecuteInput) -> Any:
        msg = f"{message()} {local_software().public_runtime_env}"
        raise RuntimeError(msg)


class SecretLabel(RootModel[str]):
    root: str = SECRET


class SecretInSchema(DataGenerator):
    name = "secret_in_schema"

    class Params(DataGenerator.Params):
        label: SecretLabel = Field(default=SecretLabel("public"), description="Label.")

    params: Params = Params()


class SecretParameters(DataGenerator):
    name = "secret_parameters"

    class Params(DataGenerator.Params):
        key: SecretStr = Field(default=SecretStr(""), description="Declared secret.")
        api_token: str = Field(default="", description="Named secret.")

    params: Params = Params()
