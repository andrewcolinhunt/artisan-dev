"""Operations that a test installs beside Artisan, so that fresh workers import them."""

from __future__ import annotations

import os
from typing import Any

from pydantic import Field, RootModel, SecretStr

from artisan.operations.examples import DataGenerator
from artisan.schemas.specs.input_models import ExecuteInput

SECRET = "synthetic-private-token-0001"


def message() -> str:
    """Combine numbers and a path with the only value that is private."""
    private = os.environ["EXAMPLE_API_TOKEN"]
    return f"parallel=false part 1 of 10 in /root/run1/part-01.csv: {private}"


class RaisesInCreator(DataGenerator):
    name = "raises_in_creator"

    def execute_function(self, inputs: ExecuteInput) -> Any:
        raise RuntimeError(message())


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
