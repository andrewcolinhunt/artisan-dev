"""A curator that does not declare how it reads the store."""

from __future__ import annotations

from collections.abc import Mapping
from enum import StrEnum
from typing import ClassVar

import polars as pl

from artisan.operations.base import OperationDefinition
from artisan.schemas.execution.curator_result import PassthroughResult
from artisan.schemas.specs.input_spec import InputSpec
from artisan.schemas.specs.output_spec import OutputSpec
from artisan.storage.core.artifact_store import ArtifactStore


class ReadLinks(OperationDefinition):
    """Pass the inputs on after reading every link in the store."""

    name = "test_read_links"

    class InputRole(StrEnum):
        items = "items"

    class OutputRole(StrEnum):
        items = "items"

    inputs: ClassVar = {"items": InputSpec(artifact_type="any")}
    outputs: ClassVar = {"items": OutputSpec(artifact_type="any", required=False)}
    hydrate_inputs: ClassVar[bool] = False
    independent_input_streams: ClassVar[bool] = True

    def execute_curator(
        self,
        inputs: Mapping[str, pl.DataFrame],
        step_number: int,
        artifact_store: ArtifactStore,
    ) -> PassthroughResult:
        del step_number
        artifact_store.provenance.load_backward_map()
        items = inputs["items"]["artifact_id"].to_list()
        return PassthroughResult(passthrough={"items": items})
