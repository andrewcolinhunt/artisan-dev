"""A streamed curator with large payloads, installed so that workers import it."""

from __future__ import annotations

import base64
import random
from collections.abc import Iterator, Mapping
from enum import StrEnum
from typing import ClassVar

import polars as pl
from pydantic import BaseModel, Field

from artisan.operations.base import OperationDefinition
from artisan.operations.base.store_access import store_free
from artisan.schemas import (
    ArtifactEmission,
    ArtifactStreamResult,
    CSVArtifact,
    MetricArtifact,
    OutputSpec,
)
from artisan.storage.core.artifact_store import ArtifactStore


def payload_emissions(count: int, size: int, offset: int) -> Iterator[ArtifactEmission]:
    """Generate one draft at a time from distinct synthetic seeds."""
    for kind in ("csv", "metric"):
        for seed in range(offset, offset + count):
            value = base64.b64encode(random.Random(seed).randbytes(size * 3 // 4))
            artifact = (
                CSVArtifact.draft(
                    b"value\n"
                    + b"\n".join(
                        value[start : start + 64 * 1024]
                        for start in range(0, len(value), 64 * 1024)
                    )
                    + b"\n",
                    f"csv-{seed}.csv",
                )
                if kind == "csv"
                else MetricArtifact.draft(
                    {"value": value.decode()}, f"metric-{seed}.json"
                )
            )
            yield ArtifactEmission(role=kind, artifact=artifact, sources={})


class StreamPayloads(OperationDefinition):
    """Generate bounded drafts; no process retains the entire stream."""

    name = "memory_payloads"

    class OutputRole(StrEnum):
        csv = "csv"
        metric = "metric"

    inputs: ClassVar[dict] = {}
    outputs: ClassVar[dict[str, OutputSpec]] = {
        kind: OutputSpec(artifact_type=kind, derives_from={"inputs": []})
        for kind in ("csv", "metric")
    }

    class Params(BaseModel):
        """Synthetic payload count and size, not execution software configuration."""

        count: int = Field(description="Rows per type.")
        size: int = Field(description="Decoded payload bytes per row.")
        offset: int = Field(default=0, description="Distinct synthetic content seeds.")

    params: Params

    @store_free
    def execute_curator(
        self,
        inputs: Mapping[str, pl.DataFrame],
        step_number: int,
        artifact_store: ArtifactStore,
    ) -> ArtifactStreamResult:
        return ArtifactStreamResult(
            items=payload_emissions(
                self.params.count, self.params.size, self.params.offset
            )
        )
