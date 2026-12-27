"""The rules of ``Filter`` on a fixed view, installed so that workers import it."""

from __future__ import annotations

from collections.abc import Mapping

import polars as pl

from artisan.operations.base.store_access import store_view
from artisan.operations.curator import Filter
from artisan.schemas.execution.curator_result import PassthroughResult
from artisan.storage.core.artifact_store import ArtifactStore


class ViewingFilter(Filter):
    """Select like ``Filter``, from the store as it was when the step was admitted."""

    name = "viewing_filter"

    @store_view
    def execute_curator(
        self,
        inputs: Mapping[str, pl.DataFrame],
        step_number: int,
        artifact_store: ArtifactStore,
    ) -> PassthroughResult:
        return super().execute_curator(inputs, step_number, artifact_store)
