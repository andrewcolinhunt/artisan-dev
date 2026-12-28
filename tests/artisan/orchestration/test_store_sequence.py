"""A store whose commits or step rows are not numbered correctly is refused."""

from __future__ import annotations

from pathlib import Path

import pytest
from deltalake import DeltaTable
from fixtures.composition_operations import Transform, structure
from fixtures.pipeline_store import pipeline_store
from fixtures.retained_pipeline import NativePipelineRunner

from artisan.errors import PersistenceIntegrityError, StoreIntegrityError
from artisan.orchestration.pipeline_manager import PipelineManager
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.storage.core.step_history import read_step_history


@pytest.mark.parametrize(
    ("table", "number", "message"),
    [
        ("logical_commits", "1", "same store sequence number"),
        ("logical_commits", "NULL", "control rows are inconsistent"),
        ("steps", "NULL", "either a commit or its own store sequence number"),
    ],
)
def test_a_store_with_a_broken_sequence_is_refused(
    tmp_path: Path, table: str, number: str, message: str
) -> None:
    with PipelineManager.create(
        "sequence", str(tmp_path / "store"), str(tmp_path / "staging")
    ) as pipeline:
        committer = pipeline_store(pipeline)
        pipeline.runner = NativePipelineRunner(committer)
        source = pipeline.run(
            Transform, inputs={"structure": [structure(1)]}, params={"add": 0}
        )
        assert source.status == StepStatus.SUCCEEDED
    DeltaTable(str(tmp_path / "store/orchestration" / table)).update(
        predicate="store_sequence IS NOT NULL", updates={"store_sequence": number}
    )
    with (
        pytest.raises((StoreIntegrityError, PersistenceIntegrityError), match=message),
        committer._read_snapshot() as read,
    ):
        read_step_history(read)
