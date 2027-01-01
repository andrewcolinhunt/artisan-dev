"""Tests for the module-level list_runs() function in run_history."""

from __future__ import annotations

from pathlib import Path

import polars as pl
import pytest
from fixtures.retained_inspection import commit_observed_execution

from artisan.orchestration import list_runs
from artisan.schemas.execution.storage_config import StorageConfig


@pytest.fixture
def pipeline_env(tmp_path):
    """Tmp paths for delta/staging roots."""
    return {
        "delta": str(tmp_path / "delta"),
        "staging": str(tmp_path / "staging"),
    }


class TestListRuns:
    """Tests for the module-level list_runs() function."""

    def test_list_runs_empty(self, delta_root: Path):
        """Empty Delta root returns empty DataFrame."""
        runs = list_runs(str(delta_root))
        assert isinstance(runs, pl.DataFrame)
        assert len(runs) == 0

    def test_list_runs_single_run(self, pipeline_env: dict[str, str]) -> None:
        """One pipeline produces one row."""
        commit_observed_execution(
            Path(pipeline_env["delta"]), run_id="single-run", success=True
        )

        runs = list_runs(pipeline_env["delta"])
        assert len(runs) == 1
        assert runs["pipeline_run_id"].to_list() == ["single-run"]

    def test_list_runs_with_custom_storage(self, delta_root: Path):
        """Custom StorageConfig is plumbed through correctly."""
        storage = StorageConfig()
        runs = list_runs(str(delta_root), storage=storage)
        assert isinstance(runs, pl.DataFrame)
        assert len(runs) == 0

    def test_list_runs_kwarg_only_storage(self, pipeline_env):
        """`storage` is keyword-only — guard against accidental positional use."""
        with pytest.raises(TypeError):
            list_runs(pipeline_env["delta"], StorageConfig())  # type: ignore[misc]

    def test_list_runs_multiple_runs(self, pipeline_env: dict[str, str]) -> None:
        """Three runs produce three rows with documented columns and ordering."""
        for i in range(3):
            commit_observed_execution(
                Path(pipeline_env["delta"]), run_id=f"run-{i}", success=True
            )

        runs = list_runs(pipeline_env["delta"])
        assert len(runs) == 3

        expected_cols = {
            "pipeline_run_id",
            "run_name",
            "step_count",
            "status",
            "has_failures",
            "started_at",
            "ended_at",
        }
        assert expected_cols.issubset(set(runs.columns))

        started_at = runs["started_at"].to_list()
        assert started_at == sorted(started_at, reverse=True)


class TestPipelineConfigPublic:
    """PipelineConfig is now part of the public artisan.orchestration surface."""

    def test_importable_from_orchestration(self):
        from artisan.orchestration import PipelineConfig

        cfg = PipelineConfig(
            name="x",
            delta_root="/tmp/d",
            staging_root="/tmp/s",
        )
        assert cfg.name == "x"

    def test_pipeline_config_is_in_all(self):
        import artisan.orchestration as orch

        assert "PipelineConfig" in orch.__all__
        assert "list_runs" in orch.__all__


class TestListRunsPublicationAndSort:
    """PublicationExport delegation and deterministic sort tie-breaking."""

    def test_list_runs_supports_publication_export_and_path(
        self, tmp_path: Path
    ) -> None:
        from fixtures.retained_inspection import commit_inspection_attempt

        from artisan.schemas import CSVArtifact
        from artisan.storage import ArtifactStore, export_publication

        delta = tmp_path / "delta"
        artifact = CSVArtifact.draft(b"value\n1\n", "data.csv", 0).finalize()
        commit_inspection_attempt(delta, run_id="run-1", outputs={"data": [artifact]})
        commit_inspection_attempt(delta, run_id="run-2", outputs={"data": [artifact]})

        expected = list_runs(str(delta))
        publication = export_publication(
            ArtifactStore(str(delta)), tmp_path / "bundle", redact=()
        )

        assert list_runs(publication).equals(expected)
        assert list_runs(publication.directory).equals(expected)
        assert list_runs(str(publication.directory)).equals(expected)
        assert list_runs(f"file://{publication.directory}").equals(expected)

    def test_summarize_runs_deterministic_sort_ties_and_nulls_last(self) -> None:
        from datetime import UTC, datetime

        from artisan.orchestration.engine.retained_run_status import _summarize_runs
        from artisan.schemas.orchestration.step_lifecycle import StepStatus
        from artisan.schemas.orchestration.step_state import StepState

        t1 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
        t2 = datetime(2026, 1, 2, 12, 0, 0, tzinfo=UTC)

        def _state(run_id: str, step_run_id: str, ts: datetime) -> StepState:
            return StepState(
                step_run_id=step_run_id,
                step_spec_id="spec",
                pipeline_run_id=run_id,
                step_number=0,
                step_name="step0",
                status=StepStatus.SUCCEEDED,
                state_sequence=2,
                operation_class="synthetic.Op",
                params_json="{}",
                input_refs_json="{}",
                compute_backend="local",
                compute_options_json="{}",
                total_count=1,
                succeeded_count=1,
                failed_count=0,
                timestamp=ts,
                duration_seconds=1.0,
                output_roles=frozenset(),
                output_types={},
            )

        states = [
            _state("run-null-b", "1" * 32, t2),
            _state("run-tie-b", "2" * 32, t1),
            _state("run-tie-a", "3" * 32, t1),
            _state("run-newest", "4" * 32, t2),
            _state("run-null-a", "5" * 32, t2),
        ]
        # Only non-null runs have a PENDING row so started_at is null for run-null-*
        rows = pl.DataFrame(
            [
                {
                    "pipeline_run_id": "run-tie-b",
                    "status": StepStatus.PENDING.value,
                    "timestamp": t1,
                },
                {
                    "pipeline_run_id": "run-tie-a",
                    "status": StepStatus.PENDING.value,
                    "timestamp": t1,
                },
                {
                    "pipeline_run_id": "run-newest",
                    "status": StepStatus.PENDING.value,
                    "timestamp": t2,
                },
                {
                    "pipeline_run_id": "run-null-b",
                    "status": StepStatus.SUCCEEDED.value,
                    "timestamp": t2,
                },
                {
                    "pipeline_run_id": "run-null-a",
                    "status": StepStatus.SUCCEEDED.value,
                    "timestamp": t2,
                },
            ]
        )

        summarized = _summarize_runs(rows, states)
        assert summarized["pipeline_run_id"].to_list() == [
            "run-newest",
            "run-tie-a",
            "run-tie-b",
            "run-null-a",
            "run-null-b",
        ]

    def test_list_runs_rejects_remote_root(self) -> None:
        with pytest.raises(ValueError, match="Remote pipeline store"):
            list_runs("s3://bucket/delta")
