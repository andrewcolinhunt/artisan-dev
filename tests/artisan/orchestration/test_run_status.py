"""Tests for the run_status composite reader and step-number resolution."""

from __future__ import annotations

from pathlib import Path

import pytest
from fixtures.retained_inspection import commit_inspection_attempt
from fixtures.store_format import publish_test_store
from fsspec.implementations.local import LocalFileSystem

from artisan.errors import IncompatibleStoreError
from artisan.orchestration.run_status import RunStatus, resolve_step_number, run_status
from artisan.schemas.orchestration.step_lifecycle import StepStatus


def _seed_steps(root: Path, run_id: str, steps: list[tuple[int, str, str]]) -> None:
    """Publish actual finite attempts for each requested lifecycle result."""
    for number, name, status in steps:
        commit_inspection_attempt(
            root, run_id=run_id, number=number, name=name, status=status
        )


class TestRunStatus:
    def test_rollup_and_steps(self, tmp_path) -> None:
        _seed_steps(
            tmp_path,
            "run-x",
            [(1, "generate", "succeeded"), (2, "transform", "succeeded")],
        )
        status = run_status(str(tmp_path), "run-x")
        assert isinstance(status, RunStatus)
        assert status.pipeline_run_id == "run-x"
        assert status.step_count == 2
        assert status.status == StepStatus.SUCCEEDED
        assert status.has_failures is False
        assert status.started_at is not None
        assert [s.step_name for s in status.steps] == ["generate", "transform"]
        assert all(s.status == StepStatus.SUCCEEDED for s in status.steps)

    def test_failed_step_surfaces(self, tmp_path) -> None:
        _seed_steps(
            tmp_path,
            "run-f",
            [(1, "generate", "succeeded"), (2, "boom", "failed")],
        )
        status = run_status(str(tmp_path), "run-f")
        by_name = {s.step_name: s.status for s in status.steps}
        assert by_name["boom"] == StepStatus.FAILED
        assert status.has_failures is True

    def test_failed_state_surfaces_without_reader_reclassification(
        self, tmp_path
    ) -> None:
        """Readers expose the authoritative failed state directly."""
        _seed_steps(
            tmp_path,
            "run-c",
            [(1, "generate", "succeeded"), (2, "transform", "failed")],
        )
        status = run_status(str(tmp_path), "run-c")
        by_name = {s.step_name: s.status for s in status.steps}
        assert by_name["transform"] == StepStatus.FAILED
        assert by_name["generate"] == StepStatus.SUCCEEDED
        assert status.status == StepStatus.FAILED
        assert status.has_failures is True

    def test_partial_state_surfaces_directly(self, tmp_path) -> None:
        """A mixed-count terminal step exposes partial without derivation."""
        _seed_steps(
            tmp_path,
            "run-p",
            [(1, "transform", "partial")],
        )
        status = run_status(str(tmp_path), "run-p")
        assert status.steps[0].status == StepStatus.PARTIAL
        assert status.status == StepStatus.PARTIAL
        assert status.has_failures is True

    def test_retried_succeeded_step_retains_has_failures(self, tmp_path) -> None:
        """A later succeeded step does not mask an earlier failed/partial step."""
        _seed_steps(
            tmp_path,
            "run-retry",
            [
                (0, "generate", "succeeded"),
                (1, "transform", "failed"),
                (2, "transform", "succeeded"),
            ],
        )
        status = run_status(str(tmp_path), "run-retry")
        assert status.status == StepStatus.SUCCEEDED
        assert status.has_failures is True
        assert status.run_name is None

    def test_unknown_run_is_empty(self, tmp_path) -> None:
        _seed_steps(tmp_path, "run-x", [(1, "generate", "succeeded")])
        status = run_status(str(tmp_path), "nope")
        assert status.steps == []
        assert status.status is None
        assert status.run_name is None
        assert status.has_failures is False
        assert status.step_count == 0

    def test_missing_store_manifest_raises(self, tmp_path) -> None:
        with pytest.raises(IncompatibleStoreError, match="no manifest"):
            run_status(str(tmp_path / "missing"), "run-x")

    def test_supports_publication_export_and_path(self, tmp_path: Path) -> None:
        from artisan.schemas import CSVArtifact
        from artisan.storage import ArtifactStore, export_publication

        delta = tmp_path / "delta"
        artifact = CSVArtifact.draft(b"value\n1\n", "data.csv", 0).finalize()
        commit_inspection_attempt(
            delta,
            run_id="run-pub",
            number=0,
            name="generate",
            outputs={"data": [artifact]},
        )
        expected = run_status(str(delta), "run-pub")
        publication = export_publication(
            ArtifactStore(str(delta)), tmp_path / "bundle", redact=()
        )

        assert run_status(publication, "run-pub") == expected
        assert run_status(publication.directory, "run-pub") == expected
        assert run_status(str(publication.directory), "run-pub") == expected
        assert run_status(f"file://{publication.directory}", "run-pub") == expected

    def test_resumed_failed_then_succeeded_run_status_and_finalize(
        self, tmp_path: Path
    ) -> None:
        from fixtures.failure_ops import FailExecute

        from artisan.operations.examples import DataGenerator
        from artisan.orchestration import PipelineManager, list_runs
        from artisan.storage import ArtifactStore, export_publication

        delta = tmp_path / "delta"
        staging = tmp_path / "staging"
        working = tmp_path / "work"

        with PipelineManager.create(
            "retry_demo",
            str(delta),
            str(staging),
            working_root=str(working),
            display=False,
        ) as pipeline:
            run_id = pipeline.pipeline_run_id
            pipeline.run(FailExecute, name="transform")

        with PipelineManager.resume(
            str(delta),
            str(staging),
            pipeline_run_id=run_id,
            working_root=str(working),
            display=False,
        ) as resumed:
            resumed.run(DataGenerator, params={"count": 1, "seed": 1}, name="transform")
            summary = resumed.finalize()

        assert summary["overall_success"] is False
        assert [s["step_name"] for s in summary["steps"]] == ["transform", "transform"]

        st = run_status(delta, run_id)
        assert st.run_name == "retry_demo"
        assert st.status == StepStatus.SUCCEEDED
        assert st.has_failures is True
        assert [s.step_name for s in st.steps] == ["transform", "transform"]

        runs_df = list_runs(delta)
        row = runs_df.row(0, named=True)
        assert row["run_name"] == "retry_demo"
        assert row["status"] == "succeeded"
        assert row["has_failures"] is True

        pub = export_publication(ArtifactStore(str(delta)), tmp_path / "pub", redact=())
        assert run_status(pub, run_id) == st
        assert list_runs(pub).equals(runs_df)

    def test_rejects_remote_root(self) -> None:
        with pytest.raises(ValueError, match="Remote pipeline store"):
            run_status("s3://bucket/delta", "run-x")


class TestResolveStepNumber:
    def test_resolves_known_step(self, tmp_path) -> None:
        _seed_steps(
            tmp_path,
            "run-x",
            [(1, "generate", "succeeded"), (2, "transform", "succeeded")],
        )
        assert resolve_step_number(str(tmp_path), "run-x", "transform") == 2

    def test_unknown_step_returns_none(self, tmp_path) -> None:
        _seed_steps(tmp_path, "run-x", [(1, "generate", "succeeded")])
        assert resolve_step_number(str(tmp_path), "run-x", "nope") is None

    def test_empty_steps_table_returns_none(self, tmp_path) -> None:
        publish_test_store(str(tmp_path), LocalFileSystem())
        assert resolve_step_number(str(tmp_path), "run-x", "generate") is None
