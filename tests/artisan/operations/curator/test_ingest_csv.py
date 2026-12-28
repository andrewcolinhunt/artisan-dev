"""Unit tests for the IngestCSV curator operation.

Tests cover:
1. Basic file ingestion via execute_curator
2. Multiple file processing
3. Error handling (empty input)
4. external_path propagation
5. Class attributes (name, description, input/output specs)

Note: IngestCSV emits draft CSVArtifacts through ArtifactStreamResult.
"""

from __future__ import annotations

from unittest.mock import Mock

import polars as pl
import pytest
from fixtures.csv import make_csv
from fsspec.implementations.local import LocalFileSystem

from artisan.operations.curator import IngestCSV
from artisan.schemas.artifact import FileRefArtifact
from artisan.schemas.execution.artifact_result import ArtifactStreamResult
from artisan.utils.hashing import compute_content_digest


def _df(ids: list[str]) -> pl.DataFrame:
    return pl.DataFrame({"artifact_id": ids})


def make_file_ref(
    path: str,
    step_number: int = 0,
    original_name: str | None = None,
    extension: str | None = None,
) -> FileRefArtifact:
    """Helper to create a finalized FileRefArtifact for testing."""
    from pathlib import Path as P

    if original_name is None:
        original_name = P(path).stem
    if extension is None:
        extension = P(path).suffix
    content = P(path).read_bytes()
    return FileRefArtifact.draft(
        path=path,
        content_hash=compute_content_digest(content),
        size_bytes=len(content),
        step_number=step_number,
        original_name=original_name,
        extension=extension,
    ).finalize()


def _mock_store_with_refs(file_refs: list[FileRefArtifact]) -> Mock:
    store = Mock()
    store.filesystem = LocalFileSystem()
    store.get_artifacts_by_type.return_value = {fr.artifact_id: fr for fr in file_refs}
    return store


class TestIngestCSVBasicExecution:
    """Tests for basic IngestCSV execute_curator() execution."""

    def test_should_ingest_single_csv_file(self, tmp_path):
        """Test should successfully ingest a single CSV file."""
        content = make_csv(rows=3, seed=42)
        path = tmp_path / "data.csv"
        path.write_bytes(content)

        file_ref = make_file_ref(str(path))

        op = IngestCSV()
        store = _mock_store_with_refs([file_ref])
        result = op.execute_curator(
            inputs={"file": _df([file_ref.artifact_id])},
            step_number=0,
            artifact_store=store,
        )

        assert isinstance(result, ArtifactStreamResult)
        emissions = list(result.items)
        assert len(emissions) == 1
        assert emissions[0].role == "csv"
        assert emissions[0].sources == {"file": [file_ref.artifact_id]}

        artifact = emissions[0].artifact
        assert artifact.content == content
        assert artifact.original_name == "data"
        assert artifact.extension == ".csv"
        assert artifact.size_bytes == len(content)
        assert artifact.is_draft
        assert artifact.columns == ["id", "x", "y", "z", "score"]
        assert artifact.row_count == 3

    def test_should_ingest_multiple_csv_files(self, tmp_path):
        """Test should successfully ingest multiple CSV files."""
        files = []
        for i in range(3):
            content = make_csv(rows=5, seed=100 + i)
            path = tmp_path / f"data_{i}.csv"
            path.write_bytes(content)
            files.append(make_file_ref(str(path)))

        op = IngestCSV()
        store = _mock_store_with_refs(files)
        result = op.execute_curator(
            inputs={"file": _df([f.artifact_id for f in files])},
            step_number=0,
            artifact_store=store,
        )

        assert isinstance(result, ArtifactStreamResult)
        emissions = list(result.items)
        assert len(emissions) == 3
        assert [emission.role for emission in emissions] == ["csv"] * 3
        assert [emission.sources for emission in emissions] == [
            {"file": [source.artifact_id]} for source in files
        ]
        names = [emission.artifact.original_name for emission in emissions]
        assert "data_0" in names
        assert "data_1" in names
        assert "data_2" in names


class TestIngestCSVErrorHandling:
    """Tests for error handling."""

    def test_should_fail_for_empty_input(self):
        """Test should fail when no files provided."""
        op = IngestCSV()
        result = op.execute_curator(
            inputs={"file": _df([])},
            step_number=0,
            artifact_store=Mock(),
        )

        assert not result.success
        assert "No input files" in result.error

    def test_should_fail_for_missing_file_key(self):
        """Test should fail when 'file' key is missing."""
        op = IngestCSV()
        result = op.execute_curator(
            inputs={},
            step_number=0,
            artifact_store=Mock(),
        )

        assert not result.success
        assert "No input files" in result.error


class TestIngestCSVExternalPath:
    """Tests for external_path propagation."""

    def test_should_set_external_path_from_file_ref(self, tmp_path):
        """Test output artifact should have external_path from FileRefArtifact.path."""
        content = make_csv(rows=2, seed=42)
        path = tmp_path / "data.csv"
        path.write_bytes(content)

        file_ref = make_file_ref(str(path))

        op = IngestCSV()
        store = _mock_store_with_refs([file_ref])
        result = op.execute_curator(
            inputs={"file": _df([file_ref.artifact_id])},
            step_number=0,
            artifact_store=store,
        )

        assert isinstance(result, ArtifactStreamResult)
        artifact = next(result.items).artifact
        assert artifact.external_path == str(path)


class TestIngestCSVClassAttributes:
    """Tests for IngestCSV class attributes."""

    def test_should_have_correct_name(self):
        """Test IngestCSV has correct operation name."""
        assert IngestCSV.name == "ingest_csv"
        assert IngestCSV.version == "2"

    def test_should_have_description(self):
        """Test IngestCSV has a description."""
        assert IngestCSV.description is not None
        assert "import files" in IngestCSV.description.lower()

    def test_should_have_file_input_spec(self):
        """Test IngestCSV has 'file' input specification."""
        assert "file" in IngestCSV.inputs
        assert IngestCSV.inputs["file"].required is True

    def test_should_have_csv_output_spec(self):
        """Test IngestCSV has 'csv' output specification."""
        assert "csv" in IngestCSV.outputs
        assert IngestCSV.outputs["csv"].artifact_type == "csv"

    def test_should_have_resource_config(self):
        """Test IngestCSV has resource configuration."""
        op = IngestCSV()
        assert op.runner_resources.cpus == 1
        assert op.runner_resources.time_limit == "00:10:00"
        assert op.batch_strategy.job_name == "ingest"


class TestIngestCSVOutputFormat:
    """Tests for output format correctness."""

    def test_output_should_contain_all_required_fields(self, tmp_path):
        """Test output artifact should contain all required fields."""
        content = make_csv(rows=2, seed=42)
        path = tmp_path / "data.csv"
        path.write_bytes(content)

        file_ref = make_file_ref(str(path))

        op = IngestCSV()
        store = _mock_store_with_refs([file_ref])
        result = op.execute_curator(
            inputs={"file": _df([file_ref.artifact_id])},
            step_number=0,
            artifact_store=store,
        )

        assert isinstance(result, ArtifactStreamResult)
        artifact = next(result.items).artifact
        assert artifact.content is not None
        assert artifact.original_name is not None
        assert artifact.extension is not None
        assert artifact.size_bytes is not None
        assert artifact.columns is not None
        assert artifact.row_count is not None
        assert artifact.is_draft

    def test_output_artifacts_preserve_filenames(self, tmp_path):
        """Test artifacts preserve original filenames."""
        content = make_csv(rows=2, seed=42)
        path = tmp_path / "my_dataset.csv"
        path.write_bytes(content)

        file_ref = make_file_ref(str(path))

        op = IngestCSV()
        store = _mock_store_with_refs([file_ref])
        result = op.execute_curator(
            inputs={"file": _df([file_ref.artifact_id])},
            step_number=0,
            artifact_store=store,
        )

        assert isinstance(result, ArtifactStreamResult)
        assert next(result.items).artifact.original_name == "my_dataset"


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
