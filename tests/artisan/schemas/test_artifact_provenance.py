"""Tests for ArtifactProvenanceEdge model."""

from __future__ import annotations

import pytest
from pydantic import ValidationError

from artisan.schemas.artifact.provenance import ArtifactProvenanceEdge


class TestArtifactProvenanceEdge:
    """Tests for ArtifactProvenanceEdge model."""

    def test_valid_provenance_edge(self):
        """Test creating a valid provenance edge."""
        edge = ArtifactProvenanceEdge(
            execution_run_id="a" * 32,
            source_artifact_id="b" * 32,
            target_artifact_id="c" * 32,
            source_artifact_type="csv",
            target_artifact_type="metric",
            source_role="data",
            target_role="score",
        )

        assert edge.execution_run_id == "a" * 32
        assert edge.source_artifact_id == "b" * 32
        assert edge.target_artifact_id == "c" * 32
        assert edge.source_artifact_type == "csv"
        assert edge.target_artifact_type == "metric"
        assert edge.source_role == "data"
        assert edge.target_role == "score"

    def test_invalid_execution_run_id_too_short(self):
        """Test that execution_run_id must be at least 32 chars."""
        with pytest.raises(ValidationError) as exc_info:
            ArtifactProvenanceEdge(
                execution_run_id="short",
                source_artifact_id="b" * 32,
                target_artifact_id="c" * 32,
                source_artifact_type="csv",
                target_artifact_type="metric",
                source_role="data",
                target_role="score",
            )
        assert (
            "min_length" in str(exc_info.value).lower()
            or "at least 32" in str(exc_info.value).lower()
        )

    def test_invalid_execution_run_id_too_long(self):
        """Test that execution_run_id must be at most 32 chars."""
        with pytest.raises(ValidationError):
            ArtifactProvenanceEdge(
                execution_run_id="a" * 33,
                source_artifact_id="b" * 32,
                target_artifact_id="c" * 32,
                source_artifact_type="csv",
                target_artifact_type="metric",
                source_role="data",
                target_role="score",
            )

    def test_invalid_source_artifact_id_length(self):
        """Test that source_artifact_id must be exactly 32 chars."""
        with pytest.raises(ValidationError):
            ArtifactProvenanceEdge(
                execution_run_id="a" * 32,
                source_artifact_id="short",
                target_artifact_id="c" * 32,
                source_artifact_type="csv",
                target_artifact_type="metric",
                source_role="data",
                target_role="score",
            )

    def test_invalid_target_artifact_id_length(self):
        """Test that target_artifact_id must be exactly 32 chars."""
        with pytest.raises(ValidationError):
            ArtifactProvenanceEdge(
                execution_run_id="a" * 32,
                source_artifact_id="b" * 32,
                target_artifact_id="short",
                source_artifact_type="csv",
                target_artifact_type="metric",
                source_role="data",
                target_role="score",
            )

    def test_frozen_model(self):
        """Test that ArtifactProvenanceEdge is immutable."""
        edge = ArtifactProvenanceEdge(
            execution_run_id="a" * 32,
            source_artifact_id="b" * 32,
            target_artifact_id="c" * 32,
            source_artifact_type="csv",
            target_artifact_type="metric",
            source_role="data",
            target_role="score",
        )

        with pytest.raises(ValidationError):
            edge.source_role = "other"

    def test_extra_fields_forbidden(self):
        """Test that extra fields are not allowed."""
        with pytest.raises(ValidationError) as exc_info:
            ArtifactProvenanceEdge(
                execution_run_id="a" * 32,
                source_artifact_id="b" * 32,
                target_artifact_id="c" * 32,
                source_artifact_type="csv",
                target_artifact_type="metric",
                source_role="data",
                target_role="score",
                extra_field="not allowed",
            )
        assert "extra" in str(exc_info.value).lower()

    def test_hashable(self):
        """Test that ArtifactProvenanceEdge is hashable (9 fields)."""
        edge1 = ArtifactProvenanceEdge(
            execution_run_id="a" * 32,
            source_artifact_id="b" * 32,
            target_artifact_id="c" * 32,
            source_artifact_type="csv",
            target_artifact_type="metric",
            source_role="data",
            target_role="score",
        )
        edge2 = ArtifactProvenanceEdge(
            execution_run_id="a" * 32,
            source_artifact_id="b" * 32,
            target_artifact_id="c" * 32,
            source_artifact_type="csv",
            target_artifact_type="metric",
            source_role="data",
            target_role="score",
        )

        assert hash(edge1) == hash(edge2)
        assert edge1 == edge2

        edge_set = {edge1, edge2}
        assert len(edge_set) == 1

    def test_different_fields_produce_different_hash(self):
        """Test that different field values produce different hashes."""
        edge1 = ArtifactProvenanceEdge(
            execution_run_id="a" * 32,
            source_artifact_id="b" * 32,
            target_artifact_id="c" * 32,
            source_artifact_type="csv",
            target_artifact_type="metric",
            source_role="data",
            target_role="score",
        )
        edge2 = ArtifactProvenanceEdge(
            execution_run_id="a" * 32,
            source_artifact_id="b" * 32,
            target_artifact_id="c" * 32,
            source_artifact_type="csv",
            target_artifact_type="metric",
            source_role="different_role",
            target_role="score",
        )

        assert hash(edge1) != hash(edge2)
        assert edge1 != edge2


class TestEdgeTypeDetection:
    """Tests for edge type detection via schema fields."""

    def test_output_to_output_edge(self):
        """Test output->output edge (e.g., metric computed from output data)."""
        edge = ArtifactProvenanceEdge(
            execution_run_id="a" * 32,
            source_artifact_id="b" * 32,
            target_artifact_id="c" * 32,
            source_artifact_type="csv",
            target_artifact_type="metric",
            source_role="data",
            target_role="score",
        )
        assert edge.source_artifact_type == "csv"
        assert edge.target_artifact_type == "metric"


class TestArtifactTypeValues:
    """Tests for artifact type field values."""

    def test_artifact_type_allows_unknown(self):
        """Test that UNKNOWN is acceptable as artifact type fallback."""
        edge = ArtifactProvenanceEdge(
            execution_run_id="a" * 32,
            source_artifact_id="b" * 32,
            target_artifact_id="c" * 32,
            source_artifact_type="UNKNOWN",
            target_artifact_type="UNKNOWN",
            source_role="data",
            target_role="result",
        )
        assert edge.source_artifact_type == "UNKNOWN"
        assert edge.target_artifact_type == "UNKNOWN"

    def test_standard_artifact_types(self):
        """Test that standard artifact type values work."""
        for artifact_type in ["csv", "metric", "file_ref"]:
            edge = ArtifactProvenanceEdge(
                execution_run_id="a" * 32,
                source_artifact_id="b" * 32,
                target_artifact_id="c" * 32,
                source_artifact_type=artifact_type,
                target_artifact_type=artifact_type,
                source_role="source",
                target_role="target",
            )
            assert edge.source_artifact_type == artifact_type
            assert edge.target_artifact_type == artifact_type
