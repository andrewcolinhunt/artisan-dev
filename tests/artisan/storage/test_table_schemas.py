"""Tests for table_schemas.py"""

from __future__ import annotations

import polars as pl
import pytest

from artisan.schemas.artifact.csv import CSVArtifact
from artisan.schemas.artifact.execution_config import ExecutionConfigArtifact
from artisan.schemas.artifact.file_ref import FileRefArtifact
from artisan.schemas.artifact.metric import MetricArtifact
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.enums import TablePath
from artisan.storage.core.table_schemas import (
    ARTIFACT_INDEX_SCHEMA,
    ARTIFACT_LOCATIONS_SCHEMA,
    FRAMEWORK_SCHEMAS,
    NON_PARTITIONED_TABLES,
    STEPS_SCHEMA,
    create_empty_dataframe,
    get_physical_schema,
    get_physical_schema_for_path,
    get_schema,
)

DATA_SCHEMA = CSVArtifact.POLARS_SCHEMA
METRICS_SCHEMA = MetricArtifact.POLARS_SCHEMA
FILE_REFS_SCHEMA = FileRefArtifact.POLARS_SCHEMA
CONFIGS_SCHEMA = ExecutionConfigArtifact.POLARS_SCHEMA


class TestArtifactSchemaDefinitions:
    """Tests for artifact model schemas (owned by models via POLARS_SCHEMA)."""

    def test_file_refs_has_required_columns(self):
        """file_refs stores content descriptors but no locator."""
        required = {
            "artifact_id",
            "origin_step_number",
            "content_hash",
            "size_bytes",
            "metadata",
            "original_name",
            "extension",
        }
        assert required == set(FILE_REFS_SCHEMA.keys())

    def test_file_refs_no_content_column(self):
        """file_refs does NOT have a content column (metadata only)."""
        assert "content" not in FILE_REFS_SCHEMA

    def test_data_has_required_columns(self):
        """data content rows do not persist source paths."""
        required = {
            "artifact_id",
            "origin_step_number",
            "content",
            "original_name",
            "extension",
            "size_bytes",
            "columns",
            "row_count",
            "metadata",
        }
        assert required == set(DATA_SCHEMA.keys())

    def test_data_content_is_binary(self):
        """data.content is Binary type."""
        assert DATA_SCHEMA["content"] == pl.Binary

    def test_metrics_has_required_columns(self):
        """metrics content rows do not persist source paths."""
        required = {
            "artifact_id",
            "origin_step_number",
            "content",
            "original_name",
            "extension",
            "metadata",
        }
        assert required == set(METRICS_SCHEMA.keys())


class TestFrameworkSchemaDefinitions:
    """Tests for framework schema dictionaries."""

    def test_artifact_index_has_required_columns(self):
        """Require the exact artifact index columns."""
        required = {"artifact_id", "artifact_type", "origin_step_number", "metadata"}
        assert required == set(ARTIFACT_INDEX_SCHEMA.keys())

    def test_artifact_locations_has_exact_domain_columns(self):
        assert {
            "artifact_id": pl.String,
            "uri": pl.String,
        } == ARTIFACT_LOCATIONS_SCHEMA
        assert TablePath.ARTIFACT_LOCATIONS in NON_PARTITIONED_TABLES

    def test_framework_schemas_have_metadata_column(self):
        """Require metadata for framework tables that store extensible records."""
        tables_without_metadata = {
            TablePath.ARTIFACT_LOCATIONS,
            TablePath.PROVENANCE_EDGES,
            TablePath.PROVENANCE_OCCURRENCES,
            TablePath.PROVENANCE_CONTEXT,
            TablePath.UNITS,
        }
        for table_name, schema in FRAMEWORK_SCHEMAS.items():
            if table_name in tables_without_metadata:
                continue
            assert "metadata" in schema, f"{table_name} missing metadata column"
            assert schema["metadata"] == pl.String

    def test_framework_schemas_uses_tablepath_enum(self):
        """FRAMEWORK_SCHEMAS keys are TablePath enum values."""
        for key in FRAMEWORK_SCHEMAS:
            assert isinstance(key, TablePath)


class TestArtifactTypeDefTablePaths:
    """Tests for artifact type -> table path mapping via registry."""

    def test_data_table_path(self):
        """ArtifactTypeDef maps data -> artifacts/csvs."""
        assert ArtifactTypeDef.get_table_path("csv") == "artifacts/csvs"

    def test_file_ref_table_path(self):
        """ArtifactTypeDef maps file_ref -> artifacts/file_refs."""
        assert ArtifactTypeDef.get_table_path("file_ref") == "artifacts/file_refs"

    def test_metric_table_path(self):
        """ArtifactTypeDef maps metric -> artifacts/metrics."""
        assert ArtifactTypeDef.get_table_path("metric") == "artifacts/metrics"

    def test_config_table_path(self):
        """ArtifactTypeDef maps config -> artifacts/configs."""
        assert ArtifactTypeDef.get_table_path("config") == "artifacts/configs"

    def test_all_registered_types_have_table_path(self):
        """All registered artifact types have a table_path."""
        for key, td in ArtifactTypeDef.get_all().items():
            assert td.table_path, f"{key} missing table_path"

    def test_all_registered_types_have_polars_schema(self):
        """All registered artifact types have a polars_schema."""
        for key, td in ArtifactTypeDef.get_all().items():
            schema = td.polars_schema()
            assert isinstance(schema, dict), f"{key} polars_schema not a dict"
            assert "artifact_id" in schema, f"{key} schema missing artifact_id"


class TestSchemaRegistry:
    """Tests for schema lookup functions."""

    def test_get_schema_valid_table(self):
        """get_schema returns correct schema for valid framework table."""
        schema = get_schema(TablePath.STEPS)
        assert schema == STEPS_SCHEMA

    def test_get_schema_all_framework_tables(self):
        """get_schema works for all framework TablePath values."""
        tables_without_metadata = {
            TablePath.ARTIFACT_LOCATIONS,
            TablePath.PROVENANCE_EDGES,
            TablePath.PROVENANCE_OCCURRENCES,
            TablePath.PROVENANCE_CONTEXT,
            TablePath.UNITS,
        }
        for table_path in TablePath:
            schema = get_schema(table_path)
            assert isinstance(schema, dict)
            if table_path not in tables_without_metadata:
                assert "metadata" in schema


class TestCreateEmptyDataframe:
    """Tests for create_empty_dataframe."""

    def test_creates_empty_df_with_correct_schema(self):
        """create_empty_dataframe produces DataFrame with correct columns."""
        df = create_empty_dataframe(TablePath.STEPS)
        assert df.shape == (0, len(STEPS_SCHEMA))
        assert set(df.columns) == set(STEPS_SCHEMA.keys())

    def test_empty_df_column_types(self):
        """Empty DataFrame has correct column types."""
        df = create_empty_dataframe(TablePath.ARTIFACT_INDEX)
        assert df.schema["artifact_id"] == pl.String
        assert df.schema["origin_step_number"] == pl.Int32

    def test_create_empty_dataframe_all_framework_tables(self):
        """create_empty_dataframe works for all framework TablePath values."""
        for table_path in TablePath:
            df = create_empty_dataframe(table_path)
            assert df.shape[0] == 0
            assert len(df.columns) > 0


def test_physical_schemas_match_domain_schemas_without_commit_ownership_columns():
    """Framework and artifact tables stay flat without logical_commit_id columns."""
    for table in TablePath:
        assert "logical_commit_id" not in get_schema(table)
        assert get_physical_schema(table) == get_schema(table)
    for type_def in ArtifactTypeDef.get_all().values():
        assert "logical_commit_id" not in type_def.polars_schema()
        assert (
            get_physical_schema_for_path(type_def.table_path)
            == type_def.polars_schema()
        )


class TestDataFrameCreation:
    """Tests for creating DataFrames from schemas."""

    def test_create_data_dataframe(self):
        """Create a valid data DataFrame."""
        data = {
            "artifact_id": ["a" * 32],
            "origin_step_number": [0],
            "content": [b"col_a,col_b\n1,2\n"],
            "original_name": ["dataset"],
            "extension": [".csv"],
            "size_bytes": [17],
            "columns": ['["col_a","col_b"]'],
            "row_count": [1],
            "metadata": ["{}"],
        }
        df = pl.DataFrame(data, schema=DATA_SCHEMA)
        assert df.shape == (1, 9)


class TestTablePathEnum:
    """Tests for TablePath enum values."""

    def test_all_tablepath_values_unique(self):
        """All TablePath enum values are unique."""
        values = [str(t) for t in TablePath]
        assert len(values) == len(set(values))


def test_unknown_domain_table_is_configuration_error():
    from artisan.errors import ApplicationRegistrationError

    with pytest.raises(ApplicationRegistrationError, match="missing_domain"):
        get_physical_schema_for_path("artifacts/missing_domain")
