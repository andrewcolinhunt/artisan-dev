"""Polars schemas for Artisan framework Delta Lake tables.

Defines the 7 flat framework tables (artifacts/{index,locations},
provenance/{edges,occurrences,context}, orchestration/{units,steps}).
Artifact content table schemas are owned by their ``ArtifactTypeDef``
registrations without extra commit-ownership columns.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

import polars as pl
from polars.datatypes import DataType, DataTypeClass

from artisan.errors import ApplicationRegistrationError, StoreIntegrityError
from artisan.schemas.enums import TablePath

ARTIFACT_INDEX_SCHEMA: dict[str, DataType | DataTypeClass] = {
    "artifact_id": pl.String,
    "artifact_type": pl.String,
    "origin_step_number": pl.Int32,
    "metadata": pl.String,
}

ARTIFACT_LOCATIONS_SCHEMA: dict[str, DataType | DataTypeClass] = {
    "artifact_id": pl.String,
    "uri": pl.String,
}

PROVENANCE_EDGES_SCHEMA: dict[str, DataType | DataTypeClass] = {
    "unit_id": pl.String,
    "step_run_id": pl.String,
    "relation": pl.String,
    "source_key": pl.String,
    "target_key": pl.String,
    "source_artifact_id": pl.String,
    "target_artifact_id": pl.String,
    "source_artifact_type": pl.String,
    "target_artifact_type": pl.String,
    "source_role": pl.String,
    "target_role": pl.String,
}

PROVENANCE_OCCURRENCES_SCHEMA: dict[str, DataType | DataTypeClass] = {
    "unit_id": pl.String,
    "step_run_id": pl.String,
    "kind": pl.String,
    "role": pl.String,
    "position": pl.Int64,
    "occurrence_key": pl.String,
    "artifact_id": pl.String,
    "artifact_type": pl.String,
    "producer_unit_id": pl.String,
    "producer_occurrence_key": pl.String,
}

PROVENANCE_CONTEXT_SCHEMA: dict[str, DataType | DataTypeClass] = {
    "unit_id": pl.String,
    "step_run_id": pl.String,
    "kind": pl.String,
    "primary_key": pl.String,
    "artifact_type": pl.String,
    "member_key": pl.String,
}

UNITS_SCHEMA: dict[str, DataType | DataTypeClass] = {
    "unit_id": pl.String,
    "pipeline_run_id": pl.String,
    "step_run_id": pl.String,
    "step_number": pl.Int32,
    "unit_index": pl.Int32,
    "status": pl.String,
    "match_key": pl.String,
    "recipe_digest": pl.String,
    "software_digest": pl.String,
    "software_cacheable": pl.Boolean,
    "read_beyond_inputs": pl.Boolean,
    "reused_from_unit_id": pl.String,
    "input_roles_json": pl.String,
    "output_roles_json": pl.String,
    "replay_of_unit_id": pl.String,
    "error": pl.String,
    "duration_seconds": pl.Float64,
    "timestamp": pl.Datetime("us", "UTC"),
}

STEPS_SCHEMA: dict[str, DataType | DataTypeClass] = {
    "step_run_id": pl.String,
    "step_spec_id": pl.String,
    "pipeline_run_id": pl.String,
    "replay_of_execution_run_id": pl.String,
    "step_number": pl.Int32,
    "step_name": pl.String,
    "state_sequence": pl.Int32,
    "status": pl.String,
    "disposition": pl.String,
    "cancellation_status": pl.String,
    "operation_class": pl.String,
    "recipe_json": pl.String,
    "software_digest": pl.String,
    "params_json": pl.String,
    "input_refs_json": pl.String,
    "compute_backend": pl.String,
    "compute_options_json": pl.String,
    "output_roles_json": pl.String,
    "output_types_json": pl.String,
    "total_units": pl.Int32,
    "total_count": pl.Int32,
    "succeeded_count": pl.Int32,
    "reused_count": pl.Int32,
    "failed_count": pl.Int32,
    "duration_seconds": pl.Float64,
    "error": pl.String,
    "timestamp": pl.Datetime("us", "UTC"),
    "metadata": pl.String,
}

FRAMEWORK_SCHEMAS: dict[TablePath, dict[str, Any]] = {
    TablePath.ARTIFACT_INDEX: ARTIFACT_INDEX_SCHEMA,
    TablePath.ARTIFACT_LOCATIONS: ARTIFACT_LOCATIONS_SCHEMA,
    TablePath.PROVENANCE_EDGES: PROVENANCE_EDGES_SCHEMA,
    TablePath.PROVENANCE_OCCURRENCES: PROVENANCE_OCCURRENCES_SCHEMA,
    TablePath.PROVENANCE_CONTEXT: PROVENANCE_CONTEXT_SCHEMA,
    TablePath.UNITS: UNITS_SCHEMA,
    TablePath.STEPS: STEPS_SCHEMA,
}

# Top-down pinning order (reverse of bottom-up write order) so snapshot reads
# never observe a unit or occurrence without its lower-layer content rows.
TOP_DOWN_FRAMEWORK_TABLES: tuple[TablePath, ...] = (
    TablePath.STEPS,
    TablePath.UNITS,
    TablePath.PROVENANCE_EDGES,
    TablePath.PROVENANCE_OCCURRENCES,
    TablePath.PROVENANCE_CONTEXT,
    TablePath.ARTIFACT_INDEX,
    TablePath.ARTIFACT_LOCATIONS,
)

# Narrow framework tables eligible for non-VACUUM threshold compaction.
COMPACTABLE_FRAMEWORK_TABLES: tuple[TablePath, ...] = (
    TablePath.STEPS,
    TablePath.UNITS,
    TablePath.PROVENANCE_EDGES,
    TablePath.PROVENANCE_OCCURRENCES,
    TablePath.PROVENANCE_CONTEXT,
    TablePath.ARTIFACT_INDEX,
    TablePath.ARTIFACT_LOCATIONS,
)

NATURAL_KEYS: dict[TablePath, tuple[str, ...]] = {
    TablePath.ARTIFACT_INDEX: ("artifact_id",),
    TablePath.ARTIFACT_LOCATIONS: ("artifact_id", "uri"),
    TablePath.PROVENANCE_EDGES: ("unit_id", "relation", "source_key", "target_key"),
    TablePath.PROVENANCE_OCCURRENCES: ("unit_id", "kind", "role", "position"),
    TablePath.PROVENANCE_CONTEXT: ("unit_id", "kind", "primary_key", "member_key"),
    TablePath.UNITS: ("unit_id",),
    TablePath.STEPS: ("step_run_id", "state_sequence"),
}

NON_PARTITIONED_TABLES: frozenset[TablePath] = frozenset(FRAMEWORK_SCHEMAS)


def get_schema(table: TablePath) -> dict[str, Any]:
    """Return the Polars schema dict for a framework table."""
    if table not in FRAMEWORK_SCHEMAS:
        msg = f"Unknown table: {table}. Valid tables: {list(FRAMEWORK_SCHEMAS.keys())}"
        raise KeyError(msg)
    return FRAMEWORK_SCHEMAS[table]


def create_empty_dataframe(table: TablePath) -> pl.DataFrame:
    """Create an empty DataFrame matching a framework table schema."""
    return pl.DataFrame(schema=get_schema(table))


def get_physical_schema(table: TablePath) -> dict[str, Any]:
    """Return the Delta schema for a framework table."""
    return dict(get_schema(table))


def get_physical_schema_for_path(table: str | TablePath) -> dict[str, Any]:
    """Return the Delta schema for a framework or registered artifact table path."""
    if isinstance(table, TablePath):
        return get_physical_schema(table)
    try:
        return get_physical_schema(TablePath(table))
    except ValueError:
        from artisan.schemas.artifact.registry import ArtifactTypeDef

        for definition in ArtifactTypeDef.get_all().values():
            if definition.table_path == table:
                return dict(definition.polars_schema())
        if not is_content_table_path(table):
            msg = f"Invalid artifact table path: {table!r}"
            raise StoreIntegrityError(msg) from None
        msg = (
            f"No installed artifact definition is registered for table {table!r}. "
            "Load the module that registers it."
        )
        raise ApplicationRegistrationError(msg) from None


def is_content_table_path(table_path: str) -> bool:
    """Return whether a path names one artifact content table."""
    return (
        is_global_artifact_table(table_path)
        and table_path not in {member.value for member in TablePath}
        and not any(part in {"", ".", ".."} for part in table_path.split("/"))
        and "\\" not in table_path
    )


def require_registered_tables(table_paths: Iterable[str]) -> None:
    """Fail for the first table whose artifact type this process has not registered."""
    for table_path in sorted(set(table_paths)):
        get_physical_schema_for_path(table_path)


def get_natural_key(table: str | TablePath) -> tuple[str, ...]:
    """Return the natural deduplication key for a framework or content table."""
    if not isinstance(table, TablePath):
        try:
            table = TablePath(table)
        except ValueError:
            return ("artifact_id",)
    return NATURAL_KEYS[table]


def is_global_artifact_table(table_path: str) -> bool:
    """Return whether a table holds content-addressed artifact rows."""
    return table_path.startswith("artifacts/")
