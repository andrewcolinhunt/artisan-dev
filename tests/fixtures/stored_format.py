"""One digest over the shape of everything an Artisan store holds."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from pydantic import BaseModel

from artisan.errors import ArtisanErrorEnvelope
from artisan.schemas.artifact.array import ArrayAxis
from artisan.schemas.artifact.external_descriptor import ExternalFilesDescriptor
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.execution.admission import AdmissionRecord
from artisan.schemas.execution.command_record import CommandRecording
from artisan.schemas.execution.curator_admission import CuratorAdmission
from artisan.schemas.execution.curator_cache import CuratorCacheProof
from artisan.schemas.execution.curator_carriers import CuratorCarrierInventory
from artisan.schemas.execution.delivery_diagnostics import DeliveryDiagnostics
from artisan.schemas.execution.dispatch_receipt import DispatchReceipt
from artisan.schemas.execution.external_access import ExternalAccessRecord
from artisan.schemas.execution.progress import UnitProgress
from artisan.schemas.execution.replay import ReplaySnapshot
from artisan.schemas.execution.retained_replay import (
    RetainedReplayConfiguration,
    RetainedReplayDiagnosticRecord,
)
from artisan.schemas.execution.retained_result import StagedResultManifest
from artisan.schemas.execution.step_admission import StepAdmission
from artisan.schemas.orchestration.ownership_resolution import OwnershipResolution
from artisan.storage.core.projection_schemas import PROJECTION_TABLES
from artisan.storage.core.table_schemas import (
    FRAMEWORK_SCHEMAS,
    get_physical_schema_for_path,
)
from artisan.storage.io.assignment_journal import (
    ASSIGNMENT_DECISIONS_PATH,
    ASSIGNMENT_DECISIONS_SCHEMA,
)
from artisan.storage.io.curator_plan import CuratorCommitPlan
from artisan.storage.io.curator_reuse_plan import CuratorReusePlan
from artisan.storage.io.input_registration_plan import InputRegistrationPlan
from artisan.storage.io.retained_plan import RetainedCommitPlan
from artisan.storage.io.step_result_plan import StepResultPlan
from artisan.storage.io.worker_seal import _StagingInventory
from artisan.utils.hashing import canonical_json_bytes, compute_content_digest

# Every model read back from saved JSON, in its own file or in a table column. Add
# a model here when it is first saved. Not listed: the RunnerResources and
# BatchStrategy values in a step's saved options, which no reader parses.
STORED_MODELS: tuple[type[BaseModel], ...] = (
    AdmissionRecord,
    ArrayAxis,
    ArtisanErrorEnvelope,
    CommandRecording,
    CuratorAdmission,
    CuratorCacheProof,
    CuratorCarrierInventory,
    CuratorCommitPlan,
    CuratorReusePlan,
    DeliveryDiagnostics,
    DispatchReceipt,
    ExternalAccessRecord,
    ExternalFilesDescriptor,
    InputRegistrationPlan,
    OwnershipResolution,
    ReplaySnapshot,
    RetainedCommitPlan,
    RetainedReplayConfiguration,
    RetainedReplayDiagnosticRecord,
    StagedResultManifest,
    StepAdmission,
    StepResultPlan,
    UnitProgress,
    _StagingInventory,
)
BUILT_IN_TYPES = ("appendable", "array", "config", "csv", "file_ref", "metric")


def stored_tables() -> dict[str, dict[str, str]]:
    """Return the columns and types of every built-in table."""
    paths = {
        *(table.value for table in FRAMEWORK_SCHEMAS),
        *(table.table_path for table in PROJECTION_TABLES),
        *(ArtifactTypeDef.get_table_path(key) for key in BUILT_IN_TYPES),
    }
    schemas: dict[str, Mapping[str, Any]] = {
        path: get_physical_schema_for_path(path) for path in paths
    }
    schemas[ASSIGNMENT_DECISIONS_PATH] = ASSIGNMENT_DECISIONS_SCHEMA
    return {
        path: {name: str(dtype) for name, dtype in schema.items()}
        for path, schema in schemas.items()
    }


def _shape(schema: Any) -> Any:
    """Drop the wording that Pydantic copies from class names and docstrings."""
    if isinstance(schema, list):
        return [_shape(item) for item in schema]
    if isinstance(schema, dict):
        return {
            key: _shape(value)
            for key, value in schema.items()
            if not (key in {"description", "title"} and isinstance(value, str))
        }
    return schema


def stored_format_digest(
    models: Iterable[type[BaseModel]] = STORED_MODELS,
    tables: Mapping[str, Mapping[str, str]] | None = None,
) -> str:
    """Digest the shape of the stored models and tables."""
    return compute_content_digest(
        canonical_json_bytes(
            {
                "models": {
                    model.__name__: _shape(
                        model.model_json_schema(mode="serialization")
                    )
                    for model in models
                },
                "tables": stored_tables() if tables is None else tables,
            }
        )
    )
