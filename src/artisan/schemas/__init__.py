"""Operation-author schema exports."""

from __future__ import annotations

from artisan.schemas.artifact.appendable import AppendableArtifact
from artisan.schemas.artifact.array import (
    ArrayArtifact,
    ArrayAxis,
    resolve_array_references,
)
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.common import JsonContentMixin, get_compound_extension
from artisan.schemas.artifact.csv import CSVArtifact
from artisan.schemas.artifact.execution_config import ExecutionConfigArtifact
from artisan.schemas.artifact.file_ref import FileRefArtifact
from artisan.schemas.artifact.metric import MetricArtifact
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.artifact.types import ArtifactTypes
from artisan.schemas.enums import CachePolicy, FailurePolicy, GroupByStrategy, TablePath
from artisan.schemas.execution.artifact_result import (
    ArtifactEmission,
    ArtifactResult,
    ArtifactStreamResult,
)
from artisan.schemas.execution.batch_strategy import BatchStrategy
from artisan.schemas.execution.curator_result import CuratorResult, PassthroughResult
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.operation_config.environment import Environment
from artisan.schemas.operation_config.runner_resources import RunnerResources
from artisan.schemas.operation_config.tool_spec import ToolSpec
from artisan.schemas.provenance.lineage_mapping import LineageMapping
from artisan.schemas.provenance.occurrence import (
    ArtifactOccurrence,
    InputReference,
    OccurrenceAddress,
    ReferenceContext,
    RequiredReference,
)
from artisan.schemas.specs.input_models import (
    CuratorInput,
    ExecuteInput,
    FrozenInputContext,
    PostprocessInput,
    PreprocessInput,
)
from artisan.schemas.specs.input_spec import InputSpec
from artisan.schemas.specs.output_spec import OutputSpec

__all__ = [
    "AppendableArtifact",
    "ArrayArtifact",
    "ArrayAxis",
    "Artifact",
    "ArtifactEmission",
    "ArtifactOccurrence",
    "ArtifactResult",
    "ArtifactStreamResult",
    "ArtifactTypeDef",
    "ArtifactTypes",
    "BatchStrategy",
    "CSVArtifact",
    "CachePolicy",
    "CuratorInput",
    "CuratorResult",
    "Environment",
    "ExecuteInput",
    "ExecutionConfigArtifact",
    "FailurePolicy",
    "FileRefArtifact",
    "FrozenInputContext",
    "GroupByStrategy",
    "InputReference",
    "InputSpec",
    "JsonContentMixin",
    "LineageMapping",
    "MetricArtifact",
    "OccurrenceAddress",
    "OutputSpec",
    "PassthroughResult",
    "PostprocessInput",
    "PreprocessInput",
    "ReferenceContext",
    "RequiredReference",
    "RunnerResources",
    "StorageConfig",
    "TablePath",
    "ToolSpec",
    "get_compound_extension",
    "resolve_array_references",
]
