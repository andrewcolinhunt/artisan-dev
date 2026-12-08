"""Artisan artifact schema package."""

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

__all__ = [
    "AppendableArtifact",
    "ArrayArtifact",
    "ArrayAxis",
    "Artifact",
    "ArtifactTypeDef",
    "ArtifactTypes",
    "CSVArtifact",
    "ExecutionConfigArtifact",
    "FileRefArtifact",
    "JsonContentMixin",
    "MetricArtifact",
    "get_compound_extension",
    "resolve_array_references",
]
