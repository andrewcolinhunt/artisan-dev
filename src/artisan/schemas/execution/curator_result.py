"""Result models returned by curator operations.

Curator operations return one of three shapes:
- ``ArtifactResult`` -- creates new draft artifacts.
- ``ArtifactStreamResult`` -- emits drafts incrementally within one execution.
- ``PassthroughResult`` -- routes existing artifact IDs.

The ``CuratorResult`` union captures all three for typing and validation.
"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, ConfigDict, Field

from artisan.schemas.artifact.provenance import ArtifactProvenanceEdge
from artisan.schemas.execution.artifact_result import (
    ArtifactResult,
    ArtifactStreamResult,
)


class PassthroughResult(BaseModel):
    """Result from curator operations that pass through existing artifacts.

    These operations route existing artifacts without creating new ones.
    They return artifact IDs, not draft artifact objects.

    Attributes:
        success: Whether execution completed successfully.
        error: Error message if success is False.
        passthrough: Output role -> artifact ID list.
            e.g. {"filtered": ["abc123...", "def456..."]}
        lineage_edges: Optional list of directed provenance edges to
            stage alongside the passthrough. Used by operations like
            ``DeclareLineage`` that emit edges without producing new
            artifacts. When None or empty, no edges are staged.
        metadata: Extensibility escape hatch for additional data.

    Example:
        >>> result = PassthroughResult(
        ...     passthrough={"filtered": ["abc123def456...", "789xyz..."]}
        ... )
    """

    model_config = ConfigDict(frozen=True)

    success: bool = True
    error: str | None = None
    passthrough: dict[str, list[str]] = Field(default_factory=dict)
    lineage_edges: list[ArtifactProvenanceEdge] | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)


CuratorResult = ArtifactResult | ArtifactStreamResult | PassthroughResult
