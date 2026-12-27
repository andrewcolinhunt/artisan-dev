"""Strict Pydantic wire schemas for parent-worker and isolated/remote callback IPC."""

from __future__ import annotations

from typing import Annotated, Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from artisan.schemas.composites.plan import DefinitionIdentity
from artisan.schemas.provenance.lineage_mapping import LineageMapping
from artisan.schemas.provenance.occurrence import OccurrenceAddress
from artisan.schemas.provenance.projection import BoundaryProjection


class _WireModel(BaseModel):
    model_config = ConfigDict(frozen=True, extra="forbid")


class ParentRefItem(_WireModel):
    """Reference to an already-finalized artifact in the parent worker's table."""

    kind: Literal["parent_ref"] = "parent_ref"
    artifact_id: str = Field(pattern=r"^[0-9a-fA-F]{32}$")


class TypedArtifactItem(_WireModel):
    """Serialized concrete artifact with optional confined relative blob files."""

    kind: Literal["artifact"] = "artifact"
    artifact_type: str = Field(min_length=1)
    fields: dict[str, Any] = Field(default_factory=dict)
    blobs: dict[str, str] = Field(default_factory=dict)


class FileItem(_WireModel):
    """Convenience file-reference wire item hashed and finalized by Process 1."""

    kind: Literal["file"] = "file"
    artifact_type: Literal["file_ref"] = "file_ref"
    path: str = Field(min_length=1)
    original_name: str | None = None
    extension: str | None = None
    metadata: dict[str, Any] = Field(default_factory=dict)


type ArtifactWireItem = Annotated[
    ParentRefItem | TypedArtifactItem | FileItem,
    Field(discriminator="kind"),
]


class AssociationWireItem(_WireModel):
    """Explicit input association membership attached to one input position."""

    role: str = Field(min_length=1)
    index: int = Field(ge=0, strict=True)
    artifact_type: str = Field(min_length=1)
    items: tuple[ArtifactWireItem, ...] = ()


class ConfigReferenceWireItem(_WireModel):
    """Explicit configuration referents attached to one input position."""

    role: str = Field(min_length=1)
    index: int = Field(ge=0, strict=True)
    items: dict[str, ArtifactWireItem] = Field(default_factory=dict)


class CallbackRequest(_WireModel):
    """Authenticated request from a tool subprocess to the parent worker."""

    protocol_version: Literal[1] = 1
    token: str = Field(min_length=1)
    call_id: str = Field(min_length=1, pattern=r"^[A-Za-z0-9_.-]+$")
    selection_key: str = Field(min_length=1, pattern=r"^[A-Za-z0-9_.-]+$")
    definition_identity: DefinitionIdentity | None = None
    params: dict[str, Any] = Field(default_factory=dict)
    inputs: dict[str, tuple[ArtifactWireItem, ...]] = Field(default_factory=dict)
    associations: tuple[AssociationWireItem, ...] = ()
    config_references: tuple[ConfigReferenceWireItem, ...] = ()


class CalleeInvocationRequest(_WireModel):
    """Resolved pure-JSON callback invocation sent to an isolated or remote worker."""

    protocol_version: Literal[1] = 1
    call_id: str = Field(min_length=1, pattern=r"^[A-Za-z0-9_.-]+$")
    selection_key: str = Field(min_length=1, pattern=r"^[A-Za-z0-9_.-]+$")
    params: dict[str, Any] = Field(default_factory=dict)
    inputs: dict[str, tuple[TypedArtifactItem | FileItem, ...]] = Field(
        default_factory=dict
    )
    associations: tuple[AssociationWireItem, ...] = ()
    config_references: tuple[ConfigReferenceWireItem, ...] = ()
    step_number: int | None = None
    runtime_env: dict[str, str] = Field(default_factory=dict)
    public_runtime_env: tuple[str, ...] = ()
    preserve_working: bool = False


class CallbackOutputArtifact(_WireModel):
    """Serialized finalized output artifact with optional confined output blobs."""

    artifact_id: str = Field(pattern=r"^[0-9a-fA-F]{32}$")
    artifact_type: str = Field(min_length=1)
    fields: dict[str, Any] = Field(default_factory=dict)
    blobs: dict[str, str] = Field(default_factory=dict)


class CallbackSupportEntry(_WireModel):
    """One occurrence entry retained for configuration reference resolution."""

    address: OccurrenceAddress
    artifact: CallbackOutputArtifact


class CallbackSupportPayload(_WireModel):
    """Serialized runtime reference support for configuration outputs."""

    projection: BoundaryProjection
    artifacts: tuple[CallbackSupportEntry, ...] = ()


class CallbackResponse(_WireModel):
    """Successful callback reply with finalized outputs, lineage, and support."""

    protocol_version: Literal[1] = 1
    status: Literal["ok"] = "ok"
    call_id: str = Field(min_length=1)
    artifacts: dict[str, tuple[CallbackOutputArtifact, ...]] = Field(
        default_factory=dict
    )
    lineage: dict[str, tuple[LineageMapping, ...]] = Field(default_factory=dict)
    metadata: dict[str, Any] = Field(default_factory=dict)
    support: CallbackSupportPayload | None = None


class CallbackError(_WireModel):
    """Structured error reply with redacted message and traceback."""

    protocol_version: Literal[1] = 1
    status: Literal["error"] = "error"
    call_id: str = Field(min_length=1)
    error_type: str = Field(min_length=1)
    error_code: str | None = None
    message: str
    traceback: str = ""


type CallbackReply = Annotated[
    CallbackResponse | CallbackError,
    Field(discriminator="status"),
]
