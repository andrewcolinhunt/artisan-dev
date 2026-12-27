"""Immutable scientific input admission, independent of optional diagnostics."""

from __future__ import annotations

from typing import Literal, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

from artisan.schemas.composites.plan import ExecutionRecipe
from artisan.schemas.execution.assignment import AssignmentAttempt, ContentDigest
from artisan.schemas.execution.retained_result import RetainedTableFile
from artisan.schemas.execution.store_view import StoreView
from artisan.schemas.provenance.projection import BoundaryProjection


class _AdmissionModel(BaseModel):
    model_config = ConfigDict(
        extra="forbid", frozen=True, revalidate_instances="always"
    )


class ManagedCarrier(_AdmissionModel):
    """Complete managed file identity, separate from an artifact's record hash."""

    digest: ContentDigest
    size_bytes: int = Field(ge=0, strict=True)

    @property
    def relative_path(self) -> str:
        """Return the deterministic path within the configured managed files root."""
        return f"carriers/{self.digest[:2]}/{self.digest}.bin"


class ManagedArtifactBinding(_AdmissionModel):
    """Associate externally backed artifact content with its complete carrier."""

    artifact_id: ContentDigest
    carrier_digest: ContentDigest


class AdmissionReference(_AdmissionModel):
    """Expected immutable record identity, bound by the controller journal."""

    attempt: AssignmentAttempt
    record_digest: ContentDigest


class AdmissionRecord(_AdmissionModel):
    """Required recipe and exact input evidence persisted before dispatch.

    An admission holds a copy of all input content, unless ``inputs_by_reference``
    says that the content stays in the store. Creators cannot reach the store, so
    they always get copies. ``view`` lets a curator query the store as it was when
    it was admitted.
    """

    domain: Literal["artisan.assignment-admission"] = "artisan.assignment-admission"
    attempt: AssignmentAttempt
    step_number: int = Field(ge=0, strict=True)
    recipe: ExecutionRecipe
    boundary: BoundaryProjection
    tables: tuple[RetainedTableFile, ...]
    carriers: tuple[ManagedCarrier, ...] = ()
    external_bindings: tuple[ManagedArtifactBinding, ...] = ()
    access_digest: ContentDigest | None = None
    access_artifact_ids: tuple[ContentDigest, ...] = ()
    inputs_by_reference: bool = False
    view: StoreView | None = None

    @model_validator(mode="after")
    def _validate_evidence(self) -> Self:
        if (
            self.recipe.digest != self.attempt.recipe_digest
            or self.boundary.input_context_digest != self.attempt.input_context_digest
        ):
            msg = "Admission does not match its frozen recipe and input identity"
            raise ValueError(msg)
        if any(
            (
                self.boundary.exports,
                self.boundary.support,
                self.boundary.parents,
                self.boundary.associations,
                self.boundary.references,
            )
        ):
            msg = "Admission contains only boundary inputs and frozen context"
            raise ValueError(msg)
        if self.inputs_by_reference and (
            self.recipe.definition.kind != "curator"
            or self.tables
            or self.carriers
            or self.access_digest is not None
        ):
            msg = "Only a curator can admit inputs by reference, and without copies"
            raise ValueError(msg)
        if self.view is not None and (
            not self.inputs_by_reference or self.recipe.cacheable
        ):
            msg = (
                "Only a curator that admits inputs by reference and is never reused "
                "can view the store"
            )
            raise ValueError(msg)
        filenames = [item.filename for item in self.tables]
        paths = [item.table_path for item in self.tables]
        digests = [item.digest for item in self.carriers]
        artifacts = [item.artifact_id for item in self.external_bindings]
        if any(
            values != sorted(set(values)) for values in (filenames, digests, artifacts)
        ) or len(paths) != len(set(paths)):
            msg = "Admission inventories must be unique and canonically ordered"
            raise ValueError(msg)
        if {item.carrier_digest for item in self.external_bindings} != set(digests):
            msg = "Admission carrier membership contains missing or orphaned files"
            raise ValueError(msg)
        if (self.access_digest is not None) != bool(self.access_artifact_ids):
            msg = "External access digest and artifact IDs must be declared together"
            raise ValueError(msg)
        if self.access_artifact_ids:
            if list(self.access_artifact_ids) != sorted(set(self.access_artifact_ids)):
                msg = "Admitted external artifact IDs must be unique and sorted"
                raise ValueError(msg)
            if set(self.access_artifact_ids) & set(artifacts):
                msg = (
                    "An artifact cannot have both managed and external access bindings"
                )
                raise ValueError(msg)
        return self
