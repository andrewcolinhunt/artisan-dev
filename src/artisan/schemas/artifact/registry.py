"""Artifact type definition registry.

Each artifact type is described by a concrete ``ArtifactTypeDef`` subclass
with storage/model metadata and a semantic-reference policy. Registration is
automatic via ``__init_subclass__``; invocation admission requires the policy.

Example::

    class CSVTypeDef(ArtifactTypeDef):
        key = "csv"
        table_path = "artifacts/csvs"
        model = CSVArtifact
        required_references = None
"""

from __future__ import annotations

from pathlib import PurePosixPath
from typing import Any, ClassVar, cast

from artisan._registration import register, registration_view
from artisan.errors import ApplicationRegistrationError
from artisan.schemas.artifact.types import ArtifactTypes
from artisan.schemas.enums import TablePath
from artisan.schemas.provenance.occurrence import (
    ReferenceContext,
    RequiredReference,
    RequiredReferencePolicy,
)


def unregistered_type_error(key: str) -> ApplicationRegistrationError:
    """Ask for the module that defines an artifact type this process lacks."""
    registered = [str(name) for name in registration_view(ArtifactTypeDef._registry)]
    msg = (
        f"Unknown artifact type: {key!r}. Load the module that registers it. "
        f"Registered: {registered}"
    )
    return ApplicationRegistrationError(msg)


class ArtifactTypeDef:
    """Base class for artifact type definitions.

    Concrete subclasses must set ``key``, ``table_path``, and ``model``
    as class variables. Registration happens automatically at class
    definition time.

    Attributes:
        key: Unique string identifier (e.g. "csv").
        table_path: Delta Lake table path (e.g. "artifacts/csvs").
        model: The artifact model class (must have POLARS_SCHEMA, to_row, from_row).
        required_references: Explicitly None or a resolver of exact semantic
            referents from finalized content and validated direct relationships.
    """

    _registry: ClassVar[dict[str, type[ArtifactTypeDef]]] = {}

    key: ClassVar[str]
    table_path: ClassVar[str]
    model: ClassVar[type]
    required_references: ClassVar[RequiredReferencePolicy | None]

    def __init_subclass__(cls, **kwargs: Any) -> None:
        super().__init_subclass__(**kwargs)

        if "key" not in cls.__dict__:
            return

        key = cls.key

        if key == ArtifactTypes.ANY:
            msg = f"{ArtifactTypes.ANY!r} is reserved for artifact specifications"
            raise ValueError(msg)

        if "table_path" not in cls.__dict__:
            msg = f"{cls.__name__} must set 'table_path' class variable"
            raise TypeError(msg)
        if "model" not in cls.__dict__:
            msg = f"{cls.__name__} must set 'model' class variable"
            raise TypeError(msg)

        from artisan.schemas.artifact.base import Artifact

        model: object = cls.model
        if not isinstance(model, type) or not issubclass(model, Artifact):
            msg = f"{cls.__name__}.model must subclass Artifact"
            raise TypeError(msg)
        type_field = model.model_fields.get("artifact_type")
        if type_field is None or type_field.default != key:
            msg = (
                f"{cls.__name__}.key {key!r} must match "
                f"{model.__name__}.artifact_type default"
            )
            raise ValueError(msg)
        schema = getattr(model, "POLARS_SCHEMA", None)
        if not isinstance(schema, dict):
            msg = f"{model.__name__} must declare POLARS_SCHEMA"
            raise TypeError(msg)
        if model.EXTERNAL_REFERENCE:
            if model.EXTERNALLY_BACKED or model.LOCATOR_FIELDS:
                msg = "External references cannot declare managed carrier storage"
                raise TypeError(msg)
            if model.external_descriptor is Artifact.external_descriptor:
                msg = "External references must implement external_descriptor()"
                raise TypeError(msg)
        if model.EXTERNALLY_BACKED:
            if len(model.LOCATOR_FIELDS) != 1:
                msg = (
                    f"Externally backed {model.__name__} must declare exactly one "
                    "locator field"
                )
                raise TypeError(msg)
            locator = next(iter(model.LOCATOR_FIELDS))
            if locator not in model.model_fields:
                msg = (
                    f"Externally backed {model.__name__} declares unknown "
                    f"locator field {locator!r}"
                )
                raise TypeError(msg)
            if locator in schema:
                msg = (
                    f"Externally backed {model.__name__} locator field "
                    f"{locator!r} must not be stored in its content table"
                )
                raise TypeError(msg)
            if model.verify_external_content is Artifact.verify_external_content:
                msg = (
                    f"Externally backed {model.__name__} must implement "
                    "verify_external_content()"
                )
                raise TypeError(msg)
            if model._materialize_content is Artifact._materialize_content:
                msg = (
                    f"Externally backed {model.__name__} must implement "
                    "_materialize_content()"
                )
                raise TypeError(msg)

        reserved_paths = {member.value for member in TablePath}
        if cls.table_path in reserved_paths:
            msg = f"Artifact table path {cls.table_path!r} is framework-reserved"
            raise ValueError(msg)
        register(cls.__module__, lambda: ArtifactTypeDef._register_class(cls))

    @staticmethod
    def _register_class(definition: type[ArtifactTypeDef]) -> bool:
        definitions = registration_view(ArtifactTypeDef._registry)
        for existing in definitions.values():
            if (
                existing is not definition
                and existing.table_path == definition.table_path
            ):
                msg = (
                    f"Duplicate artifact table path {definition.table_path!r}: "
                    f"{definition.__name__} conflicts with {existing.__name__}"
                )
                raise ValueError(msg)

        if definition.key in definitions:
            existing = definitions[definition.key]
            if existing is not definition:
                msg = (
                    f"Duplicate artifact type key {definition.key!r}: "
                    f"{definition.__name__} conflicts with {existing.__name__}"
                )
                raise ValueError(msg)
            return False

        ArtifactTypes._register_key(definition.key)
        definitions[definition.key] = definition
        return True

    @classmethod
    def parquet_filename(cls) -> str:
        """Return the staging Parquet filename derived from table_path."""
        return PurePosixPath(cls.table_path).name + ".parquet"

    @classmethod
    def reference_policy(cls) -> RequiredReferencePolicy | None:
        """Require an explicit semantic-reference declaration for admission.

        Existing type registration remains independent of invocation admission.
        A type used by an occurrence-aware invocation must declare either a
        resolver or explicitly no required referents.
        """
        if not hasattr(cls, "required_references"):
            msg = f"Artifact type {cls.key!r} has no required-reference policy"
            raise TypeError(msg)
        policy: object = cls.required_references
        if policy is not None and not callable(policy):
            msg = "Required-reference policy must be callable or None"
            raise TypeError(msg)
        return cast(RequiredReferencePolicy | None, policy)

    @classmethod
    def resolve_required_references(
        cls, artifact: Artifact, context: ReferenceContext
    ) -> tuple[RequiredReference, ...]:
        """Resolve declared referents and validate exact admitted targets."""
        if artifact.artifact_type != cls.key or artifact.artifact_id is None:
            msg = "Reference policies require a finalized artifact of their type"
            raise ValueError(msg)
        artifact.finalize()
        policy = cls.reference_policy()
        references = () if policy is None else tuple(policy(artifact, context))
        artifact.finalize()
        addresses = set()
        for reference in references:
            context.validate(reference)
            if reference.address in addresses:
                msg = "Reference policy returned a duplicate occurrence"
                raise ValueError(msg)
            addresses.add(reference.address)
        return references

    @classmethod
    def polars_schema(cls) -> dict[str, Any]:
        """Return the Polars column schema from the model."""
        return cast("dict[str, Any]", cls.model.POLARS_SCHEMA)  # type: ignore[attr-defined]

    @staticmethod
    def get(key: str) -> type[ArtifactTypeDef]:
        """Get the type def class for a given key.

        Args:
            key: Artifact type key (e.g. "csv").

        Returns:
            The ArtifactTypeDef subclass.

        Raises:
            ApplicationRegistrationError: If key is not registered.
        """
        definitions = registration_view(ArtifactTypeDef._registry)
        if key not in definitions:
            raise unregistered_type_error(key)
        return definitions[key]

    @staticmethod
    def get_all() -> dict[str, type[ArtifactTypeDef]]:
        """Return all registered type definitions keyed by type string."""
        return dict(registration_view(ArtifactTypeDef._registry))

    @staticmethod
    def get_model(key: str) -> type:
        """Get the artifact model class for a given key.

        Args:
            key: Artifact type key (e.g. "csv").

        Returns:
            The artifact model class (e.g. CSVArtifact).
        """
        return ArtifactTypeDef.get(key).model

    @staticmethod
    def get_table_path(key: str) -> str:
        """Get the Delta Lake table path for a given key.

        Args:
            key: Artifact type key (e.g. "csv").

        Returns:
            Table path string (e.g. "artifacts/csvs").
        """
        return ArtifactTypeDef.get(key).table_path

    @staticmethod
    def get_schema(key: str) -> dict[str, Any]:
        """Get the Polars schema for a given key.

        Args:
            key: Artifact type key (e.g. "csv").

        Returns:
            Dict mapping column names to Polars data types.
        """
        return cast("dict[str, Any]", ArtifactTypeDef.get(key).model.POLARS_SCHEMA)  # type: ignore[attr-defined]


from artisan.schemas.artifact.base import Artifact  # noqa: E402
from artisan.schemas.artifact.execution_config import (  # noqa: E402
    ExecutionConfigArtifact,
)
from artisan.schemas.artifact.file_ref import FileRefArtifact  # noqa: E402
from artisan.schemas.artifact.metric import MetricArtifact  # noqa: E402


class MetricTypeDef(ArtifactTypeDef):
    """Type definition for MetricArtifact."""

    key = "metric"
    table_path = "artifacts/metrics"
    model = MetricArtifact
    required_references = None


def _configuration_references(
    artifact: Artifact, context: ReferenceContext
) -> tuple[RequiredReference, ...]:
    """Resolve only the configuration's explicit artifact-reference markers."""
    if not isinstance(artifact, ExecutionConfigArtifact) or artifact.content is None:
        msg = "Configuration reference resolution requires hydrated content"
        raise ValueError(msg)
    references = []
    for artifact_id in dict.fromkeys(artifact.get_artifact_references()):
        matches = [
            (address, candidate)
            for address, candidate in context.artifacts.items()
            if candidate.artifact_id == artifact_id
        ]
        direct = [item for item in matches if item[0] in context.direct_parents]
        selected = direct or matches
        if len(selected) != 1:
            msg = "Configuration referent is missing or ambiguous"
            raise ValueError(msg)
        address, candidate = selected[0]
        references.append(
            RequiredReference(
                address=address,
                artifact_id=artifact_id,
                artifact_type=candidate.artifact_type,
            )
        )
    return tuple(references)


class ConfigTypeDef(ArtifactTypeDef):
    """Type definition for ExecutionConfigArtifact."""

    key = "config"
    table_path = "artifacts/configs"
    model = ExecutionConfigArtifact
    required_references = staticmethod(_configuration_references)


class FileRefTypeDef(ArtifactTypeDef):
    """Type definition for FileRefArtifact."""

    key = "file_ref"
    table_path = "artifacts/file_refs"
    model = FileRefArtifact
    required_references = None
