"""Artifact membership and semantic closure for a captured retained result."""

from __future__ import annotations

import sys
from collections.abc import Iterator, Mapping, Sequence
from typing import Any, cast

from fsspec import AbstractFileSystem

from artisan.errors import StoreIntegrityError
from artisan.execution.lineage.graph import OccurrenceGraph
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.provenance.occurrence import (
    ArtifactOccurrence,
    OccurrenceAddress,
    OccurrenceArtifacts,
    ReferenceContext,
)
from artisan.schemas.provenance.projection import (
    BoundaryProjection,
    OccurrenceRelation,
)
from artisan.storage.io.bounded_artifacts import BoundedArtifacts
from artisan.storage.io.bounded_io import (
    BATCH_BYTES,
    CapturedParquet,
    iter_parquet_frames,
    iter_parquet_rows,
    value_size,
)


def retained_content(
    projection: BoundaryProjection,
    artifacts: Mapping[OccurrenceAddress, Artifact],
) -> dict[str, Artifact]:
    """Select new content without merging producer occurrences or rewriting origins."""
    boundary = projection.boundary_addresses()
    expected = {
        item.address: item
        for item in projection.occurrences
        if item.address not in boundary
    }
    if set(artifacts) != set(expected):
        msg = "Retained artifact inventory must match non-boundary occurrences exactly"
        raise StoreIntegrityError(msg)
    boundary_ids = {
        item.artifact_id for item in projection.occurrences if item.address in boundary
    }
    selected: dict[str, Artifact] = {}
    for address, artifact in artifacts.items():
        ArtifactOccurrence(address, artifact)
        item = expected[address]
        if (artifact.artifact_id, artifact.artifact_type) != (
            item.artifact_id,
            item.artifact_type,
        ):
            msg = "Retained artifact identity or type differs from its occurrence"
            raise StoreIntegrityError(msg)
        row = artifact.to_row()
        ArtifactTypeDef.get(artifact.artifact_type).reference_policy()
        if item.artifact_id in boundary_ids:
            continue
        previous = selected.get(item.artifact_id)
        if previous is not None:
            previous_row = previous.to_row()
            if {
                key: value for key, value in row.items() if key != "origin_step_number"
            } != {
                key: value
                for key, value in previous_row.items()
                if key != "origin_step_number"
            }:
                msg = "Equal artifact identities have conflicting retained content"
                raise StoreIntegrityError(msg)
        else:
            selected[item.artifact_id] = artifact
    return selected


def validate_retained_membership(
    projection: BoundaryProjection,
    staged: Mapping[str, Artifact],
    boundary_artifacts: Mapping[OccurrenceAddress, Artifact] | None,
    *,
    artifact_fs: AbstractFileSystem | None = None,
) -> OccurrenceArtifacts:
    """Validate trusted input bytes, staged content and exact required references.

    Staged artifacts are read one at a time, and again when a caller looks one up.
    Without boundary artifacts the inputs are by reference. Their content is not
    here to check, so new artifacts can refer to them only by ID.
    """
    boundary = projection.boundary_addresses()
    boundary_ids = set()
    if boundary_artifacts is not None:
        boundary_ids = _verified_boundary(projection, boundary_artifacts, artifact_fs)
    required = {
        item.artifact_id: item
        for item in projection.occurrences
        if item.address not in boundary and item.artifact_id not in boundary_ids
    }
    if set(staged) != set(required):
        msg = "Staged content must match retained content absent from trusted inputs"
        raise StoreIntegrityError(msg)
    for artifact_id, artifact in staged.items():
        item = required[artifact_id]
        ArtifactOccurrence(item.address, artifact)
        artifact.to_row()
        if (artifact.artifact_id, artifact.artifact_type) != (
            artifact_id,
            item.artifact_type,
        ):
            msg = "Captured content does not match retained occurrence identity or type"
            raise StoreIntegrityError(msg)
    artifacts = occurrence_artifacts(projection, staged, boundary_artifacts)
    references = produced_references(projection, artifacts)
    if boundary_artifacts is not None:
        references |= _boundary_references(projection, boundary_artifacts)
    if references != set(projection.references):
        msg = (
            "Sealed required-reference membership differs from artifact type contracts"
        )
        raise StoreIntegrityError(msg)
    return artifacts


def _verified_boundary(
    projection: BoundaryProjection,
    boundary_artifacts: Mapping[OccurrenceAddress, Artifact],
    artifact_fs: AbstractFileSystem | None,
) -> set[str]:
    """Match every trusted input to its occurrence and return the input IDs."""
    if set(boundary_artifacts) != projection.boundary_addresses():
        msg = "Trusted artifact inventory must match the frozen boundary exactly"
        raise StoreIntegrityError(msg)
    expected = {item.address: item for item in projection.occurrences}
    verified = set()
    for address, artifact in boundary_artifacts.items():
        ArtifactOccurrence(address, artifact)
        artifact.to_row()
        artifact.verify_external_content(fs=artifact_fs)
        item = expected[address]
        if (artifact.artifact_id, artifact.artifact_type) != (
            item.artifact_id,
            item.artifact_type,
        ):
            msg = "Trusted boundary artifact does not match admitted occurrence"
            raise StoreIntegrityError(msg)
        verified.add(item.artifact_id)
    return verified


def occurrence_artifacts(
    projection: BoundaryProjection,
    staged: Mapping[str, Artifact],
    boundary_artifacts: Mapping[OccurrenceAddress, Artifact] | None,
) -> OccurrenceArtifacts:
    """View staged content and trusted inputs by producer occurrence.

    Without boundary artifacts an input is known by its ID and type, and looking
    up its content fails.
    """
    boundary_artifacts = boundary_artifacts or {}
    identities = {
        item.address: (item.artifact_id, item.artifact_type)
        for item in projection.occurrences
    }
    inputs = {
        cast(str, artifact.artifact_id): artifact
        for artifact in boundary_artifacts.values()
    }

    def read(address: OccurrenceAddress) -> Artifact:
        if address in boundary_artifacts:
            return boundary_artifacts[address]
        artifact_id, _ = identities[address]
        if artifact_id in inputs:
            return inputs[artifact_id]
        if artifact_id not in staged:
            msg = f"The content of input {artifact_id} stays in the store"
            raise StoreIntegrityError(msg)
        return staged[artifact_id]

    return OccurrenceArtifacts(identities, read)


def _boundary_references(
    projection: BoundaryProjection,
    boundary_artifacts: Mapping[OccurrenceAddress, Artifact],
) -> set[OccurrenceRelation]:
    graph = OccurrenceGraph()
    for group in projection.boundary_inputs:
        graph.declare_input_role(group.role)
        for address in group.occurrences:
            graph.add_input(group.role, boundary_artifacts[address], address=address)
    for address, artifact in boundary_artifacts.items():
        graph.add_context_input(address, artifact)
    graph.validate_boundary_context(
        projection.frozen_context, input_attribution=projection.input_attribution
    )
    exported = {
        address for group in projection.exports for address in group.occurrences
    }
    return {
        OccurrenceRelation(source=address, target=reference.address)
        for address in exported & boundary_artifacts.keys()
        for reference in graph.required_references(
            address, frozen_context=projection.frozen_context
        )
    }


def produced_references(
    projection: BoundaryProjection, artifacts: OccurrenceArtifacts
) -> set[OccurrenceRelation]:
    """Resolve what each produced artifact requires, reading one source at a time."""
    boundary = projection.boundary_addresses()
    parents: dict[OccurrenceAddress, list[OccurrenceAddress]] = {}
    for edge in projection.associations:
        parents.setdefault(edge.target, []).append(edge.source)
    context = ReferenceContext(artifacts)
    references: set[OccurrenceRelation] = set()
    for item in projection.occurrences:
        definition = ArtifactTypeDef.get(item.artifact_type)
        if item.address in boundary or definition.reference_policy() is None:
            continue
        resolved = definition.resolve_required_references(
            artifacts[item.address],
            context.with_direct_parents(parents.get(item.address, ())),
        )
        references.update(
            OccurrenceRelation(source=item.address, target=reference.address)
            for reference in resolved
        )
    return references


def hydrate_artifact_content(
    tables: Mapping[str, CapturedParquet],
    carriers: Mapping[str, str],
    bindings: Mapping[str, str],
    *,
    artifact_fs: AbstractFileSystem | None = None,
) -> dict[str, Artifact]:
    """Verify registered artifact rows and hold all of their content in memory."""
    return dict(
        verified_artifact_content(
            {path: captured.path for path, captured in tables.items()},
            carriers,
            bindings,
            artifact_fs=artifact_fs,
            max_bytes=sys.maxsize,
        )
    )


def verified_artifact(
    model: type[Artifact],
    row: dict[str, Any],
    locations: Mapping[str, str],
    fs: AbstractFileSystem | None,
) -> Artifact:
    """Hydrate one row and verify the file that an external artifact is bound to."""
    artifact = model.from_row(row)
    if artifact.EXTERNALLY_BACKED:
        artifact_id = cast(str, artifact.artifact_id)
        if artifact_id not in locations:
            msg = "External artifact has no managed carrier"
            raise StoreIntegrityError(msg)
        artifact._bind_managed_location(locations[artifact_id])
        artifact.verify_external_content(fs=fs)
    return artifact


def verified_artifact_content(
    tables: Mapping[str, str],
    carriers: Mapping[str, str],
    bindings: Mapping[str, str],
    *,
    artifact_fs: AbstractFileSystem | None = None,
    max_bytes: int = BATCH_BYTES,
) -> BoundedArtifacts:
    """Verify registered artifact rows and their exact carrier membership.

    Args:
        tables: Private local files by table path.
        carriers: A readable location for each carrier file.
        bindings: The carrier file of each external artifact.
        artifact_fs: Filesystem that holds the carrier locations.
        max_bytes: Content to hold in memory.

    Returns:
        The artifacts by ID. The files must outlive it, because it reads content
        beyond ``max_bytes`` from them again.
    """
    registered = ArtifactTypeDef.get_all().values()
    staged = {
        definition.key: (
            cast(type[Artifact], definition.model),
            tables[definition.table_path],
        )
        for definition in registered
        if definition.table_path in tables
    }

    locations = {key: carriers[filename] for key, filename in bindings.items()}

    def read(kind: str, positions: Sequence[int]) -> Iterator[Artifact]:
        model, path = staged[kind]
        return (
            verified_artifact(model, row, locations, artifact_fs)
            for row in iter_parquet_rows(path, positions)
        )

    content = BoundedArtifacts(read, max_bytes=max_bytes)
    external = set()
    for model, path in staged.values():
        rows = (
            row
            for frame in iter_parquet_frames(path)
            for row in frame.iter_rows(named=True)
        )
        for position, row in enumerate(rows):
            artifact = verified_artifact(model, row, locations, artifact_fs)
            content.add(artifact, value_size(row), position)
            if artifact.EXTERNALLY_BACKED:
                external.add(artifact.artifact_id)
    if external != set(bindings):
        msg = "Retained carrier bindings contain unowned or nonexternal artifacts"
        raise StoreIntegrityError(msg)
    return content
