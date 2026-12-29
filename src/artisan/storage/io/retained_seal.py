"""Seal and capture one complete retained delivery without accepting it."""

from __future__ import annotations

import os
import posixpath
from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from types import MappingProxyType
from typing import Any

import polars as pl
from fsspec import AbstractFileSystem
from pydantic import JsonValue

from artisan.errors import StoreIntegrityError
from artisan.execution.lineage.validation import validate_types_match_specs
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.composites.plan import ExecutionRecipe
from artisan.schemas.execution.assignment import (
    DeliveryIdentity,
    SealedDelivery,
    SuccessfulDelivery,
)
from artisan.schemas.execution.retained_result import (
    ExternalBinding,
    ExternalCarrier,
    RetainedTableFile,
    StagedResultManifest,
)
from artisan.schemas.provenance.occurrence import OccurrenceAddress
from artisan.schemas.provenance.projection import BoundaryProjection
from artisan.schemas.specs.output_spec import OutputSpec
from artisan.storage.core.projection_schemas import PROJECTION_TABLES
from artisan.storage.core.table_schemas import require_registered_tables
from artisan.storage.io.bounded_io import (
    CapturedParquet,
    iter_parquet_frames,
)
from artisan.storage.io.external_carriers import (
    capture_external_carriers,
    stage_external_carriers,
)
from artisan.storage.io.projection_encoding import decode_projection, encode_projection
from artisan.storage.io.publication import (
    is_publication_temporary,
    publish_immutable_bytes,
)
from artisan.storage.io.retained_artifacts import (
    retained_content,
    validate_retained_membership,
    verified_artifact_content,
)
from artisan.storage.io.table_payload import capture_table_payload, stage_table_payload
from artisan.utils.hashing import (
    canonical_json_bytes,
    compute_content_digest,
)
from artisan.utils.path import uri_join

RETAINED_SEAL_FILENAME = "retained-result.json"


def normalize_local_staging_root(
    staging_root: str | Path, fs: AbstractFileSystem
) -> Path:
    """Normalize a local staging root the same way worker dispatch does."""
    if isinstance(staging_root, Path):
        return Path(os.path.abspath(str(staging_root)))
    return Path(os.path.abspath(str(fs._strip_protocol(staging_root))))


def validate_staged_delivery_location(
    receipt: SealedDelivery, staging_root: Path
) -> None:
    """Verify a local seal sits directly under ``staging_root`` without symlinks.

    Args:
        receipt: Sealed delivery locator and identity to check.
        staging_root: Normalized absolute local staging root.

    Raises:
        ValueError: If the seal URI, folder name, or resolved path escapes
            ``staging_root`` or traverses a symlink.
    """
    expected_seal_uri = uri_join(
        str(staging_root),
        receipt.delivery.delivery_id,
        RETAINED_SEAL_FILENAME,
    )
    delivery_dir = staging_root / receipt.delivery.delivery_id
    seal_path = delivery_dir / RETAINED_SEAL_FILENAME
    resolved_expected = (
        staging_root.resolve() / receipt.delivery.delivery_id / RETAINED_SEAL_FILENAME
    )
    if (
        receipt.seal_uri != expected_seal_uri
        or delivery_dir.is_symlink()
        or seal_path.is_symlink()
        or seal_path.resolve() != resolved_expected
    ):
        msg = "Runner returned a sealed delivery outside the configured staging root"
        raise ValueError(msg)


@dataclass(frozen=True)
class CapturedRetainedDelivery:
    """Verified private files and artifacts, valid only within the capture scope.

    ``content`` names the artifacts this delivery staged by ID, in stored order.
    ``artifacts`` names every occurrence, including trusted inputs. Both read an
    artifact when it is looked up if the delivery is too large to hold.
    """

    manifest: StagedResultManifest
    receipt: SealedDelivery
    projection: BoundaryProjection
    content: Mapping[str, Artifact]
    artifacts: Mapping[OccurrenceAddress, Artifact]
    tables: Mapping[str, CapturedParquet]
    carriers: Mapping[str, str]


def stage_retained_result(
    staging_root: str,
    completion: SuccessfulDelivery,
    projection: BoundaryProjection,
    artifacts: Mapping[OccurrenceAddress, Artifact],
    *,
    fs: AbstractFileSystem,
    artifact_fs: AbstractFileSystem | None = None,
    metadata: Mapping[str, JsonValue] | None = None,
) -> SealedDelivery:
    """Publish complete delivery-owned files first and the immutable seal last.

    Commands must already be closed while the session's artifact files remain
    available. This does not publish global artifact locations or claim a winner.
    """
    completion = SuccessfulDelivery.model_validate(completion)
    projection = BoundaryProjection.model_validate(projection)
    directory = unsealed_directory(staging_root, completion.delivery, fs)
    content = retained_content(projection, artifacts)
    kinds: dict[str, list[Artifact]] = {}
    for artifact in content.values():
        kinds.setdefault(artifact.artifact_type, []).append(artifact)
    with TemporaryDirectory(prefix="artisan-retained-stage-") as temporary:
        scratch = Path(temporary)
        carriers, bindings = stage_external_carriers(
            content.items(), directory, scratch, fs, artifact_fs
        )
        tables = [
            stage_artifact_table(
                kind, (item.to_row() for item in kinds[kind]), directory, scratch, fs
            )
            for kind in kinds
        ]
        return seal_delivery(
            completion,
            projection,
            tables,
            carriers,
            bindings,
            directory,
            scratch,
            fs,
            metadata=metadata or {},
        )


def unsealed_directory(
    staging_root: str, delivery: DeliveryIdentity, fs: AbstractFileSystem
) -> str:
    """Return the delivery's staging directory, refusing one already sealed."""
    directory = uri_join(staging_root, delivery.delivery_id)
    if fs.exists(uri_join(directory, RETAINED_SEAL_FILENAME)):
        msg = "Retained delivery is already sealed"
        raise StoreIntegrityError(msg)
    return directory


def stage_artifact_table(
    kind: str,
    rows: Iterator[dict[str, Any]],
    directory: str,
    scratch: Path,
    fs: AbstractFileSystem,
) -> RetainedTableFile:
    """Publish the complete table of one artifact type, leaving its scratch copy."""
    definition = ArtifactTypeDef.get(kind)
    filename = definition.parquet_filename()
    if filename in {table.filename for table in PROJECTION_TABLES}:
        msg = "Artifact staging filename conflicts with a retained metadata table"
        raise StoreIntegrityError(msg)
    return stage_table_payload(
        definition.table_path,
        filename,
        rows,
        definition.polars_schema(),
        directory,
        scratch,
        fs,
    )


def seal_delivery(
    completion: SuccessfulDelivery,
    projection: BoundaryProjection,
    artifact_tables: Iterable[RetainedTableFile],
    carriers: tuple[ExternalCarrier, ...],
    bindings: tuple[ExternalBinding, ...],
    directory: str,
    scratch: Path,
    fs: AbstractFileSystem,
    *,
    metadata: Mapping[str, JsonValue],
) -> SealedDelivery:
    """Publish the projection tables, then the seal that names every staged file."""
    frames = encode_projection(projection, delivery=completion.delivery)
    tables = [
        stage_table_payload(
            table.table_path,
            table.filename,
            frames[table.name].iter_rows(named=True),
            dict(table.schema),
            directory,
            scratch,
            fs,
        )
        for table in PROJECTION_TABLES
    ]
    manifest = StagedResultManifest(
        completion=completion,
        projection_digest=_projection_digest(projection),
        tables=tuple(
            sorted((*tables, *artifact_tables), key=lambda item: item.filename)
        ),
        carriers=carriers,
        external_bindings=bindings,
        metadata=dict(metadata),
    )
    encoded = canonical_json_bytes(manifest.model_dump(mode="json"))
    seal_uri = uri_join(directory, RETAINED_SEAL_FILENAME)
    publish_immutable_bytes(fs, seal_uri, encoded)
    return SealedDelivery(
        delivery=completion.delivery,
        seal_uri=seal_uri,
        seal_digest=compute_content_digest(encoded),
    )


@contextmanager
def capture_retained_delivery(
    receipt: SealedDelivery,
    boundary_artifacts: Mapping[OccurrenceAddress, Artifact] | None,
    *,
    expected_recipe: ExecutionRecipe,
    fs: AbstractFileSystem,
    artifact_fs: AbstractFileSystem | None = None,
) -> Iterator[CapturedRetainedDelivery]:
    """Capture and verify a sealed delivery without publication or acceptance.

    ``boundary_artifacts`` is None if the admitted inputs are by reference.
    """
    receipt = SealedDelivery.model_validate(receipt)
    if expected_recipe.digest != receipt.delivery.attempt.recipe_digest:
        msg = "Retained delivery does not match the admitted recipe"
        raise StoreIntegrityError(msg)
    directory = posixpath.dirname(receipt.seal_uri)
    if (
        posixpath.basename(receipt.seal_uri) != RETAINED_SEAL_FILENAME
        or posixpath.basename(directory) != receipt.delivery.delivery_id
    ):
        msg = "Retained seal locator does not match its delivery identity"
        raise StoreIntegrityError(msg)
    with fs.open(receipt.seal_uri, "rb", cache_type="none") as stream:
        encoded = stream.read()
    if compute_content_digest(encoded) != receipt.seal_digest:
        msg = "Retained seal digest changed"
        raise StoreIntegrityError(msg)
    manifest = StagedResultManifest.model_validate_json(encoded)
    if canonical_json_bytes(manifest.model_dump(mode="json")) != encoded:
        msg = "Retained seal encoding is not canonical"
        raise StoreIntegrityError(msg)
    if manifest.completion.delivery != receipt.delivery:
        msg = "Retained seal has different delivery ownership"
        raise StoreIntegrityError(msg)
    _validate_inventory(directory, manifest, fs)
    with TemporaryDirectory(prefix="artisan-retained-capture-") as scratch:
        tables = _capture_tables(directory, manifest, Path(scratch), fs)
        carriers = capture_external_carriers(
            directory, manifest.carriers, Path(scratch), fs
        )
        metadata = {
            table.name: _collect(tables[table.table_path])
            for table in PROJECTION_TABLES
        }
        projection = decode_projection(metadata, delivery=receipt.delivery)
        if _projection_digest(projection) != manifest.projection_digest:
            msg = "Retained projection digest changed"
            raise StoreIntegrityError(msg)
        content = verified_artifact_content(
            {path: captured.path for path, captured in tables.items()},
            carriers,
            {item.artifact_id: item.filename for item in manifest.external_bindings},
        )
        artifacts = validate_retained_membership(
            projection, content, boundary_artifacts, artifact_fs=artifact_fs or fs
        )
        _validate_outputs(expected_recipe, projection)
        yield CapturedRetainedDelivery(
            manifest,
            receipt,
            projection,
            content,
            artifacts,
            MappingProxyType(tables),
            MappingProxyType(carriers),
        )


def _validate_inventory(
    directory: str, manifest: StagedResultManifest, fs: AbstractFileSystem
) -> None:
    expected = (
        {item.filename for item in manifest.tables}
        | {item.filename for item in manifest.carriers}
        | {RETAINED_SEAL_FILENAME}
    )
    actual = {
        posixpath.basename(str(path).rstrip("/"))
        for path in fs.ls(directory, detail=False)
    }
    if expected - actual or any(
        not is_publication_temporary(name) for name in actual - expected
    ):
        msg = "Retained seal has missing or unexpected staging objects"
        raise StoreIntegrityError(msg)
    required = {table.table_path: table.filename for table in PROJECTION_TABLES}
    by_path = {item.table_path: item.filename for item in manifest.tables}
    if any(by_path.get(path) != filename for path, filename in required.items()):
        msg = "Retained seal omits registered projection tables"
        raise StoreIntegrityError(msg)


def _capture_tables(
    directory: str,
    manifest: StagedResultManifest,
    scratch: Path,
    fs: AbstractFileSystem,
) -> dict[str, CapturedParquet]:
    registered = {
        table.table_path: (table.filename, dict(table.schema))
        for table in PROJECTION_TABLES
    }
    registered.update(
        {
            definition.table_path: (
                definition.parquet_filename(),
                definition.polars_schema(),
            )
            for definition in ArtifactTypeDef.get_all().values()
        }
    )
    require_registered_tables(item.table_path for item in manifest.tables)
    tables = {}
    projection_paths = {table.table_path for table in PROJECTION_TABLES}
    for item in manifest.tables:
        expected = registered.get(item.table_path)
        if expected is None or item.filename != expected[0]:
            msg = "Retained seal names an unregistered table or filename"
            raise StoreIntegrityError(msg)
        if item.table_path not in projection_paths and item.row_count == 0:
            msg = "Retained seal contains an unnecessary empty artifact table"
            raise StoreIntegrityError(msg)
        captured = capture_table_payload(
            item,
            directory=directory,
            scratch=scratch,
            expected_schema=expected[1],
            fs=fs,
        )
        tables[item.table_path] = captured
    return tables


def _collect(captured: CapturedParquet) -> pl.DataFrame:
    frames = list(iter_parquet_frames(captured.path))
    return pl.concat(frames) if frames else pl.DataFrame(schema=captured.schema)


def _projection_digest(projection: BoundaryProjection) -> str:
    return compute_content_digest(
        canonical_json_bytes(projection.model_dump(mode="json"))
    )


def _validate_outputs(recipe: ExecutionRecipe, projection: BoundaryProjection) -> None:
    specs = {
        item.role: OutputSpec(artifact_type=item.artifact_type, required=item.required)
        for item in recipe.outputs
    }
    types = {item.address: item.artifact_type for item in projection.occurrences}
    outputs = {
        group.role: [types[address] for address in group.occurrences]
        for group in projection.exports
    }
    validate_types_match_specs(
        outputs, specs, allow_dynamic_outputs=recipe.runtime_defined_outputs
    )
