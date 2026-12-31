"""Read-only publication export manifests (schema_version 1 and 2) and reader."""

from __future__ import annotations

import json
import shutil
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from types import MappingProxyType
from typing import Any, Literal

import polars as pl
from fsspec.implementations.local import LocalFileSystem
from pydantic import BaseModel, ConfigDict, field_validator, model_validator

from artisan.errors import StoreIntegrityError
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.admission import ManagedArtifactBinding, ManagedCarrier
from artisan.schemas.execution.assignment import ContentDigest
from artisan.schemas.execution.retained_result import StagedTableFile
from artisan.storage._publication_filesystem import _PublicationFileSystem
from artisan.storage._publication_runs import (
    InspectedOwnershipResolution,
    InspectedRedaction,
)
from artisan.storage._publication_v1 import (
    V1_ARTIFACT_INDEX_SCHEMA,
    V1RetainedInspectionManifest,
    load_v1_manifest,
    read_v1_parquet,
    validate_v1_artifact_index,
)
from artisan.storage.core.artifact_store import ArtifactStore
from artisan.storage.core.retained_reader import RetainedReader
from artisan.storage.core.table_schemas import (
    ARTIFACT_INDEX_SCHEMA,
    PROVENANCE_CONTEXT_SCHEMA,
    PROVENANCE_EDGES_SCHEMA,
    PROVENANCE_OCCURRENCES_SCHEMA,
    STEPS_SCHEMA,
    UNITS_SCHEMA,
)
from artisan.storage.io.bounded_io import CapturedParquet
from artisan.storage.io.retained_artifacts import hydrate_artifact_content
from artisan.storage.io.table_payload import capture_table_payload
from artisan.utils.hashing import (
    canonical_json_bytes,
    compute_content_digest,
    compute_stream_digest,
)

_MANIFEST = "inspection.json"


class _InspectionModel(BaseModel):
    model_config = ConfigDict(
        extra="forbid", frozen=True, revalidate_instances="always"
    )


class V2PublicationManifest(_InspectionModel):
    """Flat-table read-only inspection bundle manifest (schema_version=2)."""

    domain: Literal["artisan.retained-inspection"] = "artisan.retained-inspection"
    schema_version: Literal[2] = 2
    purpose: Literal["sanitized_inspection"] = "sanitized_inspection"
    artifact_index: StagedTableFile
    units: StagedTableFile
    steps: StagedTableFile
    provenance_edges: StagedTableFile
    provenance_occurrences: StagedTableFile
    provenance_context: StagedTableFile
    tables: tuple[StagedTableFile, ...]
    carriers: tuple[ManagedCarrier, ...]
    external_bindings: tuple[ManagedArtifactBinding, ...]
    ownership_resolutions: tuple[InspectedOwnershipResolution, ...] = ()
    redactions: tuple[InspectedRedaction, ...] = ()
    inspection_digest: ContentDigest

    @field_validator("schema_version", mode="before")
    @classmethod
    def _strict_version(cls, value: object) -> object:
        if type(value) is not int:
            msg = "Inspection version must be an integer"
            raise ValueError(msg)
        return value

    @model_validator(mode="after")
    def _validate_inventory(self) -> V2PublicationManifest:
        expected_paths = (
            (self.artifact_index, TablePath.ARTIFACT_INDEX.value),
            (self.units, TablePath.UNITS.value),
            (self.steps, TablePath.STEPS.value),
            (self.provenance_edges, TablePath.PROVENANCE_EDGES.value),
            (self.provenance_occurrences, TablePath.PROVENANCE_OCCURRENCES.value),
            (self.provenance_context, TablePath.PROVENANCE_CONTEXT.value),
        )
        for item, expected in expected_paths:
            if item.table_path != expected:
                msg = f"Inspection table {item.filename!r} has unexpected table_path {item.table_path!r}"
                raise ValueError(msg)
        table_paths = [t.table_path for t in self.tables]
        filenames = [
            self.artifact_index.filename,
            self.units.filename,
            self.steps.filename,
            self.provenance_edges.filename,
            self.provenance_occurrences.filename,
            self.provenance_context.filename,
            *(t.filename for t in self.tables),
        ]
        carriers = [c.digest for c in self.carriers]
        bindings = [b.artifact_id for b in self.external_bindings]
        if any(
            values != sorted(set(values))
            for values in (table_paths, carriers, bindings)
        ) or len(filenames) != len(set(filenames)):
            msg = "Inspection inventory must be unique and canonically ordered"
            raise ValueError(msg)
        if {b.carrier_digest for b in self.external_bindings} != set(carriers):
            msg = "Inspection carrier membership is incomplete"
            raise ValueError(msg)
        if self.inspection_digest != _inspection_digest(
            self.model_dump(mode="json", exclude={"inspection_digest"})
        ):
            msg = "Inspection digest does not match copied evidence"
            raise ValueError(msg)
        return self


type PublicationManifest = V1RetainedInspectionManifest | V2PublicationManifest


@dataclass(frozen=True)
class PublicationExport:
    """An inspection directory with no acceptance, cache, repair or resume methods."""

    directory: Path

    def open_store(self) -> ArtifactStore:
        """Open the ordinary query facade with confined, read-only inspection data."""
        from artisan.storage.core.publication_view import PublicationReadScope

        return PublicationReadScope(self).open_store()

    def metadata(self) -> PublicationManifest:
        """Read and validate a schema_version=1 or schema_version=2 inspection manifest."""
        path = self.directory / _MANIFEST
        encoded = path.read_bytes()
        try:
            raw = json.loads(encoded.decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as exc:
            msg = "Inspection manifest is malformed JSON"
            raise StoreIntegrityError(msg) from exc
        if not isinstance(raw, dict):
            msg = "Inspection manifest must be a JSON object"
            raise StoreIntegrityError(msg)
        version = raw.get("schema_version")
        if version == 1:
            return load_v1_manifest(self.directory, encoded)
        if version == 2:
            return _load_v2_manifest(self.directory, encoded)
        msg = f"Unsupported inspection schema_version: {version!r}"
        raise StoreIntegrityError(msg)

    def artifact_index(self) -> pl.DataFrame:
        """Read artifact index metadata without artifact models or external carrier bytes."""
        return self._artifact_index(self.metadata())

    def _artifact_index(self, manifest: PublicationManifest) -> pl.DataFrame:
        if isinstance(manifest, V1RetainedInspectionManifest):
            index = read_v1_parquet(
                self.directory, manifest.artifact_index, V1_ARTIFACT_INDEX_SCHEMA
            )
            validate_v1_artifact_index(manifest, index)
            return index
        with TemporaryDirectory(prefix="artisan-inspection-index-") as scratch:
            table = capture_table_payload(
                manifest.artifact_index,
                directory=str(self.directory),
                scratch=Path(scratch),
                expected_schema=ARTIFACT_INDEX_SCHEMA,
                fs=_PublicationFileSystem(self.directory),
            )
            return pl.read_parquet(table.path)

    @contextmanager
    def artifacts(self) -> Iterator[Mapping[str, Artifact]]:
        """Hydrate already registered schemas through a confined read-only filesystem."""
        manifest = self.metadata()
        index = self._artifact_index(manifest)
        fs = _PublicationFileSystem(self.directory)
        by_path = {item.table_path: item for item in ArtifactTypeDef.get_all().values()}
        with TemporaryDirectory(prefix="artisan-inspection-") as scratch:
            tables = {}
            if isinstance(manifest, V1RetainedInspectionManifest):
                for v1_item in manifest.tables:
                    if v1_item.table_path not in by_path:
                        msg = (
                            "Inspection artifact type must be registered by the caller"
                        )
                        raise ValueError(msg)
                    schema = by_path[v1_item.table_path].polars_schema()
                    frame = read_v1_parquet(self.directory, v1_item, schema)
                    tmp_path = Path(scratch) / v1_item.filename
                    frame.write_parquet(tmp_path)
                    tables[v1_item.table_path] = CapturedParquet(
                        path=str(tmp_path),
                        digest=v1_item.digest,
                        size_bytes=v1_item.size_bytes,
                        row_count=v1_item.row_count,
                        schema=dict(schema),
                    )
            else:
                for v2_item in manifest.tables:
                    if v2_item.table_path not in by_path:
                        msg = (
                            "Inspection artifact type must be registered by the caller"
                        )
                        raise ValueError(msg)
                    tables[v2_item.table_path] = capture_table_payload(
                        v2_item,
                        directory=str(self.directory),
                        scratch=Path(scratch),
                        expected_schema=by_path[v2_item.table_path].polars_schema(),
                        fs=fs,
                    )
            locations = {}
            for carrier in manifest.carriers:
                cpath = str(self.directory / carrier.relative_path)
                with fs.open(cpath, "rb") as stream:
                    if compute_stream_digest(stream) != (
                        carrier.digest,
                        carrier.size_bytes,
                    ):
                        msg = "Inspection carrier bytes changed"
                        raise StoreIntegrityError(msg)
                locations[carrier.digest] = cpath
            bindings = {
                item.artifact_id: item.carrier_digest
                for item in manifest.external_bindings
            }
            content = hydrate_artifact_content(
                tables, locations, bindings, artifact_fs=fs
            )
            expected_ids = set(index["artifact_id"].to_list())
            if set(content) != expected_ids:
                msg = "Inspection content differs from its artifact index membership"
                raise StoreIntegrityError(msg)
            yield MappingProxyType(content)


def _load_v2_manifest(directory: Path, encoded: bytes) -> V2PublicationManifest:
    manifest = V2PublicationManifest.model_validate_json(encoded)
    if canonical_json_bytes(manifest.model_dump(mode="json")) != encoded:
        msg = "Inspection manifest is not canonically encoded"
        raise StoreIntegrityError(msg)
    expected = {
        _MANIFEST,
        manifest.artifact_index.filename,
        manifest.units.filename,
        manifest.steps.filename,
        manifest.provenance_edges.filename,
        manifest.provenance_occurrences.filename,
        manifest.provenance_context.filename,
        *(item.filename for item in manifest.tables),
        *(item.relative_path for item in manifest.carriers),
    }
    actual = {
        str(path.relative_to(directory))
        for path in directory.rglob("*")
        if path.is_file()
    }
    if any(path.is_symlink() for path in directory.rglob("*")) or actual != expected:
        msg = "Inspection directory differs from its closed file inventory"
        raise StoreIntegrityError(msg)
    return manifest


@contextmanager
def _owned_destination(reader: RetainedReader, destination: Path) -> Iterator[Path]:
    """Remove only this export's incomplete output on every unsuccessful exit."""
    target = _destination(reader, destination)
    existed = target.exists()
    target.mkdir(parents=True, exist_ok=True)
    try:
        yield target
    except BaseException:
        shutil.rmtree(target)
        if existed:
            target.mkdir()
        raise


def _finish_inspection(
    target: Path, manifest: V2PublicationManifest
) -> PublicationExport:
    """Publish the exact manifest and verify its copied content before returning."""
    (target / _MANIFEST).write_bytes(
        canonical_json_bytes(manifest.model_dump(mode="json"))
    )
    publication = PublicationExport(target)
    with publication.artifacts():
        pass
    return publication


def _destination(reader: RetainedReader, destination: Path) -> Path:
    target = destination.absolute()
    if any(path.is_symlink() for path in (target, *target.parents)):
        msg = "Inspection destination cannot traverse symbolic links"
        raise ValueError(msg)
    target = target.resolve()
    for source in (reader.committer.delta_root, reader.committer.files_root):
        if "://" not in source or source.startswith(("file://", "local://")):
            original = Path(LocalFileSystem._strip_protocol(source)).resolve()
            if original.is_relative_to(target) or target.is_relative_to(original):
                msg = "Inspection destination overlaps its source"
                raise ValueError(msg)
    if target.exists() and (not target.is_dir() or any(target.iterdir())):
        msg = "Inspection destination must be new or empty"
        raise ValueError(msg)
    return target


def _inspection_digest(payload: dict[str, object]) -> str:
    return compute_content_digest(
        b"artisan.retained-inspection\0" + canonical_json_bytes(payload)
    )


V2_TABLE_SCHEMAS: dict[str, dict[str, Any]] = {
    TablePath.ARTIFACT_INDEX.value: ARTIFACT_INDEX_SCHEMA,
    TablePath.UNITS.value: UNITS_SCHEMA,
    TablePath.STEPS.value: STEPS_SCHEMA,
    TablePath.PROVENANCE_EDGES.value: PROVENANCE_EDGES_SCHEMA,
    TablePath.PROVENANCE_OCCURRENCES.value: PROVENANCE_OCCURRENCES_SCHEMA,
    TablePath.PROVENANCE_CONTEXT.value: PROVENANCE_CONTEXT_SCHEMA,
}
