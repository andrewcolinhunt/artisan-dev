"""Read managed external carriers through a FixedStoreView."""

from __future__ import annotations

import os
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING, Self

import polars as pl
from fsspec import AbstractFileSystem
from fsspec.implementations.local import LocalFileSystem
from pydantic import BaseModel, ConfigDict, Field, model_validator

from artisan.errors import ArtifactIntegrityError, StoreIntegrityError
from artisan.schemas.artifact.external import (
    copy_verified_file,
    validate_persistable_uri,
    verify_complete_file,
)
from artisan.schemas.artifact.file_ref import FileRefArtifact
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.admission import ManagedCarrier
from artisan.schemas.execution.assignment import ContentDigest
from artisan.storage.core.artifact_hydration import ordered_locations
from artisan.utils.hashing import compute_stream_digest

if TYPE_CHECKING:
    from artisan.storage.core.fixed_store_view import FixedStoreView


class CarrierRead(BaseModel):
    """One recorded managed carrier URI bound to an artifact ID."""

    model_config = ConfigDict(
        extra="forbid", frozen=True, revalidate_instances="always"
    )

    artifact_id: ContentDigest
    uri: str = Field(min_length=1, strict=True)
    carrier: ManagedCarrier

    @model_validator(mode="after")
    def _validate_uri(self) -> Self:
        validate_persistable_uri(self.uri)
        return self


@dataclass(frozen=True)
class CapturedManagedFile:
    """Original descriptor plus a private, lifetime-owned copy of its carrier."""

    artifact: FileRefArtifact
    path: Path
    witness: CarrierRead


def managed_carrier_read(
    view: FixedStoreView, artifact_id: str, uri: str
) -> CarrierRead:
    """Resolve and verify the managed carrier metadata for a stored location URI."""
    rows = (
        view.scan_raw(TablePath.ARTIFACT_LOCATIONS)
        .filter((pl.col("artifact_id") == artifact_id) & (pl.col("uri") == uri))
        .collect()
    )
    if rows.is_empty():
        msg = "A carrier read needs a recorded location"
        raise StoreIntegrityError(msg)
    files_root = view.committer.files_root.rstrip("/")
    local_root = os.path.realpath(str(view.committer.fs._strip_protocol(files_root)))
    local_path = str(view.committer.fs._strip_protocol(uri))
    resolved = os.path.realpath(local_path)
    if not (resolved == local_root or resolved.startswith(local_root + os.sep)):
        msg = f"Carrier location {uri!r} is outside files_root {files_root!r}"
        raise ArtifactIntegrityError(msg)
    rel = os.path.relpath(resolved, local_root).replace(os.sep, "/")
    parts = rel.split("/")
    if not (
        len(parts) == 3
        and parts[0] == "carriers"
        and parts[2].endswith(".bin")
        and len(parts[2]) == 36
    ):
        msg = f"Carrier location {uri!r} is not a valid managed carrier path"
        raise ArtifactIntegrityError(msg)
    if not os.path.isfile(local_path):
        msg = f"No such file or directory: {uri}"
        raise FileNotFoundError(msg)
    with view.committer.fs.open(uri, "rb", cache_type="none") as stream:
        digest, size = compute_stream_digest(stream)
    expected_digest = parts[2][:-4]
    if digest != expected_digest:
        msg = (
            f"Managed carrier {uri!r} failed integrity check: "
            f"expected {expected_digest}, got {digest}"
        )
        raise ArtifactIntegrityError(msg)
    return CarrierRead(
        artifact_id=artifact_id,
        uri=uri,
        carrier=ManagedCarrier(digest=digest, size_bytes=size),
    )


@contextmanager
def capture_managed_file(
    view: FixedStoreView, artifact: FileRefArtifact
) -> Iterator[CapturedManagedFile]:
    """Copy a managed carrier into temporary scratch and verify its content."""
    artifact_id = artifact.artifact_id
    assert artifact_id is not None
    with view.about([artifact_id]):
        locations = (
            view.scan_raw(TablePath.ARTIFACT_LOCATIONS)
            .filter(pl.col("artifact_id") == artifact_id)
            .select("uri")
            .collect()
        )
    with TemporaryDirectory(prefix="artisan-read-") as directory:
        target = Path(directory) / "content"
        for uri in ordered_locations(set(locations["uri"]), view.committer.files_root):
            try:
                read = managed_carrier_read(view, artifact_id, uri)
                copy_verified_file(
                    artifact_id=artifact_id,
                    artifact_type=artifact.artifact_type,
                    uri=uri,
                    destination=str(target),
                    expected_digest=read.carrier.digest,
                    expected_size=read.carrier.size_bytes,
                    fs=view.committer.fs,
                )
            except ArtifactIntegrityError:
                raise
            except OSError:
                continue
            disposable = artifact.model_copy(update={"path": uri})
            disposable._cached_content = None
            verification = disposable.model_copy(update={"path": str(target)})
            verification.verify_external_content(fs=LocalFileSystem())
            try:
                yield CapturedManagedFile(disposable, target, read)
            finally:
                verify_complete_file(
                    artifact_id=read.artifact_id,
                    artifact_type="managed carrier",
                    uri=read.uri,
                    expected_digest=read.carrier.digest,
                    expected_size=read.carrier.size_bytes,
                    fs=view.committer.fs,
                )
            return
    msg = "The file input has no readable verified managed carrier"
    raise ArtifactIntegrityError(msg)


@contextmanager
def capture_carrier(read: CarrierRead, fs: AbstractFileSystem) -> Iterator[Path]:
    """Copy one managed carrier to scratch and verify its content hash/size."""
    with TemporaryDirectory(prefix="artisan-read-") as directory:
        target = Path(directory) / "content"
        copy_verified_file(
            artifact_id=read.artifact_id,
            artifact_type="managed carrier",
            uri=read.uri,
            destination=str(target),
            expected_digest=read.carrier.digest,
            expected_size=read.carrier.size_bytes,
            fs=fs,
        )
        try:
            yield target
        finally:
            verify_complete_file(
                artifact_id=read.artifact_id,
                artifact_type="managed carrier",
                uri=read.uri,
                expected_digest=read.carrier.digest,
                expected_size=read.carrier.size_bytes,
                fs=fs,
            )
