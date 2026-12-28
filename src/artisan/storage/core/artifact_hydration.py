"""Hydrate persisted rows and verify their selected external content."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from typing import Any

from fsspec import AbstractFileSystem

from artisan.errors import ArtifactIntegrityError
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.external import sanitized_uri, validate_persistable_uri


def hydrate_artifact_row(
    model: type[Artifact],
    row: dict[str, Any],
    *,
    location_uris: Callable[[str], Iterable[str]],
    fs: AbstractFileSystem,
    files_root: str | None,
) -> Artifact:
    """Reconstruct a row and verify its external bytes when applicable."""
    artifact = model.from_row(row)
    if artifact.EXTERNALLY_BACKED:
        _attach_verified_location(artifact, location_uris, fs=fs, files_root=files_root)
    return artifact


def _attach_verified_location(
    artifact: Artifact,
    location_uris: Callable[[str], Iterable[str]],
    *,
    fs: AbstractFileSystem,
    files_root: str | None,
) -> None:
    assert artifact.artifact_id is not None
    attempted: list[str] = []
    for uri in ordered_locations(location_uris(artifact.artifact_id), files_root):
        attempted.append(sanitized_uri(uri))
        try:
            validate_persistable_uri(uri)
        except ValueError as exc:
            msg = f"Persisted artifact location is invalid: {sanitized_uri(uri)!r}"
            raise ArtifactIntegrityError(msg) from exc
        artifact._bind_managed_location(uri)
        try:
            artifact.verify_external_content(fs=fs)
        except ArtifactIntegrityError:
            raise
        except Exception:
            continue
        return
    msg = (
        f"External {artifact.artifact_type} artifact {artifact.artifact_id} "
        f"has no readable verified location; attempted {attempted!r}"
    )
    raise ArtifactIntegrityError(msg)


def ordered_locations(uris: Iterable[str], files_root: str | None) -> list[str]:
    """Return each location once, in the order in which a reader tries them."""
    return sorted(
        set(uris), key=lambda uri: (not _is_managed_location(uri, files_root), uri)
    )


def _is_managed_location(uri: str, files_root: str | None) -> bool:
    if files_root is None:
        return False
    root = files_root.rstrip("/")
    return uri == root or uri.startswith(f"{root}/")
