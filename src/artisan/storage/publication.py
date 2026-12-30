"""Portable, sanitized inspection copies without execution or writer authority."""

from __future__ import annotations

import os
from collections.abc import Sequence
from pathlib import Path
from typing import TYPE_CHECKING

from fsspec.core import url_to_fs
from fsspec.implementations.local import LocalFileSystem
from fsspec.utils import get_protocol

from artisan.storage._retained_publication import _MANIFEST, PublicationExport
from artisan.storage.core.artifact_store import ArtifactStore
from artisan.storage.core.retained_reader import RetainedReader
from artisan.storage.core.store_read_scope import RetainedStoreReadScope
from artisan.utils.path import uri_join

if TYPE_CHECKING:
    from fsspec import AbstractFileSystem

__all__ = ["PublicationExport", "export_publication", "is_publication_export"]


def is_publication_export(
    path: str | os.PathLike[str],
    *,
    fs: AbstractFileSystem | None = None,
) -> bool:
    """Return whether ``path`` is the root of a read-only ``PublicationExport``.

    A publication export is identified by an ``inspection.json`` manifest file
    at the export root.

    Args:
        path: Local path or filesystem URI to check.
        fs: Optional filesystem instance for the existence check. When None,
            local paths use the local filesystem and remote URIs resolve a
            filesystem through ``fsspec``.

    Returns:
        True if ``inspection.json`` exists as a file at ``path``, False otherwise.
    """
    root = os.fspath(path)
    if not root.strip():
        return False
    manifest_path = uri_join(root, _MANIFEST)
    if fs is not None:
        return bool(fs.isfile(manifest_path))
    if get_protocol(root) in {"file", "local"}:
        return Path(LocalFileSystem._strip_protocol(manifest_path)).is_file()
    resolved_fs, resolved_path = url_to_fs(manifest_path)
    return bool(resolved_fs.isfile(resolved_path))


def export_publication(
    source: ArtifactStore,
    destination: str | Path,
    *,
    redact: Sequence[str],
) -> PublicationExport:
    """Copy verified results and run history into a portable inspection bundle.

    Scientific payloads, identities and declared lineage remain unchanged. The
    bundle omits worker locators and control authority. Operational fields may be
    redacted; matching protected evidence rejects the export. It can be moved and
    opened for inspection, but cannot be resumed, repaired or used as a cache.

    Args:
        source: Open supported store. Its registered schemas and configured
            filesystem must remain available; the source must be quiescent.
        destination: New or empty local directory outside the source roots.
        redact: Sequence of nonempty substrings to omit from supported operational fields.

    Returns:
        An inspection bundle with verified carrier copies and an open_store method.

    Raises:
        ValueError: Source or destination is unsuitable, redaction input is invalid,
            or redaction would change protected scientific evidence.
        StoreIntegrityError: Required evidence is inconsistent or changes during
            export. A failed export removes only its own incomplete bundle.
    """
    from artisan.orchestration.engine.publication_runs import export_retained_runs

    scope = source._read_scope
    if not isinstance(scope, RetainedStoreReadScope):
        msg = "Publication export requires an ordinary live store read scope"
        raise ValueError(msg)
    return export_retained_runs(
        RetainedReader(scope.committer), Path(destination), redact=redact
    )
