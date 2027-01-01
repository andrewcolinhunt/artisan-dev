"""Artisan storage layer for Delta Lake persistence."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from artisan.storage.core.artifact_store import ArtifactStore
    from artisan.storage.publication import (
        PublicationExport,
        export_publication,
        is_publication_export,
    )

__all__ = [
    "ArtifactStore",
    "PublicationExport",
    "export_publication",
    "is_publication_export",
]


def __getattr__(name: str) -> object:
    if name == "ArtifactStore":
        from artisan.storage.core.artifact_store import ArtifactStore

        return ArtifactStore
    if name in {"PublicationExport", "export_publication", "is_publication_export"}:
        from artisan.storage import publication

        return getattr(publication, name)
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)


def __dir__() -> list[str]:
    return sorted(__all__)
