"""Open the store that a curator's unit was admitted to read."""

from __future__ import annotations

from fsspec.implementations.local import LocalFileSystem

from artisan.schemas.execution.admission import AdmissionRecord
from artisan.storage.core.artifact_store import ArtifactStore
from artisan.storage.core.fixed_store_view import open_store_view
from artisan.storage.io.retained_store import open_retained_store


def open_admitted_store(
    record: AdmissionRecord, *, delta_root: str, files_root: str
) -> ArtifactStore:
    """Return a read-only store that shows only the view in the unit's admission.

    Raises:
        StoreIntegrityError: If a commit that the view covers is missing or changed.
    """
    if record.view is None:
        msg = "This unit was not admitted to read the store"
        raise ValueError(msg)
    fs = LocalFileSystem()
    committer = open_retained_store(delta_root, files_root, fs=fs)
    view = open_store_view(committer, record.view)
    view.bind_unit(record)
    return ArtifactStore(delta_root, fs=fs, files_root=files_root, _view=view)
