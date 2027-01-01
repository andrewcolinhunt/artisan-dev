"""List and inspect persisted pipeline runs.

Read one verified lifecycle snapshot and aggregate one row per pipeline run.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    import polars as pl

    from artisan.schemas.execution.storage_config import StorageConfig
    from artisan.storage._retained_publication import PublicationExport


def list_runs(
    delta_root: PublicationExport | str | os.PathLike[str],
    *,
    files_root: str | None = None,
    storage: StorageConfig | None = None,
) -> pl.DataFrame:
    """List all pipeline runs recorded in a live store or publication export.

    Each call verifies the current lifecycle and its control evidence. Only
    tables needed for that proof are opened.

    Args:
        delta_root: Live Delta root path, a ``PublicationExport`` instance, or
            a directory path containing a publication export.
        files_root: Managed carrier root. Local stores default to sibling files;
            nonlocal stores require an explicit root.
        storage: Storage configuration for cloud backends. Defaults to
            local filesystem.

    Returns:
        DataFrame with columns ``pipeline_run_id``, ``run_name``,
        ``step_count``, ``status``, ``has_failures``, ``started_at``,
        ``ended_at`` — one row per run, ordered by ``started_at`` descending
        (nulls last) then ``pipeline_run_id`` ascending. ``run_name`` is null
        for a diagnostic replay.

    Raises:
        StoreIntegrityError: Required evidence is missing or inconsistent.
        DeltaError: The Delta reader cannot decode a table's transaction log.
    """
    from fsspec.implementations.local import LocalFileSystem

    from artisan.orchestration.engine.publication_runs import list_publication_runs
    from artisan.orchestration.engine.retained_run_status import list_retained_runs
    from artisan.storage._retained_publication import PublicationExport
    from artisan.storage.io.retained_store import (
        bind_configured_store,
        require_local_storage,
    )
    from artisan.storage.publication import is_publication_export

    if isinstance(delta_root, PublicationExport):
        return list_publication_runs(delta_root)
    root = os.fspath(delta_root)
    require_local_storage(
        storage,
        roots=(root,) if files_root is None else (root, str(files_root)),
    )
    if is_publication_export(root):
        local_path = Path(LocalFileSystem._strip_protocol(root))
        return list_publication_runs(PublicationExport(local_path))
    return list_retained_runs(
        bind_configured_store(root, files_root=files_root, storage=storage)
    )
