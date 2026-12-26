"""Explicit initialization and read-only opening of the retained store domain."""

from __future__ import annotations

from collections.abc import Sequence

import polars as pl
from fsspec import AbstractFileSystem
from fsspec.implementations.local import LocalFileSystem
from fsspec.utils import get_protocol

from artisan.errors import StoreIntegrityError
from artisan.schemas.artifact.external import validate_persistable_uri
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.storage._publication_filesystem import _PublicationFileSystem
from artisan.storage.core.assignment_schema import ASSIGNMENT_DECISIONS_PATH
from artisan.storage.core.store_format import (
    assert_writable_store,
    initialize_retained_store,
)
from artisan.storage.core.table_schemas import (
    FRAMEWORK_SCHEMAS,
    get_physical_schema_for_path,
    is_content_table_path,
)
from artisan.storage.io.assignment_journal import AssignmentJournal
from artisan.storage.io.delta_files import DeltaSnapshot
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_plan import retained_table_paths
from artisan.utils.path import uri_join, uri_parent


def require_local_storage(
    storage: StorageConfig | None = None,
    *,
    fs: AbstractFileSystem | None = None,
    roots: Sequence[str] = (),
) -> None:
    """Reject non-local pipeline store configurations before backend resolution.

    Args:
        storage: Optional storage configuration to validate.
        fs: Optional filesystem instance to validate.
        roots: Optional store root paths or URIs to validate.

    Raises:
        ValueError: When storage, filesystem, or any non-empty root is not local.
    """
    if storage is not None and not storage.is_local:
        msg = (
            "Remote pipeline stores are currently unsupported; configure a "
            "local filesystem store (StorageConfig(protocol='file'))."
        )
        raise ValueError(msg)
    # Permit read-only local publication views so callers still hit
    # assert_writable_store and receive IncompatibleStoreError.
    if (
        fs is not None
        and not isinstance(fs, LocalFileSystem)
        and not isinstance(fs, _PublicationFileSystem)
    ):
        msg = (
            "Remote pipeline stores are currently unsupported; configure a "
            "local filesystem store (StorageConfig(protocol='file'))."
        )
        raise ValueError(msg)
    for root in roots:
        if root and get_protocol(root) not in {"file", "local"}:
            msg = (
                "Remote pipeline store roots are currently unsupported; "
                "use local filesystem paths."
            )
            raise ValueError(msg)


def resolve_store_files_root(
    delta_root: str,
    files_root: str | None,
    *,
    protocols: str | tuple[str, ...],
) -> str:
    """Validate a read binding, defaulting only local stores to sibling files.

    This performs no filesystem access. A custom or nonlocal carrier root must
    come from the caller, never from artifact locations stored in the database.
    """
    protocols = (protocols,) if isinstance(protocols, str) else protocols
    if not delta_root.strip():
        msg = "Storage requires nonempty Delta and files roots"
        raise ValueError(msg)
    if files_root is None:
        if "file" not in protocols:
            msg = "Nonlocal storage requires an explicit files_root"
            raise ValueError(msg)
        files_root = uri_join(uri_parent(delta_root), "files")
    for root in (delta_root, files_root):
        if not root.strip():
            msg = "Storage requires nonempty Delta and files roots"
            raise ValueError(msg)
        validate_persistable_uri(root)
        if get_protocol(root) not in protocols:
            msg = "Root protocol differs from the configured storage backend"
            raise ValueError(msg)
    return files_root


def open_configured_store(
    delta_root: str,
    *,
    files_root: str | None = None,
    storage: StorageConfig | None = None,
    fs: AbstractFileSystem | None = None,
    storage_options: dict[str, str] | None = None,
) -> RetainedCommitter:
    """Open and validate all registered tables without initialization or recovery."""
    committer = bind_configured_store(
        delta_root,
        files_root=files_root,
        storage=storage,
        fs=fs,
        storage_options=storage_options,
    )
    _validate_required_tables(committer)
    return committer


def bind_configured_store(
    delta_root: str,
    *,
    files_root: str | None = None,
    storage: StorageConfig | None = None,
    fs: AbstractFileSystem | None = None,
    storage_options: dict[str, str] | None = None,
) -> RetainedCommitter:
    """Bind a retained domain for a reader that validates the tables it opens."""
    if storage is not None and (fs is not None or storage_options is not None):
        msg = "Supply StorageConfig or filesystem/storage_options, not both"
        raise ValueError(msg)
    delta_root = str(delta_root)
    files_root = None if files_root is None else str(files_root)
    storage = StorageConfig() if storage is None else storage
    require_local_storage(
        storage,
        fs=fs,
        roots=(delta_root,) if files_root is None else (delta_root, files_root),
    )
    files_root = resolve_store_files_root(
        delta_root,
        files_root,
        protocols=LocalFileSystem.protocol,
    )
    return _bind_retained_store(
        delta_root,
        files_root,
        fs=storage.filesystem() if fs is None else fs,
        storage_options=storage.delta_storage_options()
        if storage_options is None
        else storage_options,
    )


def create_retained_store(
    delta_root: str,
    files_root: str,
    *,
    fs: AbstractFileSystem,
    storage_options: dict[str, str] | None = None,
) -> RetainedCommitter:
    """Create all registered tables or finish the same domain's initialization.

    The caller must register trusted application schemas first and exclusively own
    initialization. Missing framework tables can be created only while every
    existing table is empty. The table of an artifact type can be created later,
    while the store holds no artifact of that type. Foreign stores, inspection
    publications and unlabeled nonempty roots reject. This does not recover
    selected results or accept staged deliveries.
    """
    _validate_roots(delta_root, files_root, fs)
    initialize_retained_store(delta_root, fs)
    committer = _committer(delta_root, files_root, fs, storage_options)
    required = _required_tables()
    existing = {
        path: _validate_table(committer, path)
        for path in required
        if fs.exists(uri_join(delta_root, path, "_delta_log"))
    }
    if any(
        path not in existing and not is_content_table_path(path) for path in required
    ) and any(_has_rows(table) for table in existing.values()):
        msg = "Cannot initialize missing tables after retained store data was written"
        raise StoreIntegrityError(msg)
    committer.journal.initialize()
    committer.initialize()
    initialize_framework_tables(committer)
    return committer


def open_retained_store(
    delta_root: str,
    files_root: str,
    *,
    fs: AbstractFileSystem,
    storage_options: dict[str, str] | None = None,
) -> RetainedCommitter:
    """Validate every registered physical table without changing the store.

    Roots and backend options are supplied explicitly; no locator or recorded
    module authorizes their discovery. Opening checks schemas, not all historical
    payloads. Selected reads and mutations retain their own exact evidence checks.
    A missing table rejects, except the table of an artifact type that has no
    artifacts in the store. Opening never creates a table or recovers a result.
    """
    committer = _bind_retained_store(
        delta_root, files_root, fs=fs, storage_options=storage_options
    )
    _validate_required_tables(committer)
    return committer


def _validate_required_tables(committer: RetainedCommitter) -> None:
    required = _required_tables()
    for path in required:
        log_path = uri_join(committer.delta_root, path, "_delta_log")
        if not is_content_table_path(path) and not committer.fs.exists(log_path):
            msg = f"Retained store is missing required table {path!r}"
            raise StoreIntegrityError(msg)
    for path in required:
        _validate_table(committer, path)


def initialize_framework_tables(committer: RetainedCommitter) -> None:
    """Explicitly initialize the shared curator and lifecycle physical tables."""
    for table in FRAMEWORK_SCHEMAS:
        path = uri_join(committer.delta_root, table.value)
        if not committer.fs.exists(uri_join(path, "_delta_log")):
            pl.DataFrame(schema=get_physical_schema_for_path(table)).write_delta(
                path, storage_options=committer.storage_options
            )
        committer._snapshot(table.value)


def _required_tables() -> tuple[str, ...]:
    return tuple(
        sorted(
            {
                *retained_table_paths(),
                *(table.value for table in FRAMEWORK_SCHEMAS),
                ASSIGNMENT_DECISIONS_PATH,
            }
        )
    )


def _validate_table(committer: RetainedCommitter, path: str) -> DeltaSnapshot:
    if path == ASSIGNMENT_DECISIONS_PATH:
        return committer.journal._snapshot()
    return committer._snapshot(path)


def _has_rows(table: DeltaSnapshot) -> bool:
    return any(
        not frame.is_empty()
        for frame in table.iter_frames(columns=[next(iter(table.schema))])
    )


def _validate_roots(delta_root: str, files_root: str, fs: AbstractFileSystem) -> None:
    require_local_storage(fs=fs, roots=(delta_root, files_root))
    if not delta_root.strip() or not files_root.strip():
        msg = "Retained stores require explicit nonempty Delta and files roots"
        raise ValueError(msg)
    validate_persistable_uri(delta_root)
    validate_persistable_uri(files_root)
    assert_writable_store(delta_root, fs)


def _bind_retained_store(
    delta_root: str,
    files_root: str,
    *,
    fs: AbstractFileSystem,
    storage_options: dict[str, str] | None,
) -> RetainedCommitter:
    _validate_roots(delta_root, files_root, fs)
    return _committer(delta_root, files_root, fs, storage_options)


def _committer(
    delta_root: str,
    files_root: str,
    fs: AbstractFileSystem,
    storage_options: dict[str, str] | None,
) -> RetainedCommitter:
    options = dict(storage_options or {})
    journal = AssignmentJournal(delta_root, fs=fs, storage_options=options)
    return RetainedCommitter(
        delta_root, files_root, journal, fs=fs, storage_options=options
    )
