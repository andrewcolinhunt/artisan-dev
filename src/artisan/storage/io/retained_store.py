"""Explicit initialization and read-only opening of Artisan Delta stores."""

from __future__ import annotations

import os
from collections.abc import Sequence

import polars as pl
from fsspec import AbstractFileSystem
from fsspec.implementations.local import LocalFileSystem
from fsspec.utils import get_protocol

from artisan.errors import StoreIntegrityError
from artisan.schemas.artifact.external import validate_persistable_uri
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.storage._publication_filesystem import _PublicationFileSystem
from artisan.storage.core.store_format import (
    assert_retained_store,
    assert_writable_store,
    initialize_retained_store,
)
from artisan.storage.core.table_schemas import (
    FRAMEWORK_SCHEMAS,
    get_physical_schema_for_path,
    is_content_table_path,
)
from artisan.storage.io.delta_files import open_delta_table, table_exists
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.writer_lock import open_store_writer
from artisan.utils.path import uri_join, uri_parent


def require_local_storage(
    storage: StorageConfig | None = None,
    *,
    fs: AbstractFileSystem | None = None,
    roots: Sequence[str] = (),
) -> None:
    """Reject non-local pipeline store configurations before backend resolution."""
    if storage is not None and not storage.is_local:
        msg = (
            "Remote pipeline stores are currently unsupported; configure a "
            "local filesystem store (StorageConfig(protocol='file'))."
        )
        raise ValueError(msg)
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
    delta_root: str | os.PathLike[str],
    files_root: str | os.PathLike[str] | None,
    *,
    protocols: str | tuple[str, ...],
) -> str:
    """Validate a read binding, defaulting local stores to sibling ``files``."""
    delta_root = os.fspath(delta_root)
    files_root = None if files_root is None else os.fspath(files_root)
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
    delta_root: str | os.PathLike[str],
    *,
    files_root: str | os.PathLike[str] | None = None,
    storage: StorageConfig | None = None,
    fs: AbstractFileSystem | None = None,
    storage_options: dict[str, str] | None = None,
    writer: str | None = None,
) -> RetainedCommitter:
    """Open and validate all registered tables without initialization or recovery."""
    committer = bind_configured_store(
        delta_root,
        files_root=files_root,
        storage=storage,
        fs=fs,
        storage_options=storage_options,
        writer=writer,
    )
    with committer.close_on_failure():
        assert_retained_store(committer.delta_root, committer.fs)
        _validate_required_tables(committer)
    return committer


def bind_configured_store(
    delta_root: str | os.PathLike[str],
    *,
    files_root: str | os.PathLike[str] | None = None,
    storage: StorageConfig | None = None,
    fs: AbstractFileSystem | None = None,
    storage_options: dict[str, str] | None = None,
    writer: str | None = None,
) -> RetainedCommitter:
    """Bind a store root without eagerly validating every table."""
    if storage is not None and (fs is not None or storage_options is not None):
        msg = "Supply StorageConfig or filesystem/storage_options, not both"
        raise ValueError(msg)
    delta_root = os.fspath(delta_root)
    files_root = None if files_root is None else os.fspath(files_root)
    storage = StorageConfig() if storage is None else storage
    require_local_storage(
        storage,
        fs=fs,
        roots=(delta_root,) if files_root is None else (delta_root, files_root),
    )
    files_root = resolve_store_files_root(
        delta_root, files_root, protocols=LocalFileSystem.protocol
    )
    return _bind_retained_store(
        delta_root,
        files_root,
        fs=storage.filesystem() if fs is None else fs,
        storage_options=storage.delta_storage_options()
        if storage_options is None
        else storage_options,
        writer=writer,
    )


def create_retained_store(
    delta_root: str | os.PathLike[str],
    files_root: str | os.PathLike[str],
    *,
    fs: AbstractFileSystem,
    storage_options: dict[str, str] | None = None,
    writer: str = "store creation",
) -> RetainedCommitter:
    """Create all framework and registered artifact tables or open an existing store."""
    delta_root = os.fspath(delta_root)
    files_root = os.fspath(files_root)
    _validate_roots(delta_root, files_root, fs)
    initialize_retained_store(delta_root, fs)
    committer = _committer(delta_root, files_root, fs, storage_options, writer=writer)
    with committer.close_on_failure(), committer._lock:
        required = _required_tables()
        existing: dict[str, bool] = {}
        for path in required:
            if table_exists(uri_join(delta_root, path), fs=fs):
                _validate_table_schema(committer, path)
                existing[path] = _table_has_rows(committer, path)
        if any(
            path not in existing and not is_content_table_path(path)
            for path in required
        ) and any(existing.values()):
            msg = "Cannot initialize missing tables after store data was written"
            raise StoreIntegrityError(msg)
        committer.initialize()
    return committer


def open_retained_store(
    delta_root: str | os.PathLike[str],
    files_root: str | os.PathLike[str],
    *,
    fs: AbstractFileSystem,
    storage_options: dict[str, str] | None = None,
    writer: str | None = None,
) -> RetainedCommitter:
    """Validate every registered physical table without modifying the store."""
    delta_root = os.fspath(delta_root)
    files_root = os.fspath(files_root)
    committer = _bind_retained_store(
        delta_root, files_root, fs=fs, storage_options=storage_options, writer=writer
    )
    with committer.close_on_failure():
        assert_retained_store(delta_root, fs)
        _validate_required_tables(committer)
    return committer


def _validate_required_tables(committer: RetainedCommitter) -> None:
    required = _required_tables()
    for path in required:
        exists = table_exists(uri_join(committer.delta_root, path), fs=committer.fs)
        if not is_content_table_path(path) and not exists:
            msg = f"Store is missing required table {path!r}"
            raise StoreIntegrityError(msg)
        if exists:
            _validate_table_schema(committer, path)


def _validate_table_schema(committer: RetainedCommitter, path: str) -> None:
    expected = get_physical_schema_for_path(path)
    dt = open_delta_table(
        uri_join(committer.delta_root, path),
        storage_options=committer.storage_options,
    )
    actual = dict(pl.scan_delta(dt).collect_schema())
    if actual != expected:
        msg = f"Table {path!r} schema does not match registered schema"
        raise StoreIntegrityError(msg)


def _table_has_rows(committer: RetainedCommitter, path: str) -> bool:
    dt = open_delta_table(
        uri_join(committer.delta_root, path),
        storage_options=committer.storage_options,
    )
    if not dt.file_uris():
        return False
    first_col = next(iter(get_physical_schema_for_path(path)))
    return pl.scan_delta(dt).select(first_col).limit(1).collect().height > 0


def _required_tables() -> tuple[str, ...]:
    return tuple(
        sorted(
            {
                *(table.value for table in FRAMEWORK_SCHEMAS),
                *(defn.table_path for defn in ArtifactTypeDef.get_all().values()),
            }
        )
    )


def _validate_roots(delta_root: str, files_root: str, fs: AbstractFileSystem) -> None:
    require_local_storage(fs=fs, roots=(delta_root, files_root))
    if not delta_root.strip() or not files_root.strip():
        msg = "Stores require explicit nonempty Delta and files roots"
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
    writer: str | None,
) -> RetainedCommitter:
    _validate_roots(delta_root, files_root, fs)
    return _committer(delta_root, files_root, fs, storage_options, writer=writer)


def _committer(
    delta_root: str,
    files_root: str,
    fs: AbstractFileSystem,
    storage_options: dict[str, str] | None,
    *,
    writer: str | None,
) -> RetainedCommitter:
    options = dict(storage_options or {})
    access = None
    if writer is not None:
        assert_retained_store(delta_root, fs)
        access = open_store_writer(delta_root, writer, fs=fs)
    return RetainedCommitter(
        delta_root, files_root, fs=fs, storage_options=options, writer=access
    )
