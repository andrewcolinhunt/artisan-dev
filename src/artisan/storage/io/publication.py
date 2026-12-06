"""Publish immutable objects without exposing partially written bytes."""

from __future__ import annotations

import errno
import os
import posixpath
import re
import threading
import uuid
from contextlib import suppress

from fsspec import AbstractFileSystem
from fsspec.implementations.local import LocalFileSystem

from artisan.errors import StoreIntegrityError
from artisan.utils.hashing import compute_stream_digest


def is_publication_temporary(filename: str) -> bool:
    """Recognize an atomic publisher's local temporary basename."""
    return (
        re.fullmatch(r"[^/\\]+\.(?:parquet|json|log)\.tmp-[0-9a-f]{32}", filename)
        is not None
    )


def publish_immutable_bytes(fs: AbstractFileSystem, path: str, data: bytes) -> None:
    """Publish completed bytes once, allowing only identical retries.

    Local files use a same-directory hard link after flushing their contents.
    Non-local filesystems are rejected rather than substituting weaker
    publication guarantees.

    Raises:
        StoreIntegrityError: Publication is unsupported, fails, or conflicts.
    """
    if not isinstance(fs, LocalFileSystem):
        msg = f"Immutable publication is unsupported for {type(fs).__name__}"
        raise StoreIntegrityError(msg)
    if fs.exists(path):
        _require_identical(fs, path, data)
        _sync_existing_local(fs, path)
        return
    fs.makedirs(posixpath.dirname(path), exist_ok=True)
    try:
        _publish_local(fs, path, data)
    except FileExistsError:
        _require_identical(fs, path, data)
        _sync_existing_local(fs, path)
    _require_identical(fs, path, data)


def publish_immutable_file(
    fs: AbstractFileSystem,
    path: str,
    source_path: str,
    *,
    source_fs: AbstractFileSystem | None = None,
) -> None:
    """Publish a completed file with bounded transfer and identical-only retries.

    The source remains available on every path. Local publication links a
    flushed file; non-local destination filesystems are rejected. An uncertain
    publication never removes the destination.
    """
    source_fs = source_fs or fs
    if not isinstance(fs, LocalFileSystem):
        msg = f"Immutable publication is unsupported for {type(fs).__name__}"
        raise StoreIntegrityError(msg)
    expected = _file_digest(source_fs, source_path)
    if fs.exists(path):
        _require_file_digest(fs, path, expected)
        _sync_existing_local(fs, path)
        return
    fs.makedirs(posixpath.dirname(path), exist_ok=True)
    try:
        _publish_local_file(fs, path, source_fs, source_path, expected)
    except FileExistsError:
        _require_file_digest(fs, path, expected)
        _sync_existing_local(fs, path)
    _require_file_digest(fs, path, expected)


def _file_digest(fs: AbstractFileSystem, path: str) -> tuple[str, int]:
    with fs.open(path, "rb", cache_type="none") as stream:
        return compute_stream_digest(stream)


def _require_file_digest(
    fs: AbstractFileSystem, path: str, expected: tuple[str, int]
) -> None:
    if _file_digest(fs, path) != expected:
        msg = f"Conflicting immutable object {posixpath.basename(path)!r}"
        raise StoreIntegrityError(msg)


def _copy_file(
    source_fs: AbstractFileSystem,
    source_path: str,
    fs: AbstractFileSystem,
    path: str,
    expected: tuple[str, int],
) -> None:
    with (
        source_fs.open(source_path, "rb", cache_type="none") as source,
        fs.open(path, "xb", block_size=5 * 1024 * 1024) as destination,
    ):
        if compute_stream_digest(source, destination=destination) != expected:
            msg = "Immutable publication source changed while being copied"
            raise StoreIntegrityError(msg)


def _publish_local_file(
    fs: LocalFileSystem,
    path: str,
    source_fs: AbstractFileSystem,
    source_path: str,
    expected: tuple[str, int],
) -> None:
    final = str(fs._strip_protocol(path))
    if isinstance(source_fs, LocalFileSystem):
        source = str(source_fs._strip_protocol(source_path))
        with open(source, "rb") as stream:
            os.fsync(stream.fileno())
        try:
            os.link(source, final)
        except OSError as exc:
            if exc.errno != errno.EXDEV:
                raise
        else:
            _sync_directory_chain(os.path.dirname(final))
            return
    temporary = f"{final}.tmp-{uuid.uuid4().hex}"
    _copy_file(source_fs, source_path, fs, temporary, expected)
    with open(temporary, "rb") as stream:
        os.fsync(stream.fileno())
    os.link(temporary, final)
    _sync_directory_chain(os.path.dirname(final))
    with suppress(OSError):
        os.unlink(temporary)


def _require_identical(fs: AbstractFileSystem, path: str, data: bytes) -> None:
    """Verify the completed object, including ambiguous publication outcomes."""
    with fs.open(path, "rb") as stream:
        existing = stream.read()
    if existing != data:
        msg = f"Conflicting immutable object {posixpath.basename(path)!r}"
        raise StoreIntegrityError(msg)


def _publish_local(fs: LocalFileSystem, path: str, data: bytes) -> None:
    """Flush bytes, then link the final name without replacing existing data."""
    final = str(fs._strip_protocol(path))
    parent = os.path.dirname(final)
    temporary = f"{final}.tmp-{uuid.uuid4().hex}"
    try:
        descriptor = os.open(temporary, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o666)
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.link(temporary, final)
        _sync_directory_chain(parent)
    finally:
        with suppress(FileNotFoundError):
            os.unlink(temporary)


def _sync_existing_local(fs: LocalFileSystem, path: str) -> None:
    """Make a retry durable even when the original directory fsync failed."""
    local = str(fs._strip_protocol(path))
    descriptor = os.open(local, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)
    _sync_directory_chain(os.path.dirname(local))


_SYNCED_DIR_LOCK = threading.Lock()
_SYNCED_DIR_INODES: set[tuple[int, int, int, int, int, int]] = set()
_MAX_SYNCED_DIR_INODES = 4096


def _dir_sync_key(status: os.stat_result) -> tuple[int, int, int, int, int, int]:
    return (
        status.st_dev,
        status.st_ino,
        status.st_mtime_ns,
        status.st_ctime_ns,
        status.st_nlink,
        status.st_size,
    )


def _fsync_directory(directory: str) -> tuple[int, int, int, int, int, int]:
    descriptor = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
    try:
        key = _dir_sync_key(os.fstat(descriptor))
        os.fsync(descriptor)
        return key
    finally:
        os.close(descriptor)


def _sync_directory_chain(directory: str) -> None:
    """Persist new ancestor entries as well as the final publication link."""
    current = os.path.abspath(directory)
    synced: list[tuple[int, int, int, int, int, int]] = [_fsync_directory(current)]
    while True:
        parent = os.path.dirname(current)
        if parent == current:
            break
        current = parent
        parent_key = _dir_sync_key(os.stat(current))
        with _SYNCED_DIR_LOCK:
            if parent_key in _SYNCED_DIR_INODES:
                break
        synced.append(_fsync_directory(current))
    with _SYNCED_DIR_LOCK:
        if len(_SYNCED_DIR_INODES) + len(synced) > _MAX_SYNCED_DIR_INODES:
            _SYNCED_DIR_INODES.clear()
        _SYNCED_DIR_INODES.update(synced)
