"""Atomic file publication helpers using fsync and rename/hard-link."""

from __future__ import annotations

import errno
import os
import posixpath
import re
import shutil
import uuid
from contextlib import suppress
from pathlib import Path

from fsspec import AbstractFileSystem
from fsspec.implementations.local import LocalFileSystem

from artisan.errors import StoreIntegrityError


def is_publication_temporary(filename: str) -> bool:
    """Recognize a local temporary basename created during atomic publication."""
    return (
        re.fullmatch(
            r"(?:\.tmp-[^/\\]+|[^/\\]+\.(?:parquet|json|log)\.tmp-[0-9a-f]{32})",
            filename,
        )
        is not None
    )


def fsync_directory(directory: str | Path) -> None:
    """Perform a single best-effort fsync on one directory (not ancestors)."""
    with suppress(OSError):
        fd = os.open(str(directory), os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def atomic_write_bytes(path: str | Path, data: bytes) -> None:
    """Write bytes via temp file + fsync + atomic os.replace + parent dir fsync."""
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    tmp = target.parent / f"{target.name}.tmp-{uuid.uuid4().hex}"
    try:
        fd = os.open(str(tmp), os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o666)
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(tmp, target)
        fsync_directory(target.parent)
    finally:
        with suppress(OSError):
            tmp.unlink(missing_ok=True)


def publish_immutable_bytes(fs: AbstractFileSystem, path: str, data: bytes) -> None:
    """Publish bytes once via temp file + fsync + os.link (identical retries allowed)."""
    if not isinstance(fs, LocalFileSystem):
        msg = f"Immutable publication is unsupported for {type(fs).__name__}"
        raise StoreIntegrityError(msg)
    final = str(fs._strip_protocol(path))
    if os.path.exists(final):
        with open(final, "rb") as stream:
            if stream.read() != data:
                msg = f"Conflicting immutable object {posixpath.basename(path)!r}"
                raise StoreIntegrityError(msg)
        return
    parent = os.path.dirname(final)
    os.makedirs(parent, exist_ok=True)
    temporary = f"{final}.tmp-{uuid.uuid4().hex}"
    try:
        fd = os.open(temporary, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o666)
        with os.fdopen(fd, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        try:
            os.link(temporary, final)
        except FileExistsError:
            with open(final, "rb") as stream:
                if stream.read() != data:
                    msg = f"Conflicting immutable object {posixpath.basename(path)!r}"
                    raise StoreIntegrityError(msg) from None
            return
        fsync_directory(parent)
    finally:
        with suppress(FileNotFoundError):
            os.unlink(temporary)


def publish_immutable_file(
    fs: AbstractFileSystem,
    path: str,
    source_path: str,
    *,
    source_fs: AbstractFileSystem | None = None,
) -> None:
    """Publish a content-addressed file into files_root via fsync + os.link."""
    source_fs = source_fs or fs
    if not isinstance(fs, LocalFileSystem):
        msg = f"Immutable publication is unsupported for {type(fs).__name__}"
        raise StoreIntegrityError(msg)
    final = str(fs._strip_protocol(path))
    if os.path.exists(final):
        return
    parent = os.path.dirname(final)
    os.makedirs(parent, exist_ok=True)
    if isinstance(source_fs, LocalFileSystem):
        source = str(source_fs._strip_protocol(source_path))
        with open(source, "rb") as stream:
            os.fsync(stream.fileno())
        try:
            os.link(source, final)
            fsync_directory(parent)
            return
        except FileExistsError:
            return
        except OSError as exc:
            if exc.errno != errno.EXDEV:
                raise
    temporary = os.path.join(parent, f".tmp-{uuid.uuid4().hex}")
    try:
        with (
            source_fs.open(source_path, "rb", cache_type="none") as src,
            open(temporary, "xb") as dst,
        ):
            shutil.copyfileobj(src, dst, length=5 * 1024 * 1024)
            dst.flush()
            os.fsync(dst.fileno())
        try:
            os.link(temporary, final)
        except FileExistsError:
            return
        fsync_directory(parent)
    finally:
        with suppress(FileNotFoundError):
            os.unlink(temporary)
