"""The store's filesystem as a curator's unit sees it."""

from __future__ import annotations

import os
from collections.abc import Iterator
from contextlib import AbstractContextManager, contextmanager
from functools import wraps
from os import PathLike
from pathlib import Path
from typing import TYPE_CHECKING, Any

import polars as pl
from fsspec import AbstractFileSystem

from artisan.execution.recording.curator_read_filesystem import (
    READ_MODES,
    READ_OPTIONS,
    read_captured,
)
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.curator_cache import CuratorCarrierRead
from artisan.storage.io.curator_external_reads import (
    capture_carrier,
    curator_carrier_read,
)

if TYPE_CHECKING:
    from artisan.storage.core.curator_view import CuratorView


class UnitFileSystem:
    """Read the files of the unit's own inputs from verified copies.

    ``files_root`` is a directory that only this unit writes. Every access outside it
    goes to the configured filesystem and counts as a wider read than the inputs.
    This is not an I/O sandbox: Python can open a path directly.
    """

    def __init__(
        self, view: CuratorView, fs: AbstractFileSystem, files_root: str
    ) -> None:
        self.files_root = files_root
        self._view = view
        self._fs = fs
        self._locations: dict[object, tuple[str, str]] | None = None
        self._open: dict[int, tuple[Any, AbstractContextManager[Path]]] = {}
        self._failure: Exception | None = None

    @property  # type: ignore[misc]
    def __class__(self) -> type[AbstractFileSystem]:
        """Pass the ``isinstance`` check of libraries that take a filesystem."""
        return type(self._fs)

    @property
    def protocol(self) -> str | tuple[str, ...]:
        """The URI schemes of the configured filesystem."""
        protocol: str | tuple[str, ...] = self._fs.protocol
        return protocol

    def open(self, path: str, mode: str = "rb", **kwargs: Any) -> Any:
        """Open a file. One of an own input is checked now and when it is closed.

        Raises:
            ArtifactIntegrityError: If its bytes differ from those recorded.
            OSError: If it is gone.
        """
        if self._is_private(path):
            return self._fs.open(path, mode, **kwargs)
        read = self._own_carrier(path)
        if read is None or mode not in READ_MODES or set(kwargs) - READ_OPTIONS:
            self._view.note_wider_read()
            return self._fs.open(path, mode, **kwargs)
        capture = capture_carrier(read, self._fs)
        with self._noting_failure():
            copy = capture.__enter__()
        key = id(capture)
        stream = read_captured(
            copy, read.uri, mode, kwargs, closed=lambda: self._release(key)
        )
        self._open[key] = stream, capture
        return stream

    def close(self) -> None:
        """Close what the unit left open.

        Raises:
            ArtifactIntegrityError: If a file of an input was not as recorded, even
                if the curator went on without it.
            OSError: If it was gone.
        """
        for stream, _ in list(self._open.values()):
            stream.close()
        if self._failure is not None:
            raise self._failure

    def _release(self, key: int) -> None:
        _, capture = self._open.pop(key)
        with self._noting_failure():
            capture.__exit__(None, None, None)

    @contextmanager
    def _noting_failure(self) -> Iterator[None]:
        try:
            yield
        except Exception as error:
            self._failure = error
            raise

    def _own_carrier(self, path: str) -> CuratorCarrierRead | None:
        own = self._view.unit_inputs or frozenset()
        with self._view.about(own):
            if self._locations is None:
                rows = (
                    self._view.scan(TablePath.ARTIFACT_LOCATIONS)
                    .filter(pl.col("artifact_id").is_in(sorted(own)))
                    .select("artifact_id", "uri")
                    .collect()
                )
                self._locations = {
                    self._fs._strip_protocol(uri): (artifact_id, uri)
                    for artifact_id, uri in rows.iter_rows()
                }
            found = self._locations.get(self._fs._strip_protocol(path))
            return None if found is None else curator_carrier_read(self._view, *found)

    def _is_private(self, path: object) -> bool:
        if not isinstance(path, str | PathLike):
            return False
        name = Path(os.path.normpath(self._fs._strip_protocol(path)))
        return name.is_relative_to(self.files_root)

    def __getattr__(self, name: str) -> Any:
        """Return a method that notes a wider read if a path is not private."""
        attribute = getattr(self._fs, name)
        if not callable(attribute):
            self._view.note_wider_read()
            return attribute

        @wraps(attribute)
        def call(*args: Any, **kwargs: Any) -> Any:
            paths = [
                item
                for item in (*args, *kwargs.values())
                if isinstance(item, str | PathLike)
            ]
            if not paths or not all(map(self._is_private, paths)):
                self._view.note_wider_read()
            return attribute(*args, **kwargs)

        return call
