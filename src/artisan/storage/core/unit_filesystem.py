"""The store's filesystem as a curator's unit sees it."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import AbstractContextManager, contextmanager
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

    Every other access goes to the configured filesystem and counts as a wider read
    than the inputs. This is not an I/O sandbox: Python can open a path directly.
    """

    def __init__(self, view: CuratorView, fs: AbstractFileSystem) -> None:
        self._view = view
        self._fs = fs
        self._locations: dict[object, tuple[str, str]] | None = None
        self._open: dict[int, tuple[Any, AbstractContextManager[Path]]] = {}
        self._failure: Exception | None = None

    @property  # type: ignore[misc]
    def __class__(self) -> type[AbstractFileSystem]:
        """Pass the ``isinstance`` check of libraries that take a filesystem."""
        return type(self._fs)

    def open(self, path: str, mode: str = "rb", **kwargs: Any) -> Any:
        """Open a file. One of an own input is checked now and when it is closed.

        Raises:
            ArtifactIntegrityError: If its bytes differ from those recorded.
            OSError: If it is gone.
        """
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

    def __getattr__(self, name: str) -> Any:
        self._view.note_wider_read()
        return getattr(self._fs, name)
