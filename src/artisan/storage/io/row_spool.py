"""Table rows from one stream, spilled to unpublished files under one byte budget."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from copy import deepcopy
from typing import Any

from fsspec import AbstractFileSystem

from artisan.storage.io.bounded_io import (
    BATCH_BYTES,
    iter_parquet_frames,
    value_size,
    write_parquet_rows,
)


class RowSpool:
    """Own the pending rows of several tables and the chunks already written.

    All tables share the byte budget, and only one chunk is written at a time.
    The caller owns the chunk files and removes them.
    """

    def __init__(
        self,
        temporary: Callable[[str], str],
        *,
        fs: AbstractFileSystem | None = None,
        max_bytes: int = BATCH_BYTES,
    ) -> None:
        """Bind where chunks go.

        Args:
            temporary: Returns an unused chunk path for a table's filename.
            fs: Filesystem that holds the chunks. Local by default.
            max_bytes: Pending bytes to hold across all tables.
        """
        self._temporary = temporary
        self._fs = fs
        self._max_bytes = max_bytes
        self._pending_bytes = 0
        self._pending: dict[str, list[dict[str, Any]]] = {}
        self.schemas: dict[str, dict[str, Any]] = {}
        self.chunks: dict[str, list[str]] = {}

    def add(self, filename: str, row: dict[str, Any], schema: dict[str, Any]) -> None:
        """Copy one row, writing pending rows first when it would not fit."""
        size = value_size(row)
        if self._pending_bytes and self._pending_bytes + size > self._max_bytes:
            self.flush()
        self.schemas[filename] = schema
        self._pending.setdefault(filename, []).append(deepcopy(row))
        self._pending_bytes += size
        if self._pending_bytes >= self._max_bytes:
            self.flush()

    def flush(self) -> None:
        """Write pending rows, keeping every completed chunk."""
        for filename, rows in list(self._pending.items()):
            path = self._temporary(filename)
            write_parquet_rows(path, rows, self.schemas[filename], fs=self._fs)
            self.chunks.setdefault(filename, []).append(path)
            del self._pending[filename]
        self._pending_bytes = 0

    def rows(self, filename: str) -> Iterator[dict[str, Any]]:
        """Read one table's rows in the order they were added."""
        for path in self.chunks.get(filename, ()):
            for frame in iter_parquet_frames(path, fs=self._fs):
                yield from frame.iter_rows(named=True)
        yield from self._pending.get(filename, ())
