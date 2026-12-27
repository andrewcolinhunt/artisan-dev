"""Verified artifacts by ID, with a bound on the content held in memory."""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping, Sequence
from itertools import islice
from typing import Any, NamedTuple, cast

from artisan.errors import StoreIntegrityError
from artisan.schemas.artifact.base import Artifact
from artisan.storage.io.bounded_io import BATCH_BYTES

RECORD_BYTES = 4 * 1024
READ_AHEAD_BYTES = 4 * 1024 * 1024


class _Stored(NamedTuple):
    """Where the row of one artifact can be read again."""

    order: int
    artifact_type: str
    size: int
    position: Any


class BoundedArtifacts(Mapping[str, Artifact]):
    """Verified artifacts by ID, in stored order.

    Content stays in memory until it fills one batch, so a small result is read
    once. Any later artifact larger than ``RECORD_BYTES`` is read again when it is
    looked up, together with those stored after it.
    """

    def __init__(
        self,
        read: Callable[[str, Sequence[Any]], Iterator[Artifact]],
        *,
        max_bytes: int = BATCH_BYTES,
    ) -> None:
        """Bind the reader of stored rows.

        Args:
            read: Reads and verifies the artifacts of one type at ascending
                positions.
            max_bytes: Content to hold, and separately to keep from later reads.
        """
        self._read = read
        self._max_bytes = max_bytes
        self._stored: dict[str, _Stored] = {}
        self._order: list[str] = []
        self._held: dict[str, Artifact] = {}
        self._held_bytes = 0
        self._recent: dict[str, Artifact] = {}
        self._recent_bytes = 0

    def add(self, artifact: Artifact, size: int, position: Any) -> None:
        """Record one verified artifact and hold its content if there is room."""
        artifact_id = cast(str, artifact.artifact_id)
        if artifact_id in self._stored:
            msg = "Retained artifact rows repeat a content identity"
            raise StoreIntegrityError(msg)
        self._stored[artifact_id] = _Stored(
            len(self._order), artifact.artifact_type, size, position
        )
        self._order.append(artifact_id)
        if size <= RECORD_BYTES or self._held_bytes + size <= self._max_bytes:
            self._held[artifact_id] = artifact
            self._held_bytes += size

    def artifact_type(self, artifact_id: str) -> str:
        """Return an artifact's type without reading its content."""
        return self._stored[artifact_id].artifact_type

    def __getitem__(self, artifact_id: str) -> Artifact:
        for content in (self._held, self._recent):
            if artifact_id in content:
                return content[artifact_id]
        return self._load(artifact_id)

    def __contains__(self, artifact_id: object) -> bool:
        return artifact_id in self._stored

    def __iter__(self) -> Iterator[str]:
        return iter(self._order)

    def __len__(self) -> int:
        return len(self._order)

    def _load(self, artifact_id: str) -> Artifact:
        first = self._stored[artifact_id]
        positions = [first.position]
        size = first.size
        for key in islice(self._order, first.order + 1, None):
            item = self._stored[key]
            size += item.size
            if item.artifact_type != first.artifact_type or size > READ_AHEAD_BYTES:
                break
            if key not in self._held and key not in self._recent:
                positions.append(item.position)
        requested = None
        for artifact in self._read(first.artifact_type, positions):
            key = cast(str, artifact.artifact_id)
            if key == artifact_id:
                requested = artifact
            self._recent[key] = artifact
            self._recent_bytes += self._stored[key].size
            while self._recent_bytes > self._max_bytes and len(self._recent) > 1:
                oldest = next(iter(self._recent))
                del self._recent[oldest]
                self._recent_bytes -= self._stored[oldest].size
        if requested is None:
            msg = "Stored artifact row is no longer readable"
            raise StoreIntegrityError(msg)
        return requested
