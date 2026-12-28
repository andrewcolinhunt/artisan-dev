"""Verified artifacts stay readable after their content leaves memory."""

from __future__ import annotations

import gc
import random
import weakref
from collections.abc import Iterator, Sequence

import pytest

from artisan.errors import StoreIntegrityError
from artisan.schemas import Artifact, CSVArtifact, MetricArtifact
from artisan.storage.io import bounded_artifacts
from artisan.storage.io.bounded_artifacts import BoundedArtifacts
from artisan.storage.io.bounded_io import iter_parquet_rows, write_parquet_rows

SIZE = 10


@pytest.fixture(autouse=True)
def _small_limits(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(bounded_artifacts, "RECORD_BYTES", 1)
    monkeypatch.setattr(bounded_artifacts, "READ_AHEAD_BYTES", 2 * SIZE)


class Rows:
    """Stored rows of two types that build new artifacts on every read."""

    def __init__(self, count: int) -> None:
        self.reads: list[tuple[str, list[int]]] = []
        self.alive: list[weakref.ref[Artifact]] = []
        self.content = BoundedArtifacts(self.read, max_bytes=3 * SIZE)
        self.ids = []
        for kind in ("csv", "metric"):
            for position in range(count):
                artifact = self.build(kind, position)
                self.ids.append(artifact.artifact_id)
                self.content.add(artifact, SIZE, position)

    def build(self, kind: str, position: int) -> Artifact:
        artifact: Artifact = (
            CSVArtifact.draft(f"value\n{position}\n".encode(), f"{position}.csv", 1)
            if kind == "csv"
            else MetricArtifact.draft({"value": position}, f"{position}.json", 1)
        ).finalize()
        self.alive.append(weakref.ref(artifact))
        return artifact

    def read(self, kind: str, positions: Sequence[int]) -> Iterator[Artifact]:
        self.reads.append((kind, list(positions)))
        return (self.build(kind, position) for position in positions)

    def held(self) -> int:
        gc.collect()
        return sum(item() is not None for item in self.alive)


def test_content_is_read_again_in_stored_order_within_the_limit() -> None:
    rows = Rows(8)
    assert list(rows.content) == rows.ids
    assert rows.held() == 3
    for artifact_id, artifact in rows.content.items():
        assert artifact.artifact_id == artifact_id
        assert rows.held() <= 7
    assert rows.reads == [
        ("csv", [3, 4]),
        ("csv", [5, 6]),
        ("csv", [7]),
        ("metric", [0, 1]),
        ("metric", [2, 3]),
        ("metric", [4, 5]),
        ("metric", [6, 7]),
    ]


def test_any_lookup_order_returns_the_requested_artifact() -> None:
    rows = Rows(8)
    shuffled = random.Random(0).sample(rows.ids, len(rows.ids))
    assert [rows.content[key].artifact_id for key in shuffled] == shuffled
    assert rows.content.artifact_type(rows.ids[-1]) == "metric"


def test_an_artifact_above_the_limit_is_read_alone(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(bounded_artifacts, "READ_AHEAD_BYTES", 1)
    rows = Rows(5)
    assert rows.content[rows.ids[4]].artifact_id == rows.ids[4]
    assert rows.reads == [("csv", [4])]


def test_a_repeated_or_vanished_row_is_refused() -> None:
    rows = Rows(5)
    with pytest.raises(StoreIntegrityError, match="repeat a content identity"):
        rows.content.add(rows.build("csv", 0), SIZE, 9)
    content = BoundedArtifacts(lambda _kind, _positions: iter(()), max_bytes=1)
    content.add(rows.build("csv", 0), SIZE, 0)
    with pytest.raises(StoreIntegrityError, match="no longer readable"):
        content[rows.ids[0]]


def test_parquet_rows_are_read_by_position_across_row_groups(tmp_path) -> None:
    path = str(tmp_path / "rows.parquet")
    rows = [{"value": f"{index:04d}"} for index in range(10)]
    schema = CSVArtifact.POLARS_SCHEMA["artifact_id"]
    write_parquet_rows(path, rows, {"value": schema}, max_bytes=50)
    for positions in ([0, 9], [3, 4, 5], list(range(10)), []):
        assert list(iter_parquet_rows(path, positions)) == [
            rows[position] for position in positions
        ]
