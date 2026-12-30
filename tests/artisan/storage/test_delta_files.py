"""Slim Delta Lake I/O, persistent handles, and bounded-RSS streaming."""

from __future__ import annotations

import errno
import json
from datetime import UTC, date, datetime
from pathlib import Path

import polars as pl
import pyarrow.parquet as pq
import pytest
from deltalake import DeltaTable
from fixtures.retained_readers import Backend
from fsspec.implementations.local import LocalFileSystem

from artisan.storage.io.delta_files import (
    TABLE_CONFIGURATION,
    DeltaTablePool,
    append_streamed_parquet,
    create_delta_table,
    open_delta_table,
    table_exists,
)

SCHEMA = {"id": pl.String, "payload": pl.Binary, "origin_step_number": pl.Int64}


def _write_staged_parquets(tmp_path: Path, count: int = 5) -> list[Path]:
    paths: list[Path] = []
    for index in range(count):
        path = tmp_path / f"staged-{index}.parquet"
        pl.DataFrame(
            {
                "id": [f"item-{index}"],
                "payload": [bytes([index]) * 128],
                "origin_step_number": [7],
            },
            schema=SCHEMA,
        ).write_parquet(path)
        paths.append(path)
    return paths


def test_create_table_is_idempotent_and_sets_configuration(tmp_path: Path) -> None:
    uri = str(tmp_path / "table")
    fs = LocalFileSystem()
    assert not table_exists(uri, fs=fs)

    dt = create_delta_table(uri, SCHEMA)
    assert table_exists(uri, fs=fs)
    assert dt.metadata().configuration == TABLE_CONFIGURATION

    staged = _write_staged_parquets(tmp_path, count=2)
    assert (
        append_streamed_parquet(
            dt, staged, SCHEMA, key_column="id", statistics_columns=("id",)
        )
        == 2
    )

    reopened = create_delta_table(uri, SCHEMA)
    assert reopened.version() == 1
    assert pl.read_delta(reopened).sort("id").height == 2


def test_open_delta_table_can_reopen_exact_historical_version(
    backend_fs: Backend, tmp_path: Path
) -> None:
    _, storage, root = backend_fs
    options = storage.delta_storage_options()
    uri = f"{root}/bounded"
    dt = create_delta_table(uri, SCHEMA, storage_options=options)
    staged = _write_staged_parquets(tmp_path, count=3)

    assert (
        append_streamed_parquet(
            dt, staged[:2], SCHEMA, key_column="id", statistics_columns=("id",)
        )
        == 2
    )
    first_version = dt.version()
    assert (
        append_streamed_parquet(
            dt, staged[2:], SCHEMA, key_column="id", statistics_columns=("id",)
        )
        == 1
    )

    historical = open_delta_table(uri, version=first_version, storage_options=options)
    current = open_delta_table(uri, storage_options=options)
    assert historical.version() == 1
    assert pl.read_delta(historical).height == 2
    assert current.version() == 2
    assert pl.read_delta(current).height == 3


def test_append_streamed_parquet_rolls_multiple_files_in_one_version_and_dedups(
    backend_fs: Backend, tmp_path: Path
) -> None:
    _, storage, root = backend_fs
    options = storage.delta_storage_options()
    uri = f"{root}/bounded"
    dt = create_delta_table(uri, SCHEMA, storage_options=options)
    staged = _write_staged_parquets(tmp_path, count=5)

    written = append_streamed_parquet(
        dt,
        [*staged, staged[0]],
        SCHEMA,
        key_column="id",
        statistics_columns=("id",),
        target_file_bytes=1,
    )
    assert written == 5
    assert dt.version() == 1
    assert len(dt.file_uris()) == 5
    assert pl.read_delta(dt).sort("id")["id"].to_list() == [
        f"item-{i}" for i in range(5)
    ]

    # Re-appending already-present keys is a no-op with zero new versions.
    assert (
        append_streamed_parquet(
            dt, staged, SCHEMA, key_column="id", statistics_columns=("id",)
        )
        == 0
    )
    assert dt.version() == 1


def test_append_streamed_parquet_without_key_column_appends_all_rows(
    tmp_path: Path,
) -> None:
    uri = str(tmp_path / "table")
    dt = create_delta_table(uri, SCHEMA)
    staged = _write_staged_parquets(tmp_path, count=2)
    assert (
        append_streamed_parquet(
            dt,
            [*staged, staged[0]],
            SCHEMA,
            key_column=None,
            statistics_columns=("id",),
        )
        == 3
    )
    assert pl.read_delta(dt).height == 3


def test_disk_full_preserves_staged_source_cleans_temp_and_registers_no_version(
    backend_fs: Backend, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _, storage, root = backend_fs
    options = storage.delta_storage_options()
    uri = f"{root}/bounded"
    dt = create_delta_table(uri, SCHEMA, storage_options=options)
    staged = _write_staged_parquets(tmp_path, count=3)
    original = [p.read_bytes() for p in staged]

    write = pq.ParquetWriter.write_table
    calls: list[object] = []

    def full_on_second_file(self, *args, **kwargs):
        calls.append(self)
        if len(calls) == 2:
            raise OSError(errno.ENOSPC, "No space left on device")
        return write(self, *args, **kwargs)

    monkeypatch.setattr(pq.ParquetWriter, "write_table", full_on_second_file)
    with pytest.raises(OSError) as caught:
        append_streamed_parquet(
            dt,
            staged,
            SCHEMA,
            key_column="id",
            statistics_columns=("id",),
            target_file_bytes=1,
        )
    assert caught.value.errno == errno.ENOSPC
    assert [p.read_bytes() for p in staged] == original
    assert not list(Path(uri).glob(".tmp-*"))
    reopened = DeltaTable(uri, storage_options=options)
    assert reopened.version() == 0
    assert pl.read_delta(reopened).is_empty()


def test_ambiguous_transaction_keeps_committed_files(
    backend_fs: Backend, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _, storage, root = backend_fs
    options = storage.delta_storage_options()
    uri = f"{root}/bounded"
    dt = create_delta_table(uri, SCHEMA, storage_options=options)
    staged = _write_staged_parquets(tmp_path, count=2)
    commit = dt.create_write_transaction

    def committed_then_lost(*args, **kwargs):
        commit(*args, **kwargs)
        msg = "lost commit acknowledgement"
        raise OSError(msg)

    monkeypatch.setattr(dt, "create_write_transaction", committed_then_lost)
    with pytest.raises(OSError, match="lost commit acknowledgement"):
        append_streamed_parquet(
            dt,
            staged,
            SCHEMA,
            key_column="id",
            statistics_columns=("id",),
            target_file_bytes=1,
        )
    current = open_delta_table(uri, storage_options=options)
    assert current.version() == 1
    assert pl.read_delta(current).height == 2


@pytest.mark.parametrize(
    "timestamp_type", [pl.Datetime("us"), pl.Datetime("us", "UTC")]
)
def test_nested_and_temporal_values_round_trip_with_scalar_delta_statistics(
    tmp_path: Path, timestamp_type: pl.DataType
) -> None:
    schema = {
        "id": pl.String,
        "when": timestamp_type,
        "day": pl.Date,
        "nested": pl.List(pl.Struct({"value": pl.String})),
        "payload": pl.Binary,
    }
    frame = pl.DataFrame(
        {
            "id": ["one", None],
            "when": [datetime(2024, 1, 2, 3, 4, 5, 678901, tzinfo=UTC), None],
            "day": [date(2024, 1, 2), None],
            "nested": [[{"value": "entry"}], []],
            "payload": [b"secret", None],
        },
        schema=schema,
    )
    staged = tmp_path / "staged.parquet"
    frame.write_parquet(staged)
    table_dir = tmp_path / "delta"
    dt = create_delta_table(str(table_dir), schema)
    append_streamed_parquet(
        dt,
        [staged],
        schema,
        key_column=None,
        statistics_columns=("id", "when", "day"),
    )
    assert pl.read_delta(dt).equals(frame)
    actions = [
        json.loads(line)
        for line in (table_dir / "_delta_log/00000000000000000001.json")
        .read_text()
        .splitlines()
    ]
    stats = json.loads(
        next(action["add"]["stats"] for action in actions if "add" in action)
    )
    assert stats["numRecords"] == 2
    assert stats["minValues"] == {
        "id": "one",
        "when": "2024-01-02T03:04:05.678901Z",
        "day": "2024-01-02",
    }
    assert stats["nullCount"] == {"id": 1, "when": 1, "day": 1}
    assert "payload" not in stats["minValues"]
    assert "payload" not in stats["maxValues"]


def test_delta_table_pool_dedups_and_compacts_above_threshold(tmp_path: Path) -> None:
    pool = DeltaTablePool(str(tmp_path / "store"))
    pool.ensure_table("items", SCHEMA)
    assert pool.open_if_exists("missing") is None

    for idx in range(4):
        frame = pl.DataFrame(
            {
                "id": [f"k-{idx}", f"k-{idx}"],
                "payload": [b"data", b"data"],
                "origin_step_number": [idx, idx],
            },
            schema=SCHEMA,
        )
        assert (
            pool.append_dataframe("items", frame, SCHEMA, deduplicate_on=("id",)) == 1
        )
        assert (
            pool.append_dataframe("items", frame, SCHEMA, deduplicate_on=("id",)) == 0
        )

    dt = pool.open_if_exists("items")
    assert dt is not None
    assert len(dt.file_uris()) == 4
    assert pool.maybe_compact(["items"], min_files=10) == []
    assert pool.maybe_compact(["items"], min_files=3) == ["items"]
    assert len(dt.file_uris()) == 1
    assert pl.read_delta(dt).height == 4

    pool.invalidate()
    reopened = pool.open_if_exists("items")
    assert reopened is not None
    assert pl.read_delta(reopened).height == 4
