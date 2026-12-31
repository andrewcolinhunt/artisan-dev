"""Slim Delta Lake I/O, persistent controller handles, and bounded-RSS streaming.

Uses only documented public deltalake, pyarrow, and polars APIs: zero custom
_delta_log parsers and zero StatStamp caches.
"""

from __future__ import annotations

import json
import math
import os
import time
import uuid
from collections.abc import Iterable, Mapping, Sequence
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any, cast

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
from deltalake import DeltaTable, write_deltalake
from deltalake.transaction import AddAction, CommitProperties
from fsspec import AbstractFileSystem
from fsspec.implementations.local import LocalFileSystem

from artisan.storage.io.bounded_io import BATCH_BYTES, iter_parquet_frames
from artisan.storage.io.publication import fsync_directory
from artisan.utils.hashing import STREAM_CHUNK_BYTES
from artisan.utils.path import uri_join

FILE_BYTES = 128 * 1024 * 1024
STREAM_THRESHOLD_BYTES = 32 * 1024 * 1024
CHECKPOINT_INTERVAL = 50
COMPACT_FILE_THRESHOLD = 100
TABLE_CONFIGURATION: dict[str, str] = {"delta.enableExpiredLogCleanup": "false"}


def delta_arrow_type(dtype: pa.DataType) -> pa.DataType:
    """Normalize Arrow view/large string and binary types for Delta Lake."""
    if pa.types.is_large_string(dtype) or pa.types.is_string_view(dtype):
        return pa.string()
    if pa.types.is_large_binary(dtype) or pa.types.is_binary_view(dtype):
        return pa.binary()
    if pa.types.is_list(dtype) or pa.types.is_large_list(dtype):
        field = dtype.value_field
        return pa.list_(
            pa.field("element", delta_arrow_type(field.type), field.nullable)
        )
    if pa.types.is_struct(dtype):
        return pa.struct(
            [pa.field(f.name, delta_arrow_type(f.type), f.nullable) for f in dtype]
        )
    return dtype


def polars_to_delta_arrow_schema(schema: Mapping[str, Any]) -> pa.Schema:
    """Convert a Polars schema mapping to a Delta-compatible Arrow schema."""
    raw = pl.DataFrame(schema=dict(schema)).to_arrow().schema
    return pa.schema(
        [pa.field(f.name, delta_arrow_type(f.type), f.nullable) for f in raw]
    )


def frame_to_delta_arrow(frame: pl.DataFrame, arrow_schema: pa.Schema) -> pa.Table:
    """Convert a Polars DataFrame to a Delta-normalized Arrow table."""
    return frame.select(arrow_schema.names).to_arrow().cast(arrow_schema, safe=True)


def table_exists(uri: str, *, fs: AbstractFileSystem | None = None) -> bool:
    """Return whether a committed Delta Lake table exists at ``uri``."""
    if fs is None or isinstance(fs, LocalFileSystem):
        local = str(LocalFileSystem._strip_protocol(uri))
        log_dir = os.path.join(local, "_delta_log")
        if not os.path.isdir(log_dir):
            return False
        try:
            with os.scandir(log_dir) as entries:
                for entry in entries:
                    name = entry.name
                    if (
                        len(name) >= 25
                        and name[:20].isdigit()
                        and name.endswith((".json", ".checkpoint.parquet"))
                    ):
                        return True
        except OSError:
            return False
        return False
    log_uri = uri_join(uri, "_delta_log")
    if not fs.exists(log_uri):
        return False
    return DeltaTable.is_deltatable(uri)


def create_delta_table(
    uri: str,
    schema: Mapping[str, Any],
    *,
    storage_options: dict[str, str] | None = None,
) -> DeltaTable:
    """Create an empty Delta table with expired log cleanup disabled, or open it."""
    opts = storage_options or None
    if table_exists(uri):
        return DeltaTable(uri, storage_options=opts)
    return DeltaTable.create(
        uri,
        schema=polars_to_delta_arrow_schema(schema),
        mode="ignore",
        configuration=TABLE_CONFIGURATION,
        storage_options=opts,
    )


def open_delta_table(
    uri: str,
    *,
    version: int | None = None,
    storage_options: dict[str, str] | None = None,
) -> DeltaTable:
    """Open an existing Delta table, optionally pinned to a historical version."""
    return DeltaTable(uri, version=version, storage_options=storage_options or None)


def _stats_value(value: date | datetime) -> str:
    if isinstance(value, datetime):
        utc = (
            value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
        )
        return utc.isoformat(timespec="microseconds").replace("+00:00", "Z")
    return value.isoformat()


class _ScalarStats:
    """Delta AddAction statistics restricted to scalar columns (skips binary payloads)."""

    def __init__(self, columns: Sequence[str]) -> None:
        self.count = 0
        self.minimum: dict[str, Any] = {}
        self.maximum: dict[str, Any] = {}
        self.nulls: dict[str, int] = dict.fromkeys(columns, 0)

    def add(self, frame: pl.DataFrame) -> None:
        self.count += frame.height
        for col in self.nulls:
            series = frame[col]
            self.nulls[col] += series.null_count()
            non_null = series.drop_nulls()
            if non_null.is_empty():
                continue
            lo, hi = non_null.min(), non_null.max()
            if (
                isinstance(lo, float)
                and isinstance(hi, float)
                and (not math.isfinite(lo) or not math.isfinite(hi))
            ):
                continue
            self.minimum[col] = (
                lo if col not in self.minimum else min(self.minimum[col], lo)
            )
            self.maximum[col] = (
                hi if col not in self.maximum else max(self.maximum[col], hi)
            )

    def encode(self) -> str:
        payload = {
            "numRecords": self.count,
            "minValues": self.minimum,
            "maxValues": self.maximum,
            "nullCount": self.nulls,
        }
        return json.dumps(payload, default=_stats_value, allow_nan=False)


def _publish_part(
    table_dir: Path, tmp_path: Path, rel_name: str, stats: _ScalarStats
) -> AddAction:
    with open(tmp_path, "rb") as fh:
        os.fsync(fh.fileno())
    dest = table_dir / rel_name
    os.replace(tmp_path, dest)
    fsync_directory(table_dir)
    return AddAction(
        path=rel_name,
        size=dest.stat().st_size,
        partition_values={},
        modification_time=int(time.time() * 1000),
        data_change=True,
        stats=stats.encode(),
    )


def _existing_keys(dt: DeltaTable, key_column: str, wanted: set[str]) -> set[str]:
    """Pass 1: query only the scalar key column against existing Delta files."""
    if not wanted or not dt.file_uris():
        return set()
    keys_df = pl.LazyFrame({key_column: list(wanted)}, schema={key_column: pl.String})
    found = (
        pl.scan_delta(dt)
        .select(key_column)
        .join(keys_df, on=key_column, how="semi")
        .collect()
    )
    return set(found[key_column].to_list())


def append_streamed_parquet(
    dt: DeltaTable,
    staged_paths: Iterable[str | Path],
    schema: Mapping[str, Any],
    *,
    key_column: str | None = "artifact_id",
    statistics_columns: Sequence[str] = ("artifact_id",),
    target_file_bytes: int = FILE_BYTES,
    batch_bytes: int = BATCH_BYTES,
) -> int:
    """Stream staged Parquet files into a Delta table with optional two-pass dedup.

    When ``key_column`` is provided, Pass 1 scans only that scalar column across
    staged files and the target table, then Pass 2 streams 16 MiB batches into
    128 MiB zstd Parquet files and commits one ``create_write_transaction``.
    """
    paths = [Path(p) for p in staged_paths]
    if not paths:
        return 0
    table_dir = Path(str(LocalFileSystem._strip_protocol(dt.table_uri)))
    arrow_schema = polars_to_delta_arrow_schema(schema)
    seen: set[str] | None = None
    if key_column is not None:
        batch_keys: set[str] = set()
        for path in paths:
            for frame in iter_parquet_frames(
                str(path), columns=[key_column], max_bytes=batch_bytes
            ):
                batch_keys.update(frame[key_column].to_list())
        if not batch_keys:
            return 0
        seen = _existing_keys(dt, key_column, batch_keys)
        if len(seen) == len(batch_keys):
            return 0

    actions: list[AddAction] = []
    writer: pq.ParquetWriter | None = None
    tmp_path: Path | None = None
    rel_name = ""
    stats = _ScalarStats(statistics_columns)
    written_bytes = 0
    try:
        for path in paths:
            for frame in iter_parquet_frames(str(path), max_bytes=batch_bytes):
                if frame.is_empty():
                    continue
                if key_column is not None and seen is not None:
                    mask: list[bool] = []
                    for k in frame[key_column].to_list():
                        if k not in seen:
                            seen.add(k)
                            mask.append(True)
                        else:
                            mask.append(False)
                    if not any(mask):
                        continue
                    kept = frame.filter(pl.Series(mask))
                else:
                    kept = frame
                if writer is None:
                    rel_name = f"part-{uuid.uuid4().hex}.parquet"
                    tmp_path = table_dir / f".tmp-{rel_name}"
                    writer = pq.ParquetWriter(
                        str(tmp_path),
                        arrow_schema,
                        compression="zstd",
                        use_dictionary=False,
                        data_page_size=STREAM_CHUNK_BYTES,
                        write_batch_size=1,
                    )
                    stats = _ScalarStats(statistics_columns)
                    written_bytes = 0
                arrow_table = frame_to_delta_arrow(kept, arrow_schema)
                writer.write_table(arrow_table, row_group_size=arrow_table.num_rows)
                stats.add(kept)
                written_bytes += arrow_table.nbytes
                if written_bytes >= target_file_bytes:
                    writer.close()
                    writer = None
                    assert tmp_path is not None
                    actions.append(_publish_part(table_dir, tmp_path, rel_name, stats))
                    tmp_path = None
        if writer is not None:
            writer.close()
            writer = None
            assert tmp_path is not None
            actions.append(_publish_part(table_dir, tmp_path, rel_name, stats))
            tmp_path = None
    finally:
        if writer is not None:
            writer.close()
        if tmp_path is not None and tmp_path.exists():
            tmp_path.unlink(missing_ok=True)

    if not actions:
        return 0
    dt.create_write_transaction(
        cast(Any, actions),
        mode="append",
        schema=dt.schema(),
        commit_properties=CommitProperties(max_commit_retries=0),
    )
    dt.update_incremental()
    _maybe_checkpoint(dt)
    return sum(json.loads(action.stats)["numRecords"] for action in actions)


def _maybe_checkpoint(dt: DeltaTable) -> None:
    """Create an explicit Delta checkpoint every CHECKPOINT_INTERVAL versions."""
    version = dt.version()
    if version > 0 and version % CHECKPOINT_INTERVAL == 0:
        dt.create_checkpoint()


class DeltaTablePool:
    """Persistent DeltaTable handles owned by the single-writer controller.

    Reusing open handles avoids re-reading _delta_log on every commit. Handles
    are invalidated whenever the writer lock is released or the store closes.
    """

    def __init__(
        self,
        delta_root: str,
        *,
        storage_options: dict[str, str] | None = None,
    ) -> None:
        self._delta_root = delta_root
        self._storage_options = dict(storage_options or {})
        self._handles: dict[str, DeltaTable] = {}

    def invalidate(self) -> None:
        """Drop all cached handles so subsequent calls reopen fresh state."""
        self._handles.clear()

    def ensure_table(self, table_path: str, schema: Mapping[str, Any]) -> DeltaTable:
        """Return a live handle for ``table_path``, creating it if absent."""
        dt = self._handles.get(table_path)
        if dt is not None:
            dt.update_incremental()
            return dt
        uri = uri_join(self._delta_root, table_path)
        dt = create_delta_table(uri, schema, storage_options=self._storage_options)
        self._handles[table_path] = dt
        return dt

    def open_if_exists(self, table_path: str) -> DeltaTable | None:
        """Return a live handle if the table exists, refreshing incrementally."""
        dt = self._handles.get(table_path)
        if dt is not None:
            dt.update_incremental()
            return dt
        uri = uri_join(self._delta_root, table_path)
        if not table_exists(uri):
            return None
        dt = open_delta_table(uri, storage_options=self._storage_options)
        self._handles[table_path] = dt
        return dt

    def append_dataframe(
        self,
        table_path: str,
        frame: pl.DataFrame,
        schema: Mapping[str, Any],
        *,
        deduplicate_on: Sequence[str] | None = None,
    ) -> int:
        """Append a small DataFrame via write_deltalake with optional key dedup."""
        if frame.is_empty():
            return 0
        dt = self.ensure_table(table_path, schema)
        if deduplicate_on:
            keys = list(deduplicate_on)
            frame = frame.unique(subset=keys, keep="first", maintain_order=True)
            if dt.file_uris():
                existing = (
                    pl.scan_delta(dt)
                    .select(keys)
                    .join(frame.select(keys).lazy(), on=keys, how="semi")
                    .collect()
                )
                if not existing.is_empty():
                    frame = frame.join(existing, on=keys, how="anti")
            if frame.is_empty():
                return 0
        arrow_schema = polars_to_delta_arrow_schema(schema)
        write_deltalake(
            dt,
            frame_to_delta_arrow(frame, arrow_schema),
            mode="append",
            commit_properties=CommitProperties(max_commit_retries=0),
        )
        dt.update_incremental()
        _maybe_checkpoint(dt)
        return frame.height

    def append_parquet_files(
        self,
        table_path: str,
        staged_paths: Sequence[str | Path],
        schema: Mapping[str, Any],
        *,
        key_column: str | None = "artifact_id",
        statistics_columns: Sequence[str] = ("artifact_id",),
        force_stream: bool = False,
    ) -> int:
        """Append staged Parquet files using streaming for content or >32 MiB batches."""
        paths = [Path(p) for p in staged_paths if Path(p).exists()]
        if not paths:
            return 0
        total_bytes = sum(p.stat().st_size for p in paths)
        dt = self.ensure_table(table_path, schema)
        if force_stream or total_bytes >= STREAM_THRESHOLD_BYTES:
            return append_streamed_parquet(
                dt,
                paths,
                schema,
                key_column=key_column,
                statistics_columns=statistics_columns,
            )
        frames = [pl.read_parquet(p) for p in paths]
        combined = pl.concat(frames) if frames else pl.DataFrame(schema=dict(schema))
        return self.append_dataframe(
            table_path,
            combined,
            schema,
            deduplicate_on=[key_column] if key_column is not None else None,
        )

    def maybe_compact(
        self,
        table_paths: Iterable[str],
        *,
        min_files: int = COMPACT_FILE_THRESHOLD,
    ) -> list[str]:
        """Compact narrow framework tables exceeding ``min_files`` without VACUUM."""
        compacted: list[str] = []
        for table_path in table_paths:
            dt = self.open_if_exists(table_path)
            if dt is None or len(dt.file_uris()) < min_files:
                continue
            dt.optimize.compact()
            dt.update_incremental()
            dt.create_checkpoint()
            compacted.append(table_path)
        return compacted
