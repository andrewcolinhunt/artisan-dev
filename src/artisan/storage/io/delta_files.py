"""Sequential active-file reads and atomic Delta transactions for bounded effects."""

from __future__ import annotations

import json
import math
import os
import posixpath
import re
import stat
import tempfile
import threading
import time
import uuid
from bisect import bisect_left
from collections import OrderedDict
from collections.abc import Collection, Iterable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from functools import cached_property
from typing import Any, cast
from urllib.parse import unquote

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
from deltalake import DeltaTable
from deltalake.exceptions import CommitFailedError
from deltalake.transaction import AddAction, CommitProperties
from fsspec import AbstractFileSystem
from fsspec.implementations.local import LocalFileSystem

from artisan.errors import StoreIntegrityError
from artisan.storage.io.bounded_io import (
    BATCH_BYTES,
    BATCH_ROWS,
    FILE_BYTES,
    _batch_size,
    row_batches,
)
from artisan.storage.io.publication import publish_immutable_file
from artisan.utils.hashing import STREAM_CHUNK_BYTES
from artisan.utils.path import uri_join

type StatStamp = tuple[int, int, int, int, int]
type _SchemaKey = tuple[tuple[str, str], ...]
type _MetadataKey = tuple[str, _SchemaKey, int]

_ARROW_SCHEMA_MAX = 256
_DELTA_METADATA_MAX = 512
_ARROW_SCHEMA_LOCK = threading.RLock()
_DELTA_METADATA_LOCK = threading.RLock()
_ARROW_SCHEMA_CACHE: OrderedDict[_SchemaKey, pa.Schema] = OrderedDict()
_DELTA_METADATA_CACHE: OrderedDict[_MetadataKey, _DeltaMetadata] = OrderedDict()
_DELTA_LATEST_VERSION: OrderedDict[tuple[str, _SchemaKey], int] = OrderedDict()
_DELTA_COMMIT_NAME_RE = re.compile(r"^[0-9]{20}\.json$")

# Accepted evidence names exact table versions. By default, Delta Lake writes a
# checkpoint every 100 commits, and the first commit after a checkpoint turns 30
# days old deletes the log before it, so earlier versions no longer open.
TABLE_CONFIGURATION = {"delta.enableExpiredLogCleanup": "false"}


@dataclass(frozen=True)
class _ActiveFile:
    path: str
    partitions: dict[str, Any]
    size_bytes: int


@dataclass(frozen=True)
class _DeltaLogAnchors:
    table_real: str
    resolved_version: int
    v0_stat: StatStamp
    version_log_stat: StatStamp
    last_checkpoint_stat: StatStamp | None
    checkpoint_stats: tuple[tuple[str, StatStamp], ...]


@dataclass(frozen=True)
class _DeltaMetadata:
    version: int
    table_id: str
    v0_stat: StatStamp
    version_log_stat: StatStamp
    last_checkpoint_stat: StatStamp | None
    checkpoint_stats: tuple[tuple[str, StatStamp], ...]
    arrow_schema: pa.Schema
    partitions: tuple[str, ...]
    files: tuple[_ActiveFile, ...]


def _stat_stamp(st: os.stat_result) -> StatStamp:
    return (st.st_dev, st.st_ino, st.st_mtime_ns, st.st_ctime_ns, st.st_size)


def _stat_regular_file(path: str, *, follow_symlinks: bool = False) -> StatStamp | None:
    try:
        st = os.stat(path) if follow_symlinks else os.lstat(path)
    except OSError:
        return None
    if not stat.S_ISREG(st.st_mode):
        return None
    return _stat_stamp(st)


def _probe_local_delta_log(
    table_real: str, version: int | None
) -> _DeltaLogAnchors | None:
    log_dir = os.path.join(table_real, "_delta_log")
    try:
        with os.scandir(log_dir) as entries:
            count = 0
            highest = -1
            has_zero = False
            last_checkpoint_stat: StatStamp | None = None
            checkpoints: list[tuple[str, StatStamp]] = []
            for entry in entries:
                name = entry.name
                if name == "_last_checkpoint":
                    st = entry.stat(follow_symlinks=False)
                    if not stat.S_ISREG(st.st_mode):
                        return None
                    last_checkpoint_stat = _stat_stamp(st)
                elif name.endswith(".parquet"):
                    st = entry.stat(follow_symlinks=False)
                    if not stat.S_ISREG(st.st_mode):
                        return None
                    checkpoints.append((name, _stat_stamp(st)))
                elif _DELTA_COMMIT_NAME_RE.fullmatch(name):
                    if not entry.is_file(follow_symlinks=False):
                        return None
                    ver = int(name[:20])
                    count += 1
                    if ver == 0:
                        has_zero = True
                    highest = max(highest, ver)
    except OSError:
        return None
    if not has_zero or highest < 0 or count != highest + 1:
        return None
    resolved = highest if version is None else version
    if resolved < 0 or resolved > highest:
        return None
    v0_stat = _stat_regular_file(os.path.join(log_dir, "00000000000000000000.json"))
    if v0_stat is None:
        return None
    version_log_stat = (
        v0_stat
        if resolved == 0
        else _stat_regular_file(os.path.join(log_dir, f"{resolved:020d}.json"))
    )
    if version_log_stat is None:
        return None
    checkpoints.sort()
    return _DeltaLogAnchors(
        table_real=table_real,
        resolved_version=resolved,
        v0_stat=v0_stat,
        version_log_stat=version_log_stat,
        last_checkpoint_stat=last_checkpoint_stat,
        checkpoint_stats=tuple(checkpoints),
    )


def _validate_local_active_files(
    table_real: str,
    files: tuple[_ActiveFile, ...],
    *,
    paths_validated: bool = False,
) -> None:
    prefix = "/" if table_real == "/" else f"{table_real}/"
    for item in files:
        raw = item.path if paths_validated else _relative_path(item.path)
        if "/" not in raw:
            full = prefix + raw
            try:
                st = os.lstat(full)
                if not stat.S_ISLNK(st.st_mode):
                    continue
            except OSError:
                pass
            target = os.path.realpath(full)
            if os.path.commonpath([table_real, target]) != table_real:
                msg = "Delta active file escapes the registered table"
                raise StoreIntegrityError(msg)
            continue
        parts = raw.split("/")
        cur = table_real
        needs_realpath = False
        for part in parts:
            cur = os.path.join(cur, part)
            try:
                st = os.lstat(cur)
            except OSError:
                needs_realpath = True
                break
            if stat.S_ISLNK(st.st_mode):
                needs_realpath = True
                break
        if needs_realpath:
            target = os.path.realpath(os.path.join(table_real, *parts))
            if os.path.commonpath([table_real, target]) != table_real:
                msg = "Delta active file escapes the registered table"
                raise StoreIntegrityError(msg)


def _schema_cache_key(schema: dict[str, Any]) -> _SchemaKey:
    return tuple((name, str(dtype)) for name, dtype in schema.items())


def _store_local_metadata(
    table_real: str, schema_key: _SchemaKey, meta: _DeltaMetadata
) -> None:
    cache_key = (table_real, schema_key, meta.version)
    latest_key = (table_real, schema_key)
    with _DELTA_METADATA_LOCK:
        _DELTA_METADATA_CACHE[cache_key] = meta
        _DELTA_METADATA_CACHE.move_to_end(cache_key)
        if len(_DELTA_METADATA_CACHE) > _DELTA_METADATA_MAX:
            _DELTA_METADATA_CACHE.popitem(last=False)
        existing = _DELTA_LATEST_VERSION.get(latest_key)
        if existing is None or meta.version >= existing:
            _DELTA_LATEST_VERSION[latest_key] = meta.version
        _DELTA_LATEST_VERSION.move_to_end(latest_key)
        if len(_DELTA_LATEST_VERSION) > _DELTA_METADATA_MAX:
            _DELTA_LATEST_VERSION.popitem(last=False)


def _decode_partition_values(
    raw_partitions: dict[str, Any],
    partitions: tuple[str, ...],
    schema: dict[str, Any],
) -> dict[str, Any] | None:
    if set(raw_partitions) != set(partitions):
        return None
    if not partitions:
        return {}
    decoded: dict[str, Any] = {}
    for name in partitions:
        raw = raw_partitions[name]
        dtype = schema.get(name)
        if raw is None:
            decoded[name] = None
        elif (
            dtype in (pl.Int32, pl.Int64)
            and isinstance(raw, str)
            and (raw.isdigit() or (raw.startswith("-") and raw[1:].isdigit()))
        ):
            decoded[name] = int(raw)
        else:
            return None
    return decoded


def _advance_local_metadata(
    table_real: str,
    schema_key: _SchemaKey,
    anchors: _DeltaLogAnchors,
    schema: dict[str, Any],
) -> _DeltaMetadata | None:
    with _DELTA_METADATA_LOCK:
        latest_v = _DELTA_LATEST_VERSION.get((table_real, schema_key))
        if latest_v is None or not (0 < anchors.resolved_version - latest_v <= 64):
            return None
        prev_meta = _DELTA_METADATA_CACHE.get((table_real, schema_key, latest_v))
        if prev_meta is None or (
            prev_meta.v0_stat != anchors.v0_stat
            or prev_meta.last_checkpoint_stat != anchors.last_checkpoint_stat
            or prev_meta.checkpoint_stats != anchors.checkpoint_stats
        ):
            return None
    prev_log = os.path.join(table_real, "_delta_log", f"{latest_v:020d}.json")
    if _stat_regular_file(prev_log) != prev_meta.version_log_stat:
        return None
    active: dict[str, _ActiveFile] = {item.path: item for item in prev_meta.files}
    for version in range(latest_v + 1, anchors.resolved_version + 1):
        log_path = os.path.join(table_real, "_delta_log", f"{version:020d}.json")
        try:
            with open(log_path, encoding="utf-8") as stream:
                for line in stream:
                    stripped = line.strip()
                    if not stripped:
                        continue
                    entry = json.loads(stripped)
                    if not isinstance(entry, dict):
                        return None
                    actions = set(entry) - {"commitInfo"}
                    if len(actions) > 1 or not actions <= {"add", "remove"}:
                        return None
                    if "remove" in entry:
                        rem = entry["remove"]
                        if not isinstance(rem, dict):
                            return None
                        rel_path = rem.get("path")
                        if not isinstance(rel_path, str):
                            return None
                        _relative_path(rel_path)
                        if rel_path not in active:
                            return None
                        del active[rel_path]
                    elif "add" in entry:
                        add = entry["add"]
                        if not isinstance(add, dict):
                            return None
                        rel_path = add.get("path")
                        size = add.get("size")
                        raw_parts = add.get("partitionValues")
                        if (
                            not isinstance(rel_path, str)
                            or type(size) is not int
                            or not isinstance(raw_parts, dict)
                        ):
                            return None
                        _relative_path(rel_path)
                        if rel_path in active:
                            return None
                        decoded_parts = _decode_partition_values(
                            raw_parts, prev_meta.partitions, schema
                        )
                        if decoded_parts is None:
                            return None
                        active[rel_path] = _ActiveFile(
                            path=rel_path,
                            partitions=decoded_parts,
                            size_bytes=size,
                        )
        except (OSError, ValueError):
            return None
    new_files = tuple(active.values())
    if new_files:
        _validate_local_active_files(table_real, new_files, paths_validated=True)
    meta = _DeltaMetadata(
        version=anchors.resolved_version,
        table_id=prev_meta.table_id,
        v0_stat=anchors.v0_stat,
        version_log_stat=anchors.version_log_stat,
        last_checkpoint_stat=anchors.last_checkpoint_stat,
        checkpoint_stats=anchors.checkpoint_stats,
        arrow_schema=prev_meta.arrow_schema,
        partitions=prev_meta.partitions,
        files=new_files,
    )
    _store_local_metadata(table_real, schema_key, meta)
    return meta


def read_append_only_paths(
    table_real: str,
    start_version: int,
    end_version: int,
    *,
    existing_paths: set[str],
) -> list[str] | None:
    """Return paths added across (start_version..end_version] if strictly append-only."""
    added: list[str] = []
    seen = set(existing_paths)
    for version in range(start_version, end_version + 1):
        log_path = os.path.join(table_real, "_delta_log", f"{version:020d}.json")
        try:
            with open(log_path, encoding="utf-8") as stream:
                for line in stream:
                    stripped = line.strip()
                    if not stripped:
                        continue
                    entry = json.loads(stripped)
                    if not isinstance(entry, dict):
                        return None
                    actions = set(entry) - {"commitInfo"}
                    if len(actions) > 1 or not actions <= {"add"}:
                        return None
                    if "add" in entry:
                        add_action = entry["add"]
                        if not isinstance(add_action, dict):
                            return None
                        rel_path = add_action.get("path")
                        if not isinstance(rel_path, str) or rel_path in seen:
                            return None
                        seen.add(rel_path)
                        added.append(rel_path)
        except (OSError, ValueError):
            return None
    return added


def table_exists(path: str, *, fs: AbstractFileSystem) -> bool:
    """Return whether the first commit of a table exists.

    Delta Lake makes the log folder before that commit, so a process killed while
    it creates a table leaves a folder that holds no table. The commit's file stays
    for as long as the table does, because expired log cleanup is off.
    """
    return bool(fs.exists(uri_join(path, "_delta_log", f"{0:020d}.json")))


def create_table(
    path: str,
    schema: Mapping[str, Any],
    *,
    fs: AbstractFileSystem,
    storage_options: dict[str, str] | None = None,
) -> None:
    """Create one empty table that keeps its complete log, unless a table exists."""
    if not table_exists(path, fs=fs):
        pl.DataFrame(schema=schema).write_delta(
            path,
            storage_options=storage_options,
            delta_write_options={"configuration": TABLE_CONFIGURATION},
        )


def _delta_type(dtype: pa.DataType) -> pa.DataType:
    if pa.types.is_large_string(dtype) or pa.types.is_string_view(dtype):
        return pa.string()
    if pa.types.is_large_binary(dtype) or pa.types.is_binary_view(dtype):
        return pa.binary()
    if pa.types.is_list(dtype) or pa.types.is_large_list(dtype):
        field = dtype.value_field
        return pa.list_(
            pa.field("element", _delta_type(field.type), field.nullable, field.metadata)
        )
    if pa.types.is_struct(dtype):
        return pa.struct(
            [
                pa.field(f.name, _delta_type(f.type), f.nullable, f.metadata)
                for f in dtype
            ]
        )
    return dtype


def _arrow_schema(schema: dict[str, Any]) -> pa.Schema:
    key = _schema_cache_key(schema)
    with _ARROW_SCHEMA_LOCK:
        cached = _ARROW_SCHEMA_CACHE.get(key)
        if cached is not None:
            _ARROW_SCHEMA_CACHE.move_to_end(key)
            return cached
    original = pl.DataFrame(schema=schema).to_arrow().schema
    normalized = _normalize_schema(original)
    with _ARROW_SCHEMA_LOCK:
        _ARROW_SCHEMA_CACHE[key] = normalized
        _ARROW_SCHEMA_CACHE.move_to_end(key)
        if len(_ARROW_SCHEMA_CACHE) > _ARROW_SCHEMA_MAX:
            _ARROW_SCHEMA_CACHE.popitem(last=False)
    return normalized


def _normalize_schema(schema: pa.Schema) -> pa.Schema:
    """Normalize Arrow string/list representations without erasing constraints."""
    return pa.schema(
        [pa.field(f.name, _delta_type(f.type), f.nullable, f.metadata) for f in schema],
        metadata=schema.metadata,
    )


def _relative_path(path: str) -> str:
    """Decode Delta's URI path while rejecting traversal and ambiguous separators."""
    decoded = unquote(path)
    if (
        not decoded
        or "\\" in decoded
        or "\x00" in decoded
        or posixpath.isabs(decoded)
        or any(part in {"", ".", ".."} for part in decoded.split("/"))
        or "://" in decoded
    ):
        msg = "Delta active file escapes the registered table"
        raise StoreIntegrityError(msg)
    return decoded


class DeltaSnapshot:
    """A fixed Delta version whose active files are decoded sequentially."""

    def __init__(
        self,
        path: str,
        schema: dict[str, Any],
        *,
        fs: AbstractFileSystem,
        storage_options: dict[str, str] | None = None,
        version: int | None = None,
        allow_log_advance: bool = False,
    ) -> None:
        self.path = path
        self.schema = dict(schema)
        self.fs = fs
        self._storage_options = dict(storage_options or {})
        self._key_index: Any = None
        is_local = (
            os.name == "posix"
            and isinstance(fs, LocalFileSystem)
            and not self._storage_options
        )
        table_real: str | None = None
        schema_key: _SchemaKey | None = None
        anchors: _DeltaLogAnchors | None = None
        if is_local:
            table_real = os.path.realpath(cast(str, fs._strip_protocol(path)))
            schema_key = _schema_cache_key(self.schema)
            anchors = _probe_local_delta_log(table_real, version)
            if anchors is not None:
                cache_key = (table_real, schema_key, anchors.resolved_version)
                with _DELTA_METADATA_LOCK:
                    meta = _DELTA_METADATA_CACHE.get(cache_key)
                    if meta is not None and (
                        meta.v0_stat == anchors.v0_stat
                        and meta.version_log_stat == anchors.version_log_stat
                        and meta.last_checkpoint_stat == anchors.last_checkpoint_stat
                        and meta.checkpoint_stats == anchors.checkpoint_stats
                    ):
                        _DELTA_METADATA_CACHE.move_to_end(cache_key)
                    else:
                        meta = None
                if meta is not None:
                    if meta.files:
                        _validate_local_active_files(
                            table_real, meta.files, paths_validated=True
                        )
                elif allow_log_advance:
                    meta = _advance_local_metadata(
                        table_real, schema_key, anchors, self.schema
                    )
                if meta is not None:
                    self.version = meta.version
                    self.table_id = meta.table_id
                    self.arrow_schema = meta.arrow_schema
                    self.partitions = list(meta.partitions)
                    self.files = meta.files
                    self._local_anchors: _DeltaLogAnchors | None = anchors
                    return

        delta = DeltaTable(path, version=version, storage_options=self._storage_options)
        self.__dict__["delta"] = delta
        self.version = delta.version()
        metadata = delta.metadata()
        self.table_id = cast(str, metadata.id)
        self.arrow_schema = pa.schema(delta.schema().to_arrow())
        self.partitions = list(metadata.partition_columns)
        self._validate_contract(delta, metadata)
        add_table = pa.table(delta.get_add_actions(flatten=True))
        paths_col = add_table.column("path").to_pylist()
        sizes_col = add_table.column("size_bytes").to_pylist()
        part_cols = {
            name: add_table.column(f"partition.{name}").to_pylist()
            for name in self.partitions
        }
        self.files = tuple(
            _ActiveFile(
                paths_col[idx],
                {name: part_cols[name][idx] for name in self.partitions},
                sizes_col[idx],
            )
            for idx in range(add_table.num_rows)
        )
        if table_real is not None:
            if self.files:
                _validate_local_active_files(table_real, self.files)
        else:
            for item in self.files:
                relative = _relative_path(item.path)
                if isinstance(fs, LocalFileSystem):
                    local_root = os.path.realpath(cast(str, fs._strip_protocol(path)))
                    target = os.path.realpath(
                        cast(str, fs._strip_protocol(uri_join(path, relative)))
                    )
                    if os.path.commonpath([local_root, target]) != local_root:
                        msg = "Delta active file escapes the registered table"
                        raise StoreIntegrityError(msg)

        self._local_anchors = None
        if is_local and table_real is not None and schema_key is not None:
            after = _probe_local_delta_log(table_real, self.version)
            if (
                after is not None
                and anchors is not None
                and after.resolved_version == self.version
                and anchors.resolved_version == self.version
                and after == anchors
            ):
                self._local_anchors = after
                meta = _DeltaMetadata(
                    version=self.version,
                    table_id=self.table_id,
                    v0_stat=after.v0_stat,
                    version_log_stat=after.version_log_stat,
                    last_checkpoint_stat=after.last_checkpoint_stat,
                    checkpoint_stats=after.checkpoint_stats,
                    arrow_schema=self.arrow_schema,
                    partitions=tuple(self.partitions),
                    files=self.files,
                )
                _store_local_metadata(table_real, schema_key, meta)

    @cached_property
    def delta(self) -> DeltaTable:
        """Open the underlying DeltaTable lazily after a metadata cache hit."""
        return DeltaTable(
            self.path,
            version=self.version,
            storage_options=self._storage_options,
        )

    def _validate_contract(self, delta: DeltaTable, metadata: Any) -> None:
        expected = _arrow_schema(self.schema)
        if not self.arrow_schema.equals(expected, check_metadata=True):
            msg = f"Delta table {posixpath.basename(self.path)!r} has an unexpected schema"
            raise StoreIntegrityError(msg)
        if not set(self.schema) - set(self.partitions):
            msg = "Delta table must contain at least one non-partition column"
            raise StoreIntegrityError(msg)
        if self.partitions not in ([], ["origin_step_number"]):
            msg = "Bounded Delta I/O requires the registered origin partition contract"
            raise StoreIntegrityError(msg)
        protocol = delta.protocol()
        features = set(protocol.reader_features or ()) | set(
            protocol.writer_features or ()
        )
        ordinary = (
            protocol.min_reader_version == 1
            and protocol.min_writer_version == 2
            and not features
        )
        timestamp_ntz = (
            protocol.min_reader_version == 3
            and protocol.min_writer_version == 7
            and set(protocol.reader_features or ()) == {"timestampNtz"}
            and set(protocol.writer_features or ()) == {"timestampNtz"}
        )
        if (
            not (ordinary or timestamp_ntz)
            or metadata.configuration != TABLE_CONFIGURATION
        ):
            msg = "Unsupported Delta protocol, features, or table configuration"
            raise StoreIntegrityError(msg)

    def _select_columns(self, columns: list[str] | None) -> tuple[list[str], list[str]]:
        selected = list(self.schema) if columns is None else columns
        if (
            not selected
            or len(set(selected)) != len(selected)
            or set(selected) - set(self.schema)
        ):
            msg = "Delta projection must contain distinct registered columns"
            raise ValueError(msg)
        physical = [name for name in selected if name not in self.partitions]
        return selected, physical

    def iter_located(
        self,
        columns: list[str] | None = None,
        *,
        rows_by_file: dict[str, set[int]] | None = None,
    ) -> Iterator[tuple[str, list[int], pl.DataFrame]]:
        """Yield batches with file ordinals, projecting before payload decoding."""
        selected, physical = self._select_columns(columns)
        if rows_by_file is not None and set(rows_by_file) - {
            item.path for item in self.files
        }:
            msg = "Delta row selection refers to a file outside this snapshot"
            raise StoreIntegrityError(msg)
        for item in self.files:
            wanted = (
                None if rows_by_file is None else rows_by_file.get(item.path, set())
            )
            if wanted is not None and not wanted:
                continue
            try:
                yield from self._file_frames(item, selected, physical, wanted)
            except (OSError, pa.ArrowException, pl.exceptions.PolarsError) as exc:
                msg = f"Unreadable Delta data file {posixpath.basename(item.path)!r}"
                raise StoreIntegrityError(msg) from exc

    def iter_files(
        self,
        paths: Collection[str],
        columns: list[str] | None = None,
    ) -> Iterator[tuple[str, list[int], pl.DataFrame]]:
        """Yield batches only for the named active files in this snapshot."""
        selected, physical = self._select_columns(columns)
        wanted_paths = set(paths)
        if not wanted_paths:
            return
        if wanted_paths - {item.path for item in self.files}:
            msg = "Delta file selection refers to a file outside this snapshot"
            raise StoreIntegrityError(msg)
        for item in self.files:
            if item.path not in wanted_paths:
                continue
            try:
                yield from self._file_frames(item, selected, physical, None)
            except (OSError, pa.ArrowException, pl.exceptions.PolarsError) as exc:
                msg = f"Unreadable Delta data file {posixpath.basename(item.path)!r}"
                raise StoreIntegrityError(msg) from exc

    def _file_frames(
        self,
        item: _ActiveFile,
        selected: list[str],
        physical: list[str],
        wanted: set[int] | None,
    ) -> Iterator[tuple[str, list[int], pl.DataFrame]]:
        path = uri_join(self.path, _relative_path(item.path))
        expected = pa.schema(
            [f for f in self.arrow_schema if f.name not in self.partitions]
        )
        options: dict[str, Any] = {"cache_type": "none"}
        if 0 < item.size_bytes <= STREAM_CHUNK_BYTES:
            options.update(
                cache_type="blockcache",
                block_size=STREAM_CHUNK_BYTES,
                cache_options={"maxblocks": 1},
            )
        with (
            self.fs.open(path, "rb", **options) as stream,
            pq.ParquetFile(
                stream,
                buffer_size=STREAM_CHUNK_BYTES,
                pre_buffer=False,
                memory_map=False,
            ) as parquet,
        ):
            if not _normalize_schema(parquet.schema_arrow).equals(
                expected, check_metadata=True
            ):
                msg = "Delta data file has an unexpected physical schema"
                raise StoreIntegrityError(msg)
            if wanted is not None and any(
                type(i) is not int or i < 0 or i >= parquet.metadata.num_rows
                for i in wanted
            ):
                msg = "Delta row selection contains an invalid file ordinal"
                raise StoreIntegrityError(msg)
            ordered = sorted(wanted) if wanted is not None else None
            start = 0
            for group in range(parquet.num_row_groups):
                end = start + parquet.metadata.row_group(group).num_rows
                if ordered is None or bisect_left(ordered, start) != bisect_left(
                    ordered, end
                ):
                    yield from self._group_frames(
                        parquet, group, start, end, item, selected, physical, wanted
                    )
                start = end

    def _group_frames(
        self,
        parquet: pq.ParquetFile,
        group: int,
        start: int,
        end: int,
        item: _ActiveFile,
        selected: list[str],
        physical: list[str],
        wanted: set[int] | None,
    ) -> Iterator[tuple[str, list[int], pl.DataFrame]]:
        if physical:
            frames = (
                cast(pl.DataFrame, pl.from_arrow(batch, rechunk=False))
                for batch in parquet.iter_batches(
                    batch_size=_batch_size(parquet, group, physical, BATCH_BYTES),
                    row_groups=[group],
                    columns=physical,
                    use_threads=False,
                )
            )
        else:
            frames = (
                pl.DataFrame(
                    {
                        name: pl.Series(
                            name,
                            [item.partitions[name]] * min(BATCH_ROWS, end - offset),
                            dtype=self.schema[name],
                        )
                        for name in selected
                    }
                )
                for offset in range(start, end, BATCH_ROWS)
            )
        ordinal = start
        for batch in frames:
            positions = list(range(ordinal, ordinal + batch.height))
            ordinal += batch.height
            frame = batch
            if wanted is not None:
                keep = [i for i, position in enumerate(positions) if position in wanted]
                positions = [positions[i] for i in keep]
                frame = frame[keep]
            if not positions:
                continue
            if self.partitions:
                partition_cols = [
                    pl.lit(item.partitions[name]).cast(self.schema[name]).alias(name)
                    for name in self.partitions
                    if name in selected
                ]
                if partition_cols:
                    frame = frame.with_columns(partition_cols)
            if frame.columns != selected:
                frame = frame.select(selected)
            yield item.path, positions, frame

    def iter_frames(
        self,
        columns: list[str] | None = None,
        *,
        rows_by_file: dict[str, set[int]] | None = None,
    ) -> Iterator[pl.DataFrame]:
        """Yield bounded frames without retaining earlier files or batches."""
        for _, _, frame in self.iter_located(columns, rows_by_file=rows_by_file):
            yield frame


class _Statistics:
    """Scalar retry-key statistics without inspecting binary payload columns."""

    def __init__(self, columns: list[str]) -> None:
        self.count = 0
        self.minimum: dict[str, Any] = {}
        self.maximum: dict[str, Any] = {}
        self.nulls = dict.fromkeys(columns, 0)
        self.unsupported: set[str] = set()

    def add(self, frame: pl.DataFrame) -> None:
        self.count += frame.height
        for name in self.nulls:
            self.nulls[name] += frame[name].null_count()
            for value in frame[name]:
                if value is None or name in self.unsupported:
                    continue
                if not isinstance(value, (str, int, float, bool, date, datetime)) or (
                    isinstance(value, float) and not math.isfinite(value)
                ):
                    self.unsupported.add(name)
                    self.minimum.pop(name, None)
                    self.maximum.pop(name, None)
                    continue
                self.minimum[name] = min(value, self.minimum.get(name, value))
                self.maximum[name] = max(value, self.maximum.get(name, value))

    def encode(self) -> str:
        return json.dumps(
            {
                "numRecords": self.count,
                "minValues": self.minimum,
                "maxValues": self.maximum,
                "nullCount": self.nulls,
            },
            default=_statistics_value,
            allow_nan=False,
        )


def _statistics_value(value: date | datetime) -> str:
    """Match Delta's UTC timestamp statistics, including timestamp-without-zone."""
    if isinstance(value, datetime):
        utc = (
            value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
        )
        return utc.isoformat(timespec="microseconds").replace("+00:00", "Z")
    return value.isoformat()


class AbsentTableSnapshot(DeltaSnapshot):
    """The rows of a table that has not been created: none, at no version."""

    def __init__(
        self, path: str, schema: dict[str, Any], *, fs: AbstractFileSystem
    ) -> None:
        self.path = path
        self.schema = dict(schema)
        self.fs = fs
        self._storage_options = {}
        self._key_index = None
        self._local_anchors = None
        self.version = -1
        self.table_id = ""
        self.arrow_schema = _arrow_schema(self.schema)
        self.partitions = []
        self.files = ()


def append_table_files(
    snapshot: DeltaSnapshot,
    frames: Iterable[pl.DataFrame],
    *,
    step_number: int,
    statistics_columns: list[str],
    target_bytes: int = FILE_BYTES,
) -> int:
    """Write bounded files then register the complete effect in one transaction.

    Raises:
        StoreIntegrityError: If another writer changed the table after ``snapshot``.
    """
    if target_bytes <= 0:
        msg = "Delta file target must be positive"
        raise ValueError(msg)
    if set(statistics_columns) - set(snapshot.schema):
        msg = "Delta statistics must reference registered columns"
        raise ValueError(msg)
    actions: list[AddAction] = []
    partitions = {name: str(step_number) for name in snapshot.partitions}
    schema = pa.schema(
        [field for field in snapshot.arrow_schema if field.name not in partitions]
    )
    with tempfile.TemporaryDirectory(prefix="artisan-delta-") as scratch:
        writer: pq.ParquetWriter | None = None
        size = 0
        local = ""
        relative = ""
        statistics = _Statistics([])
        try:
            for frame in frames:
                if dict(frame.schema) != snapshot.schema:
                    msg = "Delta effect has an unexpected schema"
                    raise StoreIntegrityError(msg)
                for batch in row_batches(
                    frame.iter_rows(named=True),
                    max_bytes=min(BATCH_BYTES, target_bytes),
                ):
                    block = pl.DataFrame(batch, schema=snapshot.schema)
                    if partitions and set(block["origin_step_number"]) != {step_number}:
                        msg = "Delta effect contains an unexpected origin partition"
                        raise StoreIntegrityError(msg)
                    if writer is None:
                        relative = uri_join(
                            *(f"{name}={value}" for name, value in partitions.items()),
                            f"part-{uuid.uuid4().hex}.parquet",
                        )
                        local = os.path.join(scratch, posixpath.basename(relative))
                        writer = pq.ParquetWriter(
                            local,
                            schema,
                            compression="zstd",
                            use_dictionary=False,
                            data_page_size=STREAM_CHUNK_BYTES,
                            write_batch_size=1,
                        )
                        statistics = _Statistics(
                            [
                                name
                                for name in statistics_columns
                                if name not in partitions
                            ]
                        )
                        size = 0
                    selected = (
                        block
                        if block.columns == schema.names
                        else block.select(schema.names)
                    )
                    table = selected.to_arrow().cast(schema, safe=True)
                    writer.write_table(table, row_group_size=table.num_rows)
                    statistics.add(block)
                    size += table.nbytes
                    if size >= target_bytes:
                        writer.close()
                        writer = None
                        actions.append(
                            _publish_file(
                                snapshot,
                                local,
                                relative,
                                partitions,
                                schema,
                                statistics,
                            )
                        )
            if writer is not None:
                writer.close()
                writer = None
                actions.append(
                    _publish_file(
                        snapshot, local, relative, partitions, schema, statistics
                    )
                )
        finally:
            if writer is not None:
                writer.close()
        if actions:
            try:
                snapshot.delta.create_write_transaction(
                    list(actions),
                    mode="append",
                    schema=snapshot.delta.schema(),
                    partition_by=snapshot.partitions,
                    commit_properties=CommitProperties(max_commit_retries=0),
                )
            except CommitFailedError as error:
                following = f"{snapshot.version + 1:020d}.json"
                if snapshot.fs.exists(uri_join(snapshot.path, "_delta_log", following)):
                    msg = (
                        "Another process changed the store while this one was writing "
                        "to it, for example by abandoning its step. This write was "
                        "refused. Stop this process."
                    )
                    raise StoreIntegrityError(msg) from error
                raise
    return sum(json.loads(action.stats)["numRecords"] for action in actions)


def delete_owned_rows(
    snapshot: DeltaSnapshot,
    owner: str,
    *,
    natural_key: tuple[str, ...],
    keys: Collection[tuple[Any, ...]],
) -> None:
    """Delete exactly one owner's rows for the given keys in one transaction.

    This uses a merge because deltalake 1.4 row predicates fail on long key lists
    and on files that an earlier rewrite produced.
    """
    selected = pl.DataFrame(
        list(keys),
        schema={name: snapshot.schema[name] for name in natural_key},
        orient="row",
    )
    escaped = owner.replace("'", "''")
    matches = [f"target.logical_commit_id = '{escaped}'"]
    matches.extend(f"target.{name} = source.{name}" for name in natural_key)
    DeltaTable(snapshot.path, storage_options=snapshot._storage_options).merge(
        selected.to_arrow().cast(_arrow_schema(dict(selected.schema))),
        predicate=" AND ".join(matches),
        source_alias="source",
        target_alias="target",
    ).when_matched_delete().execute()


def _publish_file(
    snapshot: DeltaSnapshot,
    local: str,
    relative: str,
    partitions: dict[str, str],
    schema: pa.Schema,
    statistics: _Statistics,
) -> AddAction:
    with pq.ParquetFile(local) as parquet:
        if (
            not parquet.schema_arrow.equals(schema, check_metadata=True)
            or parquet.metadata.num_rows != statistics.count
        ):
            msg = "Completed Delta data file failed schema or row-count verification"
            raise StoreIntegrityError(msg)
    size = os.path.getsize(local)
    publish_immutable_file(
        snapshot.fs,
        uri_join(snapshot.path, relative),
        local,
        source_fs=LocalFileSystem(),
    )
    os.unlink(local)
    return AddAction(
        path=relative,
        size=size,
        partition_values=partitions,
        modification_time=int(time.time() * 1000),
        data_change=True,
        stats=statistics.encode(),
    )
