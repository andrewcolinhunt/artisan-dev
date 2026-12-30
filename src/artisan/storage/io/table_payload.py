"""Typed Parquet staging helpers for worker inputs and outputs."""

from __future__ import annotations

import os
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
from fsspec import AbstractFileSystem
from fsspec.implementations.local import LocalFileSystem

from artisan.errors import StoreIntegrityError
from artisan.schemas.execution.retained_result import StagedTableFile
from artisan.storage.io.bounded_io import CapturedParquet, write_parquet_rows
from artisan.storage.io.publication import publish_immutable_file
from artisan.utils.path import uri_join


def stage_table_payload(
    table_path: str,
    filename: str,
    rows: Iterator[dict[str, Any]],
    schema: dict[str, Any],
    directory: str,
    scratch: Path,
    fs: AbstractFileSystem,
) -> StagedTableFile:
    """Write a bounded Parquet file, fsync it, and publish to ``directory``."""
    local_scratch = scratch / filename
    count = write_parquet_rows(str(local_scratch), rows, schema)
    size = local_scratch.stat().st_size
    publish_immutable_file(
        fs,
        uri_join(directory, filename),
        str(local_scratch),
        source_fs=LocalFileSystem(),
    )
    return StagedTableFile(
        table_path=table_path,
        filename=filename,
        size_bytes=size,
        row_count=count,
    )


def verify_staged_parquet(
    item: StagedTableFile,
    *,
    directory: str | Path,
    expected_schema: dict[str, Any] | None = None,
) -> Path:
    """Verify a staged Parquet file exists with matching size and readable footer."""
    path = Path(directory) / item.filename
    if not path.is_file() or path.is_symlink():
        msg = f"Staged Parquet file is missing: {item.filename}"
        raise StoreIntegrityError(msg)
    if path.stat().st_size != item.size_bytes:
        msg = (
            f"Staged Parquet file {item.filename!r} has size {path.stat().st_size}, "
            f"expected {item.size_bytes}"
        )
        raise StoreIntegrityError(msg)
    try:
        pf = pq.ParquetFile(str(path))
        row_count = pf.metadata.num_rows
        if row_count != item.row_count:
            msg = (
                f"Staged Parquet file {item.filename!r} has {row_count} rows, "
                f"expected {item.row_count}"
            )
            raise StoreIntegrityError(msg)
        if expected_schema is not None:
            import polars as pl

            actual = dict(pl.read_parquet_schema(path))
            if actual != expected_schema:
                msg = f"Staged Parquet file {item.filename!r} has unexpected schema"
                raise StoreIntegrityError(msg)
    except StoreIntegrityError:
        raise
    except Exception as exc:
        msg = f"Staged Parquet file {item.filename!r} is unreadable: {exc}"
        raise StoreIntegrityError(msg) from exc
    return path


def capture_table_payload(
    item: StagedTableFile,
    *,
    directory: str,
    scratch: Path,
    expected_schema: dict[str, Any],
    fs: AbstractFileSystem,
) -> CapturedParquet:
    """Validate and reference one staged Parquet file."""
    del scratch
    local_dir = Path(str(fs._strip_protocol(directory)))
    path = verify_staged_parquet(
        item, directory=local_dir, expected_schema=expected_schema
    )
    return CapturedParquet(
        path=str(path),
        digest="",
        size_bytes=os.path.getsize(path),
        row_count=item.row_count,
        schema=dict(expected_schema),
    )
