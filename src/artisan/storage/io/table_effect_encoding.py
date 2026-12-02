"""Canonical wire encoding for ownerless table effects."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import datetime
from enum import Enum
from typing import Any

import xxhash

from artisan.utils.hashing import canonical_json_bytes


def encode_table_row(row: dict[str, Any], columns: Iterable[str]) -> bytes:
    """Encode one row selected and ordered by the caller."""
    return canonical_json_bytes({name: _json_value(row[name]) for name in columns})


def table_effect_digest(
    logical_commit_id: str,
    table_path: str,
    rows: Iterable[Iterable[bytes]],
) -> str:
    """Hash sorted, encoded rows, which can be supplied in bounded chunks."""
    hasher = xxhash.xxh3_128()
    hasher.update(b'{"logical_commit_id":' + canonical_json_bytes(logical_commit_id))
    hasher.update(b',"rows":[')
    for index, row in enumerate(rows):
        if index:
            hasher.update(b",")
        for chunk in row:
            hasher.update(chunk)
    hasher.update(b'],"table_path":' + canonical_json_bytes(table_path) + b"}")
    return hasher.hexdigest()


def _json_value(value: Any) -> Any:
    if isinstance(value, bytes):
        return {"$binary": value.hex()}
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, Enum):
        return value.value
    return value
