"""Shared JSON serialization helpers."""

from __future__ import annotations

from enum import Enum
from pathlib import Path
from typing import Any

from pydantic import JsonValue


def artisan_json_default(o: Any) -> Any:
    """JSON default handler for set, Path, and Enum types.

    Suitable for use as the ``default`` argument to ``json.dumps``.
    Operations may pass ``Path`` objects, ``set`` instances, or
    ``Enum`` values in their params dicts; this handler converts them
    to JSON-safe forms during serialization. Enums emit their
    ``.value`` — the canonical string for artisan's string-valued
    enums (e.g. ``GroupByStrategy.CROSS_PRODUCT`` → ``"cross_product"``).
    """
    if isinstance(o, set):
        return sorted(o)
    if isinstance(o, Path):
        return str(o)
    if isinstance(o, Enum):
        return o.value
    msg = f"Object of type {type(o).__name__} is not JSON serializable"
    raise TypeError(msg)


def child_pointer(parent: str, key: str | int) -> str:
    """Append one escaped segment to a JSON pointer."""
    return parent + "/" + str(key).replace("~", "~0").replace("/", "~1")


def pointer_value(payload: dict[str, JsonValue], pointer: str) -> JsonValue:
    """Read one value identified by a slash-rooted JSON pointer."""
    target, token = _pointer_parent(payload, pointer)
    return _pointer_item(target, token)


def set_pointer(payload: dict[str, JsonValue], pointer: str, value: JsonValue) -> None:
    """Place a JSON value into the selected mapping or list slot."""
    target, token = _pointer_parent(payload, pointer)
    if isinstance(target, dict):
        target[token] = value
    elif isinstance(target, list):
        target[_array_index(token)] = value
    else:
        msg = "JSON pointer must select a mapping or list slot"
        raise TypeError(msg)


def _pointer_parent(
    payload: dict[str, JsonValue], pointer: str
) -> tuple[JsonValue, str]:
    if not pointer.startswith("/"):
        msg = "JSON pointer must start with a slash"
        raise ValueError(msg)
    tokens = []
    for escaped in pointer.split("/")[1:]:
        if "~" in escaped.replace("~0", "").replace("~1", ""):
            msg = "Invalid JSON pointer escape"
            raise ValueError(msg)
        tokens.append(escaped.replace("~1", "/").replace("~0", "~"))
    target: JsonValue = payload
    for token in tokens[:-1]:
        target = _pointer_item(target, token)
    return target, tokens[-1]


def _pointer_item(target: JsonValue, token: str) -> JsonValue:
    if isinstance(target, dict):
        return target[token]
    if isinstance(target, list):
        return target[_array_index(token)]
    msg = "JSON pointer must select a mapping or list slot"
    raise TypeError(msg)


def _array_index(token: str) -> int:
    if not token.isdecimal():
        msg = "JSON pointer list indices must be decimal"
        raise ValueError(msg)
    return int(token)
