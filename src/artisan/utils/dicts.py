"""Flatten nested dicts, and make equal ones with missing numbers compare equal."""

from __future__ import annotations

import math
from typing import Any


def flatten_dict(
    d: dict[str, Any],
    *,
    prefix: str = "",
    separator: str = ".",
) -> dict[str, Any]:
    """Flatten a nested dict, joining keys with the configured separator.

    Recursively walks nested dicts and produces a single-level dict where
    keys are joined by *separator*. Leaf values are preserved as-is (no
    type casting).

    Args:
        d: Dict to flatten.
        prefix: Key prefix for recursion (internal).
        separator: Separator between key segments. Defaults to ``"."``.

    Returns:
        Flat dict with joined keys and unchanged leaf values.

    Examples:
        >>> flatten_dict({"a": 1, "b": {"c": 2}})
        {'a': 1, 'b.c': 2}
        >>> flatten_dict({"x": {"y": {"z": 3}}})
        {'x.y.z': 3}
    """
    result: dict[str, Any] = {}
    for key, val in d.items():
        full_key = f"{prefix}{separator}{key}" if prefix else key
        if isinstance(val, dict):
            result.update(flatten_dict(val, prefix=full_key, separator=separator))
        else:
            result[full_key] = val
    return result


def share_nan(value: Any) -> Any:
    """Use one object for every NaN in JSON data, which is never equal to another one.

    Containers compare their items by identity first, so data read twice is equal.
    """
    if isinstance(value, float) and math.isnan(value):
        return math.nan
    if isinstance(value, dict):
        return {key: share_nan(item) for key, item in value.items()}
    if isinstance(value, list):
        return [share_nan(item) for item in value]
    return value
