"""Targeted distribution top-level inspection with stat-keyed `.dist-info` caching."""

from __future__ import annotations

import csv
import importlib.metadata
import inspect
import os
import threading
from pathlib import Path

_REAL_PACKAGES_DISTRIBUTIONS = importlib.metadata.packages_distributions
_REAL_DISTRIBUTIONS = importlib.metadata.distributions

type _StatFingerprint = tuple[int, int, int, int, int] | None
type _DistInfoKey = tuple[
    str,
    _StatFingerprint,
    _StatFingerprint,
    _StatFingerprint,
    _StatFingerprint,
]

_CACHE_LOCK = threading.Lock()
_DIST_INFO_CACHE: dict[_DistInfoKey, tuple[str | None, tuple[str, ...]]] = {}
_MAX_CACHE_ENTRIES = 2048


def distribution_metadata_is_unpatched() -> bool:
    """Return True when stdlib distribution discovery hooks are unpatched."""
    return (
        importlib.metadata.packages_distributions is _REAL_PACKAGES_DISTRIBUTIONS
        and importlib.metadata.distributions is _REAL_DISTRIBUTIONS
    )


def distribution_top_levels(
    distribution: importlib.metadata.Distribution,
) -> tuple[str, ...]:
    """Compute top-level import names for one installed distribution.

    Matches CPython's ``packages_distributions()`` semantics for declared
    ``top_level.txt`` and inferred ``RECORD`` / ``files`` entries while
    excluding missing conda-forge ``__pycache__`` records.
    """
    declared = distribution.read_text("top_level.txt")
    if declared:
        tokens = tuple(dict.fromkeys(declared.split()))
        if tokens:
            return tokens

    record = distribution.read_text("RECORD")
    if record is not None:
        return _top_levels_from_record(record)

    tops: set[str] = set()
    for item in distribution.files or ():
        top = item.parts[0] if len(item.parts) > 1 else inspect.getmodulename(str(item))
        if top and "." not in top and top != "__pycache__":
            tops.add(top)
    return tuple(sorted(tops))


def installed_packages_distributions() -> dict[str, list[str]]:
    """Map top-level module names to installed distribution names.

    Uses a bounded per-``.dist-info`` stat-fingerprinted cache when stdlib
    hooks are unpatched. ``.egg-info``, ``zipfile.Path``, and custom-finder
    distributions are inspected live without caching.
    """
    if not distribution_metadata_is_unpatched():
        return dict(importlib.metadata.packages_distributions())

    owners: dict[str, list[str]] = {}
    for distribution in importlib.metadata.distributions():
        name, tops = _inspect_distribution(distribution)
        if not name:
            continue
        for top in tops:
            owners.setdefault(top, []).append(name)
    return owners


def _is_path_distribution(
    distribution: importlib.metadata.Distribution,
) -> bool:
    if isinstance(distribution, importlib.metadata.PathDistribution):
        return True
    cls = type(distribution)
    return cls.__name__ == "PathDistribution" and cls.__module__ in {
        "importlib.metadata",
        "importlib_metadata",
    }


def _inspect_distribution(
    distribution: importlib.metadata.Distribution,
) -> tuple[str | None, tuple[str, ...]]:
    path = getattr(distribution, "_path", None)
    if (
        _is_path_distribution(distribution)
        and isinstance(path, Path)
        and path.suffix == ".dist-info"
    ):
        key: _DistInfoKey = (
            os.path.abspath(path),
            _stat_fingerprint(path),
            _stat_fingerprint(path / "METADATA"),
            _stat_fingerprint(path / "top_level.txt"),
            _stat_fingerprint(path / "RECORD"),
        )
        with _CACHE_LOCK:
            cached = _DIST_INFO_CACHE.get(key)
        if cached is not None:
            return cached
        entry = (
            distribution.metadata.get("Name"),
            distribution_top_levels(distribution),
        )
        with _CACHE_LOCK:
            if len(_DIST_INFO_CACHE) >= _MAX_CACHE_ENTRIES:
                _DIST_INFO_CACHE.pop(next(iter(_DIST_INFO_CACHE)), None)
            _DIST_INFO_CACHE[key] = entry
        return entry
    return (
        distribution.metadata.get("Name"),
        distribution_top_levels(distribution),
    )


def _top_levels_from_record(record: str) -> tuple[str, ...]:
    tops: set[str] = set()
    for line in record.splitlines():
        if not line:
            continue
        if line[0] == '"':
            parsed = next(csv.reader([line]), ())
            entry = parsed[0] if parsed else ""
        else:
            entry = line.split(",", 1)[0]
        if not entry:
            continue
        normalized = entry.replace("\\", "/")
        if "/" in normalized:
            top: str | None = normalized.split("/", 1)[0]
        else:
            top = inspect.getmodulename(normalized)
        if top and "." not in top and top != "__pycache__":
            tops.add(top)
    return tuple(sorted(tops))


def _stat_fingerprint(path: Path) -> _StatFingerprint:
    try:
        info = os.stat(path)
    except (FileNotFoundError, NotADirectoryError):
        return None
    return (
        info.st_dev,
        info.st_ino,
        info.st_mtime_ns,
        info.st_ctime_ns,
        info.st_size,
    )
