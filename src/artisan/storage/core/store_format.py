"""Artisan store manifest validation and root initialization."""

from __future__ import annotations

import json
import posixpath
from typing import Any, NoReturn

from fsspec import AbstractFileSystem

from artisan.errors import IncompatibleStoreError
from artisan.storage.io.publication import (
    is_publication_temporary,
    publish_immutable_bytes,
)
from artisan.utils.hashing import canonical_json_bytes
from artisan.utils.path import uri_join

STORE_MANIFEST_PATH = "_artisan/store.json"
STORE_FORMAT = "artisan.store"
STORE_VERSION = 3
# Digest of the stored models and table columns that this version describes. The
# tests compute it again, so a change to the stored shape needs a new version.
STORE_FORMAT_DIGEST = "983274a77aee9ea30e20985b5c04c7a1"
_MANIFEST = {"format": STORE_FORMAT, "version": STORE_VERSION}
_MANIFEST_BYTES = canonical_json_bytes(_MANIFEST)
_PUBLICATION_MARKER_PATH = "_artisan/publication.json"
_INSPECTION_MANIFEST_PATH = "inspection.json"


def _reject_non_finite_json(token: str) -> NoReturn:
    msg = f"Unsupported JSON constant: {token}"
    raise ValueError(msg)


def _parse_manifest_object(found: bytes) -> dict[Any, Any] | None:
    try:
        parsed = json.loads(
            found.decode("utf-8"),
            parse_constant=_reject_non_finite_json,
        )
    except (ValueError, RecursionError):
        return None
    if not isinstance(parsed, dict):
        return None
    return parsed


def _describe_manifest_mismatch(found: bytes) -> str:
    parsed = _parse_manifest_object(found)
    if parsed is None:
        return (
            "Invalid Artisan store manifest (_artisan/store.json); "
            "expected a JSON object"
        )
    if "store_format" in parsed:
        return (
            "Unsupported legacy store manifest "
            f"(store_format={parsed['store_format']!r}); "
            "use a fresh Artisan store root instead of editing _artisan/store.json"
        )
    if "domain" in parsed:
        return (
            "Unsupported pre-release store manifest "
            f"(domain={parsed['domain']!r}); "
            "use a fresh Artisan store root instead of editing _artisan/store.json"
        )
    if parsed.keys() == _MANIFEST.keys() and parsed["format"] == STORE_FORMAT:
        version = parsed["version"]
        # Reject bool explicitly because isinstance(True, int) is True in Python.
        if type(version) is not int:
            return (
                "Invalid Artisan store manifest (_artisan/store.json); "
                "version must be an integer"
            )
        if version != STORE_VERSION:
            return (
                f"Unsupported Artisan store version {version} "
                f"(supported version: {STORE_VERSION}); "
                "open it with the Artisan version that wrote it, "
                "or use a fresh Artisan store root"
            )
        return "Artisan store manifest (_artisan/store.json) is not canonically encoded"
    return (
        "Unsupported store manifest in _artisan/store.json "
        f"(expected format {STORE_FORMAT!r} version {STORE_VERSION}); "
        "use a fresh Artisan store root instead of editing _artisan/store.json"
    )


def assert_retained_store(root: str, fs: AbstractFileSystem) -> None:
    """Require the supported Artisan store manifest without modifying the root."""
    path = uri_join(root, STORE_MANIFEST_PATH)
    if not fs.exists(path):
        msg = "Artisan store has no manifest (_artisan/store.json)"
        raise IncompatibleStoreError(msg)
    with fs.open(path, "rb", cache_type="none") as stream:
        found = stream.read()
    if found != _MANIFEST_BYTES:
        msg = _describe_manifest_mismatch(found)
        raise IncompatibleStoreError(msg)


def initialize_retained_store(root: str, fs: AbstractFileSystem) -> None:
    """Claim an empty root for an Artisan store; component initializers create tables.

    Re-entry is explicit and idempotent. A manifest alone does not assert that
    component tables exist; their readers must validate their physical contracts.
    """
    path = uri_join(root, STORE_MANIFEST_PATH)
    # Another process can create the same store between any two of these reads, so
    # contents without a manifest count as foreign only if there is still none.
    if not fs.exists(path) and _has_contents(root, fs) and not fs.exists(path):
        msg = "Cannot initialize an Artisan store in an unlabeled nonempty root"
        raise IncompatibleStoreError(msg)
    if not fs.exists(path):
        publish_immutable_bytes(fs, path, _MANIFEST_BYTES)
    assert_retained_store(root, fs)


def _has_contents(root: str, fs: AbstractFileSystem) -> bool:
    """Whether a root holds more than a manifest that is still being written."""
    if not fs.exists(root):
        return False
    names = {posixpath.basename(path) for path in fs.ls(root, detail=False)}
    folder = posixpath.dirname(STORE_MANIFEST_PATH)
    if names != {folder}:
        return bool(names)
    return not all(
        is_publication_temporary(posixpath.basename(path))
        for path in fs.ls(uri_join(root, folder), detail=False)
    )


def assert_writable_store(delta_root: str, fs: AbstractFileSystem) -> None:
    """Reject pipeline writes and repairs to a read-only inspection bundle."""
    if fs.exists(uri_join(delta_root, _PUBLICATION_MARKER_PATH)) or fs.exists(
        uri_join(delta_root, _INSPECTION_MANIFEST_PATH)
    ):
        msg = (
            "Inspection stores are read-only; open with PublicationExport or "
            "start a new Artisan store root"
        )
        raise IncompatibleStoreError(msg)
