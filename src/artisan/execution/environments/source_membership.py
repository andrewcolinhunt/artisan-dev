"""Conservative source membership checks without executing a build backend."""

from __future__ import annotations

import fnmatch
import hashlib
import os
import stat
from pathlib import Path

from artisan.execution.environments.native_target import NATIVE_ACTIVATION_FILENAME
from artisan.execution.environments.source import (
    EnvironmentInputs,
    capture_environment_source,
    read_environment_inputs,
    source_entry,
)
from artisan.schemas.execution.prepared_environment import (
    DEFAULT_LICENSE_PATTERNS,
    NATIVE_BINDING_FILENAME,
    NATIVE_OVERLAY_DIRECTORY,
    NATIVE_WHEEL_DIRECTORY,
    EnvironmentSource,
)
from artisan.schemas.operation_config.environment import Environment
from artisan.utils.hashing import canonical_json_bytes

_EXCLUDED_TOP_LEVEL = frozenset(
    {
        ".git",
        ".pixi",
        "__pycache__",
        NATIVE_BINDING_FILENAME,
        NATIVE_ACTIVATION_FILENAME,
        NATIVE_WHEEL_DIRECTORY,
        NATIVE_OVERLAY_DIRECTORY,
    }
)

MembershipCache = dict[tuple[Path, tuple[str, ...], tuple[str, ...]], str | ValueError]


def source_matches(
    inputs: EnvironmentInputs,
    expected: EnvironmentSource,
    *,
    _membership_cache: MembershipCache | None = None,
) -> bool:
    """Compare one validated descriptor without running a build backend."""
    try:
        return (
            _current_source(inputs, expected, _membership_cache=_membership_cache)
            == expected
        )
    except (ValueError, FileNotFoundError):
        return False


def verify_current_source(
    declaration: Environment, expected: EnvironmentSource, selected_platform: str
) -> None:
    """Require the authored source to retain its prepared bytes and membership."""
    inputs = read_environment_inputs(declaration, platform=selected_platform)
    if _current_source(inputs, expected) != expected:
        msg = "Environment source changed during preparation"
        raise ValueError(msg)


def _current_source(
    inputs: EnvironmentInputs,
    expected: EnvironmentSource,
    *,
    _membership_cache: MembershipCache | None = None,
) -> EnvironmentSource:
    def _membership(
        root: Path, scan_roots: tuple[str, ...], license_patterns: tuple[str, ...]
    ) -> str:
        if _membership_cache is None:
            return source_membership(
                root, scan_roots, license_patterns=license_patterns
            )
        key = (root, scan_roots, license_patterns)
        cached = _membership_cache.get(key)
        if cached is None:
            try:
                cached = source_membership(
                    root, scan_roots, license_patterns=license_patterns
                )
            except ValueError as error:
                _membership_cache[key] = error
                raise
            _membership_cache[key] = cached
        elif isinstance(cached, ValueError):
            raise cached
        return cached

    packages = tuple(
        package.model_copy(
            update={
                "membership_sha256": _membership(
                    package_root(inputs, package.root),
                    package.scan_roots,
                    package.license_patterns,
                )
            }
        )
        for package in expected.packages
    )
    return capture_environment_source(inputs, packages).source


def package_root(inputs: EnvironmentInputs, name: str) -> Path:
    """Resolve the filesystem root of a bounded local source package."""
    overlay = dict(inputs.overlay_roots).get(name)
    if overlay is not None:
        return overlay
    root = inputs.root if name == "." else source_entry(inputs.root, name)
    if not isinstance(root, Path):
        msg = "Local source builds require filesystem packages; use a published wheel for packaged resources"
        raise ValueError(msg)
    return root


def source_membership(
    root: Path,
    scan_roots: tuple[str, ...],
    *,
    license_patterns: tuple[str, ...] = DEFAULT_LICENSE_PATTERNS,
) -> str:
    """Hash bounded package-relevant names and types without scanning unrelated roots.

    Tracks ``pyproject.toml``, root entries matching ``license_patterns`` (without
    reading file contents), every path recursively beneath ``scan_roots``, and
    ``.gitignore`` / ``.hgignore`` (including parent-directory ignore checks).
    Unrelated files or directories at the package root do not affect this hash.
    """
    entries: dict[str, str] = {}
    pyproject = root / "pyproject.toml"
    if pyproject.exists() or pyproject.is_symlink():
        _record_lstat(entries, "pyproject.toml", pyproject)
    else:
        entries["pyproject.toml"] = "missing"
    if license_patterns:
        with os.scandir(root) as scan:
            for member in scan:
                if member.name in _EXCLUDED_TOP_LEVEL:
                    continue
                if not any(
                    fnmatch.fnmatchcase(member.name, pattern)
                    for pattern in license_patterns
                ):
                    continue
                if member.is_symlink():
                    kind = "symlink"
                elif member.is_dir(follow_symlinks=False):
                    kind = "directory"
                elif member.is_file(follow_symlinks=False):
                    kind = "file"
                else:
                    kind = "other"
                entries[member.name] = kind
    for name in scan_roots:
        entry = source_entry(root, name)
        if not isinstance(entry, Path):
            msg = "Local source membership requires a filesystem package"
            raise TypeError(msg)
        kind = _record_lstat(entries, name, entry)
        if kind == "directory":
            stack: list[tuple[str, str]] = [(str(entry), name)]
            while stack:
                current_dir, rel_dir = stack.pop()
                with os.scandir(current_dir) as scan:
                    for item in scan:
                        if item.is_symlink():
                            msg = "Bounded local source trees cannot contain symbolic links"
                            raise ValueError(msg)
                        is_dir = item.is_dir(follow_symlinks=False)
                        if item.name == "__pycache__" and is_dir:
                            continue
                        rel_path = f"{rel_dir}/{item.name}"
                        if is_dir:
                            entries[rel_path] = "directory"
                            stack.append((item.path, rel_path))
                        elif item.is_file(follow_symlinks=False):
                            entries[rel_path] = "file"
                        else:
                            msg = "Bounded local source input is missing or not a regular file"
                            raise ValueError(msg)
    for name in (".gitignore", ".hgignore"):
        entry = root / name
        if entry.exists() or entry.is_symlink():
            _record_lstat(entries, name, entry)
        else:
            if any((parent / name).exists() for parent in root.parents):
                msg = (
                    f"Local source ignore rules ({name}) outside package root {root} "
                    f"are unsupported; add a local {name} inside {root}, move the "
                    "package outside the parent repository, or supply a built .whl"
                )
                raise ValueError(msg)
            entries[name] = "missing"
    return hashlib.sha256(canonical_json_bytes(entries)).hexdigest()


def _record_lstat(entries: dict[str, str], rel_name: str, path: Path) -> str:
    try:
        info = os.lstat(path)
    except FileNotFoundError as error:
        msg = "Bounded local source input is missing or not a regular file"
        raise ValueError(msg) from error
    if stat.S_ISLNK(info.st_mode):
        msg = "Bounded local source trees cannot contain symbolic links"
        raise ValueError(msg)
    if stat.S_ISDIR(info.st_mode):
        kind = "directory"
    elif stat.S_ISREG(info.st_mode):
        kind = "file"
    else:
        msg = "Bounded local source input is missing or not a regular file"
        raise ValueError(msg)
    entries[rel_name] = kind
    return kind
