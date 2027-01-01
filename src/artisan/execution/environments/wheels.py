"""Validate, semantically hash, inspect, and install PEP 517 local wheels."""

from __future__ import annotations

import base64
import csv
import hashlib
import importlib.machinery
import io
import os
import re
import shutil
import stat
import subprocess
import sys
from collections.abc import Mapping
from dataclasses import dataclass
from email.parser import BytesParser
from pathlib import Path, PurePosixPath
from zipfile import ZipFile

from packaging.requirements import Requirement
from packaging.specifiers import SpecifierSet
from packaging.utils import canonicalize_name
from packaging.version import Version

from artisan.execution.environments.source import LocalPackageInput
from artisan.utils.hashing import canonical_json_bytes

_METADATA_IGNORED_HEADERS = frozenset({"description", "description-content-type"})
_WHEEL_SEMANTIC_HEADERS = frozenset({"root-is-purelib", "tag"})
_FOLDED_WHITESPACE = re.compile(r"\r?\n[ \t]*")


def uv_executable() -> Path:
    """Locate the uv binary from the active Python environment or PATH."""
    candidate = Path(sys.executable).parent / "uv"
    if candidate.is_file() and os.access(candidate, os.X_OK):
        return candidate
    found = shutil.which("uv")
    if found is not None:
        return Path(found)
    msg = "uv is required for local package wheel builds and installs"
    raise FileNotFoundError(msg)


def install_wheels(
    target_python: Path,
    wheels: tuple[Path, ...],
    *,
    preparation_lock: int | None = None,
) -> None:
    """Install built local wheels into ``target_python`` via ``uv pip install --no-deps``."""
    if not wheels:
        return
    uv = uv_executable()
    pass_fds = (preparation_lock,) if preparation_lock is not None else ()
    subprocess.run(
        [
            str(uv),
            "pip",
            "install",
            "--no-deps",
            "--no-index",
            "--offline",
            "--no-cache",
            "--no-config",
            "--link-mode=copy",
            "--python",
            str(target_python),
            *map(str, wheels),
        ],
        env={
            "PATH": f"{uv.parent}{os.pathsep}/usr/bin{os.pathsep}/bin",
            "UV_NO_PROGRESS": "1",
        },
        check=True,
        text=True,
        capture_output=True,
        timeout=180,
        pass_fds=pass_fds,
    )


def wheel_contents(wheel: Path) -> dict[str, bytes]:
    """Read a wheel and verify its complete RECORD against its archive entries."""
    with ZipFile(wheel) as archive:
        contents: dict[str, bytes] = {}
        for entry in archive.infolist():
            if entry.is_dir():
                continue
            name = _wheel_member_path(entry.filename)
            if name in contents or stat.S_ISLNK(entry.external_attr >> 16):
                msg = "Derived wheel contains duplicate or symbolic-link payloads"
                raise ValueError(msg)
            contents[name] = archive.read(entry)
    records = [name for name in contents if name.endswith(".dist-info/RECORD")]
    if len(records) != 1:
        msg = "Derived wheel requires exactly one RECORD"
        raise ValueError(msg)
    record_name = records[0]
    rows = list(csv.reader(io.StringIO(contents[record_name].decode())))
    if len(rows) != len(contents) or {row[0] for row in rows} != contents.keys():
        msg = "Derived wheel RECORD does not cover its exact file set"
        raise ValueError(msg)
    for name, checksum, size in rows:
        if name == record_name and not checksum and not size:
            continue
        content = contents[name]
        expected = (
            "sha256="
            + base64.urlsafe_b64encode(hashlib.sha256(content).digest())
            .rstrip(b"=")
            .decode()
        )
        if checksum != expected or size != str(len(content)):
            msg = "Derived wheel payload differs from RECORD"
            raise ValueError(msg)
    return contents


@dataclass(frozen=True)
class WheelMetadata:
    """Distribution metadata parsed from a built wheel's ``METADATA`` file."""

    name: str
    version: str
    requires_dist: tuple[str, ...]
    requires_python: str | None


def read_wheel_metadata(
    wheel: Path,
    *,
    contents: Mapping[str, bytes] | None = None,
) -> WheelMetadata:
    """Read name, version, and dependency requirements from a built wheel."""
    entries = wheel_contents(wheel) if contents is None else contents
    metadata_names = [name for name in entries if _is_dist_info_file(name, "METADATA")]
    if len(metadata_names) != 1:
        msg = "Derived wheel must contain exactly one distribution metadata file"
        raise ValueError(msg)
    metadata = BytesParser().parsebytes(entries[metadata_names[0]])
    requires_dist = tuple(str(item) for item in metadata.get_all("Requires-Dist", []))
    raw_requires_python = metadata.get("Requires-Python")
    requires_python = (
        str(raw_requires_python) if raw_requires_python is not None else None
    )
    return WheelMetadata(
        name=str(metadata["Name"]),
        version=str(metadata["Version"]),
        requires_dist=requires_dist,
        requires_python=requires_python,
    )


def verify_package_metadata(
    *,
    name: str,
    version: str,
    requires_dist: tuple[str, ...],
    requires_python: str | None,
    locked: LocalPackageInput,
) -> str:
    """Require wheel metadata fields to match canonical locked runtime requirements.

    Returns:
        The verified version string.
    """
    if canonicalize_name(name) != locked.name:
        msg = "Derived wheel name differs from the canonical lock"
        raise ValueError(msg)
    parsed_version = Version(version)
    if locked.version is not None and parsed_version != Version(locked.version):
        msg = "Derived wheel version differs from the canonical lock"
        raise ValueError(msg)
    if _requirements(requires_dist) != _requirements(locked.requirements):
        msg = "Derived wheel dependencies differ from the canonical lock"
        raise ValueError(msg)
    if SpecifierSet(requires_python or "") != SpecifierSet(
        locked.requires_python or ""
    ):
        msg = "Derived wheel Python requirement differs from the canonical lock"
        raise ValueError(msg)
    return str(version)


def verify_wheel_metadata(
    wheel: Path,
    locked: LocalPackageInput,
    *,
    contents: Mapping[str, bytes] | None = None,
) -> str:
    """Require the derived package to match canonical locked runtime requirements.

    Returns:
        The verified version string from the wheel's ``METADATA``.
    """
    metadata = read_wheel_metadata(wheel, contents=contents)
    return verify_package_metadata(
        name=metadata.name,
        version=metadata.version,
        requires_dist=metadata.requires_dist,
        requires_python=metadata.requires_python,
        locked=locked,
    )


def semantic_wheel_digest(
    wheel: Path, *, contents: Mapping[str, bytes] | None = None
) -> str:
    """Hash a wheel's semantic payloads and metadata independently of build noise.

    Skips ``*.pyc``/``*.pyo`` and ``*.dist-info/RECORD``. Canonicalizes
    ``*.dist-info/METADATA`` (dropping the payload body, legacy ``Description``,
    and ``Description-Content-Type`` so unpackaged README edits never change the
    digest) and ``*.dist-info/WHEEL`` (keeping only ``Root-Is-Purelib`` and
    ``Tag``, dropping volatile ``Generator`` and ``Wheel-Version``).
    """
    entries = wheel_contents(wheel) if contents is None else contents
    digests: list[tuple[str, str]] = []
    for arcname in sorted(entries):
        parts = PurePosixPath(arcname).parts
        if (
            arcname.endswith((".pyc", ".pyo"))
            or "__pycache__" in parts
            or _is_dist_info_file(arcname, "RECORD")
        ):
            continue
        raw = entries[arcname]
        if _is_dist_info_file(arcname, "METADATA"):
            entry_digest = _canonical_metadata_digest(raw)
        elif _is_dist_info_file(arcname, "WHEEL"):
            entry_digest = _canonical_wheel_file_digest(raw)
        else:
            entry_digest = hashlib.sha256(raw).hexdigest()
        digests.append((arcname, entry_digest))
    return hashlib.sha256(
        b"artisan.semantic-wheel\0" + canonical_json_bytes(digests)
    ).hexdigest()


def wheel_top_levels(contents: Mapping[str, bytes]) -> tuple[str, ...]:
    """Return sorted top-level Python module/package names packaged in a wheel."""
    for name, raw in contents.items():
        if _is_dist_info_file(name, "top_level.txt"):
            declared = tuple(
                sorted(
                    {
                        line.strip()
                        for line in raw.decode("utf-8").splitlines()
                        if line.strip() and line.strip().isidentifier()
                    }
                )
            )
            if declared:
                return declared
    suffixes = tuple(sorted(importlib.machinery.all_suffixes(), key=len, reverse=True))
    names: set[str] = set()
    for arcname in contents:
        parts = PurePosixPath(arcname).parts
        if not parts or parts[0].endswith((".dist-info", ".data")):
            continue
        if len(parts) > 1:
            if parts[0].isidentifier():
                names.add(parts[0])
            continue
        filename = parts[0]
        for suffix in suffixes:
            if filename.endswith(suffix):
                stem = filename.removesuffix(suffix)
                if stem.isidentifier():
                    names.add(stem)
                break
        else:
            if filename.endswith(".pyi"):
                stem = filename.removesuffix(".pyi")
                if stem.isidentifier():
                    names.add(stem)
    return tuple(sorted(names))


def _wheel_member_path(value: str) -> str:
    """Validate a canonical POSIX relative wheel zip member path."""
    path = PurePosixPath(value)
    if (
        not value
        or "\\" in value
        or value.startswith("/")
        or path.is_absolute()
        or path.as_posix() != value
        or any(part in {"", ".", ".."} for part in path.parts)
    ):
        msg = f"Derived wheel member {value!r} must be a canonical relative path"
        raise ValueError(msg)
    return value


def _is_dist_info_file(arcname: str, filename: str) -> bool:
    parts = PurePosixPath(arcname).parts
    return len(parts) == 2 and parts[0].endswith(".dist-info") and parts[1] == filename


def _canonical_header_value(value: str) -> str:
    return _FOLDED_WHITESPACE.sub(" ", value).strip()


def _canonical_metadata_digest(raw: bytes) -> str:
    message = BytesParser().parsebytes(raw)
    headers = sorted(
        (key.strip().lower(), _canonical_header_value(str(value)))
        for key, value in message.items()
        if key.strip().lower() not in _METADATA_IGNORED_HEADERS
    )
    return hashlib.sha256(canonical_json_bytes(headers)).hexdigest()


def _canonical_wheel_file_digest(raw: bytes) -> str:
    message = BytesParser().parsebytes(raw)
    fields = sorted(
        (key.strip().lower(), _canonical_header_value(str(value)))
        for key, value in message.items()
        if key.strip().lower() in _WHEEL_SEMANTIC_HEADERS
    )
    return hashlib.sha256(canonical_json_bytes(fields)).hexdigest()


def _requirements(values: tuple[str, ...] | list[str]) -> set[Requirement]:
    return {Requirement(value) for value in values}
