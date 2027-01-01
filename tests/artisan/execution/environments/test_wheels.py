"""Wheel metadata verification, semantic hashing, and top-level module discovery."""

from __future__ import annotations

import base64
import csv
import hashlib
import io
from pathlib import Path
from zipfile import ZipFile

import pytest
from fixtures.wheels import write_wheel

from artisan.execution.environments.source import LocalPackageInput
from artisan.execution.environments.wheels import (
    read_wheel_metadata,
    semantic_wheel_digest,
    verify_package_metadata,
    verify_wheel_metadata,
    wheel_contents,
    wheel_top_levels,
)


@pytest.fixture
def locked() -> LocalPackageInput:
    return LocalPackageInput(
        root=".",
        name="probe",
        version=None,
        requirements=("packaging>=24",),
        requires_python=">=3.12",
    )


def _rewrite_wheel(
    path: Path,
    *,
    metadata_bytes: bytes | None = None,
    wheel_bytes: bytes | None = None,
    extra_files: dict[str, bytes] | None = None,
) -> Path:
    """Create a valid wheel with custom METADATA, WHEEL, and extra files."""
    files: dict[str, bytes] = {
        "probe/__init__.py": b"VALUE = 1\n",
        "probe-0.1.0.dist-info/METADATA": metadata_bytes
        if metadata_bytes is not None
        else (
            b"Metadata-Version: 2.1\n"
            b"Name: probe\n"
            b"Version: 0.1.0\n"
            b"Requires-Python: >=3.12\n"
            b"Requires-Dist: packaging>=24\n"
        ),
        "probe-0.1.0.dist-info/WHEEL": wheel_bytes
        if wheel_bytes is not None
        else (
            b"Wheel-Version: 1.0\n"
            b"Generator: hatchling 1.27.0\n"
            b"Root-Is-Purelib: true\n"
            b"Tag: py3-none-any\n"
        ),
    }
    if extra_files:
        files.update(extra_files)
    rows: list[list[str]] = []
    for name, content in sorted(files.items()):
        digest = (
            base64.urlsafe_b64encode(hashlib.sha256(content).digest())
            .rstrip(b"=")
            .decode()
        )
        rows.append([name, f"sha256={digest}", str(len(content))])
    record_name = "probe-0.1.0.dist-info/RECORD"
    rows.append([record_name, "", ""])
    buf = io.StringIO()
    csv.writer(buf, lineterminator="\n").writerows(rows)
    files[record_name] = buf.getvalue().encode("utf-8")
    with ZipFile(path, "w") as archive:
        for name, content in sorted(files.items()):
            archive.writestr(name, content)
    return path


def test_wheel_metadata_agrees_with_static_source_and_canonical_lock(
    tmp_path: Path, locked: LocalPackageInput
) -> None:
    wheel = write_wheel(tmp_path / "probe.whl")
    assert verify_wheel_metadata(wheel, locked) == "0.1.0"
    assert "probe/__init__.py" in wheel_contents(wheel)


@pytest.mark.parametrize(
    ("field", "changed"),
    [
        ("name", "different"),
        ("dependency", "packaging>=25"),
        ("python", ">=3.13"),
    ],
)
def test_wheel_metadata_rejects_divergence(
    tmp_path: Path,
    locked: LocalPackageInput,
    field: str,
    changed: str,
) -> None:
    wheel = write_wheel(tmp_path / "probe.whl", **{field: changed})
    with pytest.raises(ValueError, match="differs|differ"):
        verify_wheel_metadata(wheel, locked)


def test_wheel_metadata_rejects_version_divergence_when_locked_version_set(
    tmp_path: Path,
) -> None:
    locked_with_version = LocalPackageInput(
        root=".",
        name="probe",
        version="0.1.0",
        requirements=("packaging>=24",),
        requires_python=">=3.12",
    )
    wheel = write_wheel(tmp_path / "probe.whl", version="0.2.0")
    with pytest.raises(ValueError, match="version differs"):
        verify_wheel_metadata(wheel, locked_with_version)


def test_wheel_requirements_compare_normalized_names_specifiers_and_markers(
    tmp_path: Path,
) -> None:
    wheel = write_wheel(
        tmp_path / "probe.whl",
        dependency="Example_Name[extra] (>=1,<3); python_version >= '3.12'",
    )
    locked = LocalPackageInput(
        root=".",
        name="probe",
        version="0.1",
        requirements=('example-name[extra]<3,>=1; python_version >= "3.12"',),
        requires_python=">=3.12",
    )
    assert verify_wheel_metadata(wheel, locked) == "0.1.0"


def test_wheel_rejects_payload_not_covered_by_record(tmp_path: Path) -> None:
    wheel = write_wheel(tmp_path / "probe.whl")
    with ZipFile(wheel, "a") as archive:
        archive.writestr("probe/unregistered.py", "unexpected")
    with pytest.raises(ValueError, match="exact file set"):
        wheel_contents(wheel)


def test_wheel_contents_accepts_data_scripts(
    tmp_path: Path, locked: LocalPackageInput
) -> None:
    wheel = write_wheel(
        tmp_path / "probe.whl",
        extra_files={"probe-0.1.0.data/scripts/probe": b"#!python\npass\n"},
    )
    contents = wheel_contents(wheel)
    assert "probe-0.1.0.data/scripts/probe" in contents
    assert verify_wheel_metadata(wheel, locked) == "0.1.0"


def test_semantic_wheel_digest_ignores_readme_generator_line_endings_and_pyc(
    tmp_path: Path,
) -> None:
    base = _rewrite_wheel(
        tmp_path / "base.whl",
        metadata_bytes=(
            b"Metadata-Version: 2.1\n"
            b"Name: probe\n"
            b"Version: 0.1.0\n"
            b"Requires-Python: >=3.12\n"
            b"Description-Content-Type: text/markdown\n"
            b"\n"
            b"# README v1\n\nOriginal prose.\n"
        ),
        wheel_bytes=(
            b"Wheel-Version: 1.0\n"
            b"Generator: hatchling 1.27.0\n"
            b"Root-Is-Purelib: true\n"
            b"Tag: py3-none-any\n"
        ),
    )
    edited = _rewrite_wheel(
        tmp_path / "edited.whl",
        metadata_bytes=(
            b"Metadata-Version: 2.1\r\n"
            b"Version: 0.1.0\r\n"
            b"Name: probe\r\n"
            b"Requires-Python:\r\n >=3.12\r\n"
            b"Description: Legacy inline description\r\n"
            b"        folded continuation line\r\n"
            b"Description-Content-Type: text/x-rst\r\n"
            b"\r\n"
            b"Title\r\n=====\r\n\r\nCompletely different README!\r\n"
        ),
        wheel_bytes=(
            b"Wheel-Version: 1.1\r\n"
            b"Generator: setuptools 78.1.0\r\n"
            b"Tag: py3-none-any\r\n"
            b"Root-Is-Purelib: true\r\n"
        ),
        extra_files={
            "probe/__pycache__/__init__.cpython-312.pyc": b"bytecode",
        },
    )
    assert semantic_wheel_digest(base) == semantic_wheel_digest(edited)


@pytest.mark.parametrize(
    ("label", "kwargs"),
    [
        ("code", {"extra_files": {"probe/__init__.py": b"VALUE = 2\n"}}),
        (
            "license",
            {"extra_files": {"probe-0.1.0.dist-info/licenses/LICENSE": b"MIT\n"}},
        ),
        (
            "tag",
            {
                "wheel_bytes": (
                    b"Wheel-Version: 1.0\n"
                    b"Generator: hatchling 1.27.0\n"
                    b"Root-Is-Purelib: false\n"
                    b"Tag: cp312-cp312-manylinux_2_17_x86_64\n"
                )
            },
        ),
        (
            "dependency",
            {
                "metadata_bytes": (
                    b"Metadata-Version: 2.1\n"
                    b"Name: probe\n"
                    b"Version: 0.1.0\n"
                    b"Requires-Python: >=3.12\n"
                    b"Requires-Dist: packaging>=25\n"
                )
            },
        ),
    ],
)
def test_semantic_wheel_digest_changes_on_semantic_edits(
    tmp_path: Path, label: str, kwargs: dict[str, object]
) -> None:
    base = _rewrite_wheel(tmp_path / "base.whl")
    changed = _rewrite_wheel(tmp_path / f"changed-{label}.whl", **kwargs)  # type: ignore[arg-type]
    assert semantic_wheel_digest(base) != semantic_wheel_digest(changed)


def test_wheel_top_levels_prefers_top_level_txt_and_falls_back_to_archive_roots(
    tmp_path: Path,
) -> None:
    with_txt = _rewrite_wheel(
        tmp_path / "with_txt.whl",
        extra_files={
            "probe-0.1.0.dist-info/top_level.txt": b"alpha\nbeta\n",
            "alpha/__init__.py": b"",
            "beta.py": b"",
        },
    )
    assert wheel_top_levels(wheel_contents(with_txt)) == ("alpha", "beta")

    without_txt = _rewrite_wheel(
        tmp_path / "without_txt.whl",
        extra_files={
            "probe/__init__.py": b"",
            "single_mod.py": b"",
            "native_ext.cpython-312-x86_64-linux-gnu.so": b"\x7fELF",
            "probe-0.1.0.data/scripts/cli": b"#!/bin/sh\n",
        },
    )
    assert wheel_top_levels(wheel_contents(without_txt)) == (
        "native_ext",
        "probe",
        "single_mod",
    )


def test_read_and_verify_package_metadata_matches_wheel_metadata(
    tmp_path: Path,
) -> None:
    wheel = _rewrite_wheel(
        tmp_path / "meta.whl",
        metadata_bytes=(
            b"Metadata-Version: 2.1\n"
            b"Name: probe\n"
            b"Version: 0.2.0\n"
            b"Requires-Python: >=3.12\n"
            b"Requires-Dist: pydantic>=2.0\n\n"
            b"# README body\n"
        ),
    )
    meta = read_wheel_metadata(wheel)
    assert meta.name == "probe"
    assert meta.version == "0.2.0"
    assert meta.requires_dist == ("pydantic>=2.0",)
    assert meta.requires_python == ">=3.12"
    locked = LocalPackageInput(
        root=".",
        name="probe",
        version="0.2.0",
        requirements=("pydantic>=2.0",),
        requires_python=">=3.12",
    )
    assert (
        verify_package_metadata(
            name=meta.name,
            version=meta.version,
            requires_dist=meta.requires_dist,
            requires_python=meta.requires_python,
            locked=locked,
        )
        == "0.2.0"
    )
