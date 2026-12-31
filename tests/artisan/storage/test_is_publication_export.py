"""Tests for ``is_publication_export`` root detection."""

from __future__ import annotations

from pathlib import Path

from fixtures.retained_inspection import commit_inspection_attempt
from fsspec.implementations.local import LocalFileSystem
from fsspec.implementations.memory import MemoryFileSystem

from artisan.schemas import CSVArtifact
from artisan.storage import ArtifactStore, export_publication, is_publication_export
from artisan.storage.publication import (
    is_publication_export as publication_is_publication_export,
)


def test_is_publication_export_reexported_from_storage_package() -> None:
    import artisan.storage as storage_pkg

    assert "is_publication_export" in storage_pkg.__all__
    assert is_publication_export is publication_is_publication_export


def test_is_publication_export_detects_real_bundle_and_rejects_live_store(
    tmp_path: Path,
) -> None:
    delta_root = tmp_path / "delta"
    artifact = CSVArtifact.draft(b"value\n1\n", "data.csv", 0).finalize()
    commit_inspection_attempt(delta_root, outputs={"data": [artifact]})

    assert is_publication_export(delta_root) is False
    assert is_publication_export(str(delta_root)) is False
    assert is_publication_export(tmp_path / "missing") is False
    assert is_publication_export("") is False
    assert is_publication_export("   ") is False

    store = ArtifactStore(str(delta_root))
    publication = export_publication(store, tmp_path / "bundle", redact=())

    assert is_publication_export(publication.directory) is True
    assert is_publication_export(str(publication.directory)) is True
    assert is_publication_export(f"file://{publication.directory}") is True
    assert (
        is_publication_export(str(publication.directory), fs=LocalFileSystem()) is True
    )


def test_is_publication_export_requires_file_not_directory(tmp_path: Path) -> None:
    fake_root = tmp_path / "not-a-bundle"
    (fake_root / "inspection.json").mkdir(parents=True)

    assert is_publication_export(fake_root) is False
    assert is_publication_export(str(fake_root), fs=LocalFileSystem()) is False


def test_is_publication_export_supports_nonlocal_fs_and_uris() -> None:
    mem_fs = MemoryFileSystem()
    prefix = "/is_pub_export_test_root"
    mem_fs.pipe_file(f"{prefix}/bundle/inspection.json", b"{}")

    assert is_publication_export(f"{prefix}/bundle", fs=mem_fs) is True
    assert is_publication_export(f"{prefix}/empty", fs=mem_fs) is False
    assert is_publication_export(f"memory://{prefix}/bundle") is True
    assert is_publication_export(f"memory://{prefix}/empty") is False
