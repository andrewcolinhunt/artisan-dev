"""Local filesystem fixture for isolated candidate stores."""

from __future__ import annotations

from pathlib import Path

import pytest
from fsspec import AbstractFileSystem
from fsspec.implementations.local import LocalFileSystem

from artisan.schemas.execution.storage_config import StorageConfig


@pytest.fixture
def persistence_backend(
    tmp_path: Path,
) -> tuple[AbstractFileSystem, StorageConfig, str]:
    """Run storage proofs against isolated local directories."""
    return LocalFileSystem(), StorageConfig(), str(tmp_path / "backend")
