"""Filesystem fixtures for execution recording tests."""

from __future__ import annotations

from pathlib import Path

import pytest
from fsspec import AbstractFileSystem
from fsspec.implementations.local import LocalFileSystem


@pytest.fixture
def backend_fs(tmp_path: Path) -> tuple[AbstractFileSystem, str]:
    """Return a local filesystem and root directory."""
    return LocalFileSystem(), str(tmp_path)
