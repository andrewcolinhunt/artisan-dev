"""Shared fixtures for orchestration tests."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock

import pytest
from fixtures.store_format import publish_test_store
from fsspec.implementations.local import LocalFileSystem


@pytest.fixture
def delta_root(tmp_path: Path) -> Path:
    """Initialize a conventional orchestration-test Delta root with the supported format."""
    root = tmp_path / "delta"
    publish_test_store(str(root), LocalFileSystem())
    return root


@pytest.fixture
def mock_native_ownership() -> MagicMock:
    """Supply settled ownership for routing tests that replace the actual pool."""
    ownership = MagicMock()
    ownership.supervisor.attachment = {"secret": "test-scope-capability"}
    ownership.cancelled = False
    ownership.closed = True
    ownership.reason = None
    ownership.advance.return_value = False
    ownership.finish.return_value = True
    return ownership
