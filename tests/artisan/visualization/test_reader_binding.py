"""Public analysis readers preserve explicit filesystem and carrier-root binding."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest
from fsspec import AbstractFileSystem
from fsspec.implementations.local import LocalFileSystem

from artisan.orchestration import list_runs
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.storage.io.retained_store import (
    create_retained_store,
    open_configured_store,
)
from artisan.visualization.inspect import inspect_pipeline


class UnopenedCloud(AbstractFileSystem):
    protocol = "s3"

    def exists(self, path: str, **kwargs: Any) -> bool:
        pytest.fail("Invalid configuration must reject before I/O")


@pytest.mark.parametrize("extra", [{"fs": LocalFileSystem()}, {"storage_options": {}}])
def test_configured_open_rejects_two_storage_spellings_before_io(
    extra: dict[str, object],
) -> None:
    with (
        patch("artisan.storage.io.retained_store._bind_retained_store") as opened,
        pytest.raises(ValueError, match="not both"),
    ):
        open_configured_store("/unused", storage=StorageConfig(), **extra)
    opened.assert_not_called()


def test_nonlocal_reader_rejects_before_io() -> None:
    with pytest.raises(
        ValueError, match="Remote pipeline stores are currently unsupported"
    ):
        inspect_pipeline("s3://synthetic/delta", fs=UnopenedCloud())


def test_configured_open_preserves_exact_fs_options_and_custom_root(
    tmp_path: Path,
) -> None:
    fs = LocalFileSystem()
    options = {"CUSTOM_OPTION": "synthetic"}
    delta_root = str(tmp_path / "delta")
    files_root = str(tmp_path / "carriers")
    with (
        patch("artisan.storage.io.retained_store._bind_retained_store") as opened,
        patch("artisan.storage.io.retained_store.assert_retained_store") as asserted,
        patch("artisan.storage.io.retained_store._validate_required_tables") as checked,
    ):
        open_configured_store(
            delta_root,
            files_root=files_root,
            fs=fs,
            storage_options=options,
        )
    opened.assert_called_once_with(
        delta_root, files_root, fs=fs, storage_options=options, writer=None
    )
    asserted.assert_called_once_with(
        opened.return_value.delta_root, opened.return_value.fs
    )
    checked.assert_called_once_with(opened.return_value)


def test_configured_open_rejects_nonlocal_fs_before_binding() -> None:
    with (
        patch("artisan.storage.io.retained_store._bind_retained_store") as opened,
        pytest.raises(
            ValueError, match="Remote pipeline stores are currently unsupported"
        ),
    ):
        open_configured_store(
            "s3://synthetic/delta",
            files_root="s3://carriers/root",
            fs=UnopenedCloud(),
        )
    opened.assert_not_called()


def test_list_runs_forwards_storage_as_call_context(tmp_path: Path) -> None:
    root, files = tmp_path / "delta", tmp_path / "custom-carriers"
    storage = StorageConfig()
    create_retained_store(str(root), str(files), fs=storage.filesystem())
    from artisan.storage.io import retained_store

    bind = retained_store.bind_configured_store
    with patch.object(retained_store, "bind_configured_store", wraps=bind) as tracked:
        result = list_runs(str(root), files_root=str(files), storage=storage)
    assert result.is_empty()
    tracked.assert_called_once_with(str(root), files_root=str(files), storage=storage)


def test_visualization_first_import_does_not_cycle_through_timing() -> None:
    subprocess.run(
        [
            sys.executable,
            "-c",
            "from artisan.visualization import inspect_pipeline, PipelineTimings",
        ],
        check=True,
        capture_output=True,
        text=True,
    )
