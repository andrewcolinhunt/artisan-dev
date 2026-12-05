"""Verify pipeline store entry points reject non-local storage before backend lookup."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any

import pytest
from fsspec import AbstractFileSystem
from fsspec.implementations.local import LocalFileSystem
from fsspec.implementations.memory import MemoryFileSystem

from artisan.cli import main as cli_main
from artisan.errors import StoreIntegrityError
from artisan.operations.curator.ingest_pipeline_step import IngestPipelineStep
from artisan.orchestration import PipelineManager
from artisan.orchestration.engine.source_import import import_configured_outputs
from artisan.provenance import provenance_edges
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.orchestration.pipeline_config import PipelineConfig
from artisan.storage.io.publication import (
    publish_immutable_bytes,
    publish_immutable_file,
)
from artisan.storage.io.retained_store import (
    bind_configured_store,
    create_retained_store,
    open_configured_store,
    open_retained_store,
    require_local_storage,
)


class _FakeS3FileSystem(AbstractFileSystem):
    """Non-local filesystem claiming the S3 protocol without requiring s3fs."""

    protocol = ("s3", "s3a")


@pytest.fixture(autouse=True)
def block_s3fs_import(monkeypatch: pytest.MonkeyPatch) -> None:
    """Simulate an environment without optional s3fs installed."""
    for name in list(sys.modules):
        if name == "s3fs" or name.startswith("s3fs."):
            monkeypatch.delitem(sys.modules, name, raising=False)
    monkeypatch.setitem(sys.modules, "s3fs", None)


def test_require_local_storage_accepts_local_configs_and_roots(tmp_path: Path) -> None:
    require_local_storage(
        StorageConfig(),
        fs=LocalFileSystem(),
        roots=(
            str(tmp_path / "delta"),
            f"file://{tmp_path / 'files'}",
            f"local://{tmp_path / 'staging'}",
            "",
        ),
    )


@pytest.mark.parametrize("protocol", ["s3", "gcs", "memory"])
def test_pipeline_config_rejects_nonlocal_storage_without_importing_s3fs(
    tmp_path: Path, protocol: str
) -> None:
    with pytest.raises(
        ValueError, match="Remote pipeline stores are currently unsupported"
    ):
        PipelineConfig(
            name="remote",
            delta_root=f"{protocol}://bucket/delta",
            staging_root=f"{protocol}://bucket/staging",
            files_root=f"{protocol}://bucket/files",
            working_root=str(tmp_path / "work"),
            storage=StorageConfig(protocol=protocol),
        )


@pytest.mark.parametrize(
    ("delta_root", "staging_root", "files_root"),
    [
        ("s3://bucket/delta", "/local/staging", None),
        ("/local/delta", "s3://bucket/staging", None),
        ("/local/delta", "/local/staging", "s3://bucket/files"),
        ("memory://bucket/delta", "/local/staging", None),
        ("/local/delta", "memory://bucket/staging", None),
        ("/local/delta", "/local/staging", "memory://bucket/files"),
    ],
)
def test_pipeline_config_rejects_remote_roots_with_default_local_storage(
    tmp_path: Path,
    delta_root: str,
    staging_root: str,
    files_root: str | None,
) -> None:
    with pytest.raises(
        ValueError, match="Remote pipeline store roots are currently unsupported"
    ):
        PipelineConfig(
            name="remote-root",
            delta_root=delta_root,
            staging_root=staging_root,
            files_root=files_root,
            working_root=str(tmp_path / "work"),
        )


@pytest.mark.parametrize("entry", ["create", "resume"])
@pytest.mark.parametrize(
    ("storage", "delta_root", "staging_root", "files_root", "match"),
    [
        (
            StorageConfig(protocol="s3"),
            "s3://bucket/delta",
            "s3://bucket/staging",
            "s3://bucket/files",
            "Remote pipeline stores are currently unsupported",
        ),
        (
            StorageConfig(),
            "s3://bucket/delta",
            "/local/staging",
            None,
            "Remote pipeline store roots are currently unsupported",
        ),
        (
            StorageConfig(),
            "/local/delta",
            "/local/staging",
            "memory://bucket/files",
            "Remote pipeline store roots are currently unsupported",
        ),
    ],
)
def test_pipeline_manager_create_and_resume_reject_remote_stores(
    tmp_path: Path,
    entry: str,
    storage: StorageConfig,
    delta_root: str,
    staging_root: str,
    files_root: str | None,
    match: str,
) -> None:
    kwargs: dict[str, Any] = {
        "delta_root": delta_root,
        "staging_root": staging_root,
        "files_root": files_root,
        "working_root": str(tmp_path / "work"),
        "storage": storage,
    }
    with pytest.raises(ValueError, match=match):
        if entry == "create":
            PipelineManager.create(name="remote", **kwargs)
        else:
            PipelineManager.resume(**kwargs)


@pytest.mark.parametrize("opener", [create_retained_store, open_retained_store])
def test_retained_store_create_and_open_reject_nonlocal_fs_and_roots(
    tmp_path: Path, opener: Any
) -> None:
    with pytest.raises(
        ValueError, match="Remote pipeline stores are currently unsupported"
    ):
        opener(
            str(tmp_path / "delta"),
            str(tmp_path / "files"),
            fs=MemoryFileSystem(),
        )
    with pytest.raises(
        ValueError, match="Remote pipeline stores are currently unsupported"
    ):
        opener(
            "s3://bucket/delta",
            "s3://bucket/files",
            fs=_FakeS3FileSystem(),
        )
    with pytest.raises(
        ValueError, match="Remote pipeline store roots are currently unsupported"
    ):
        opener(
            "s3://bucket/delta",
            str(tmp_path / "files"),
            fs=LocalFileSystem(),
        )
    with pytest.raises(
        ValueError, match="Remote pipeline store roots are currently unsupported"
    ):
        opener(
            str(tmp_path / "delta"),
            "memory://bucket/files",
            fs=LocalFileSystem(),
        )


@pytest.mark.parametrize("opener", [bind_configured_store, open_configured_store])
def test_configured_store_helpers_reject_remote_storage_fs_and_roots(
    tmp_path: Path, opener: Any
) -> None:
    with pytest.raises(
        ValueError, match="Remote pipeline stores are currently unsupported"
    ):
        opener(
            "s3://bucket/delta",
            files_root="s3://bucket/files",
            storage=StorageConfig(protocol="s3"),
        )
    with pytest.raises(
        ValueError, match="Remote pipeline stores are currently unsupported"
    ):
        opener(
            "s3://bucket/delta",
            files_root="s3://bucket/files",
            fs=_FakeS3FileSystem(),
        )
    with pytest.raises(
        ValueError, match="Remote pipeline store roots are currently unsupported"
    ):
        opener("s3://bucket/delta")
    with pytest.raises(
        ValueError, match="Remote pipeline store roots are currently unsupported"
    ):
        opener(str(tmp_path / "delta"), files_root="memory://bucket/files")


@pytest.mark.parametrize(
    ("delta_root", "files_root", "storage", "match"),
    [
        (
            "s3://bucket/delta",
            "s3://bucket/files",
            StorageConfig(protocol="s3"),
            "Remote pipeline stores are currently unsupported",
        ),
        (
            "s3://bucket/delta",
            None,
            StorageConfig(),
            "Remote pipeline store roots are currently unsupported",
        ),
        (
            "/local/delta",
            "memory://bucket/files",
            StorageConfig(),
            "Remote pipeline store roots are currently unsupported",
        ),
    ],
)
def test_source_import_rejects_remote_storage_without_importing_s3fs(
    delta_root: str,
    files_root: str | None,
    storage: StorageConfig,
    match: str,
) -> None:
    operation = IngestPipelineStep(
        params={
            "source_delta_root": delta_root,
            "source_files_root": files_root,
            "source_run_id": "run-1",
            "source_step": 0,
            "source_storage": storage,
        }
    )
    with pytest.raises(ValueError, match=match):
        import_configured_outputs(operation, step_number=1)


def test_provenance_edges_rejects_remote_storage_and_roots(tmp_path: Path) -> None:
    with pytest.raises(
        ValueError, match="Remote pipeline stores are currently unsupported"
    ):
        provenance_edges(
            "s3://bucket/delta",
            "a" * 32,
            storage=StorageConfig(protocol="s3"),
            files_root="s3://bucket/files",
        )
    with pytest.raises(
        ValueError, match="Remote pipeline store roots are currently unsupported"
    ):
        provenance_edges("s3://bucket/delta", "a" * 32)
    with pytest.raises(
        ValueError, match="Remote pipeline store roots are currently unsupported"
    ):
        provenance_edges(
            str(tmp_path / "delta"),
            "a" * 32,
            files_root="memory://bucket/files",
        )


def test_immutable_publication_rejects_nonlocal_filesystems_without_importing_s3fs(
    tmp_path: Path,
) -> None:
    source = tmp_path / "source.bin"
    source.write_bytes(b"payload")
    for fs in (MemoryFileSystem(), _FakeS3FileSystem()):
        with pytest.raises(StoreIntegrityError, match="unsupported"):
            publish_immutable_bytes(fs, "s3://bucket/object.json", b"payload")
        with pytest.raises(StoreIntegrityError, match="unsupported"):
            publish_immutable_file(
                fs,
                "s3://bucket/object.bin",
                str(source),
                source_fs=LocalFileSystem(),
            )


@pytest.mark.parametrize("json_mode", [True, False])
@pytest.mark.parametrize(
    "command_kind",
    [
        "runs",
        "failures",
        "provenance",
        "replay",
        "repair",
        "inspect",
        "export",
    ],
)
@pytest.mark.parametrize("source_kind", ["s3_root", "storage_config", "remote_files"])
def test_cli_store_commands_reject_remote_stores_with_artisan_envelope(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    json_mode: bool,
    command_kind: str,
    source_kind: str,
) -> None:
    storage_file = tmp_path / "storage.json"
    storage_file.write_text(StorageConfig(protocol="s3").model_dump_json())
    request_file = tmp_path / "request.json"
    request_file.write_text(
        json.dumps(
            {
                "pipeline_run_id": "run-1",
                "step_name": "score",
                "role": "metrics",
                "spec": {
                    "label": "Score threshold",
                    "checks": [
                        {
                            "check_id": "score",
                            "metric_path": ["score"],
                            "operator": "ge",
                            "threshold": 1,
                        }
                    ],
                },
            }
        )
    )

    if source_kind == "s3_root":
        store_args = ["--delta-root", "s3://bucket/delta"]
    elif source_kind == "storage_config":
        store_args = [
            "--delta-root",
            str(tmp_path / "delta"),
            "--storage-config",
            str(storage_file),
        ]
    else:
        store_args = [
            "--delta-root",
            str(tmp_path / "delta"),
            "--files-root",
            "memory://bucket/files",
        ]

    if command_kind == "runs":
        argv = ["runs", *store_args]
    elif command_kind == "failures":
        argv = ["failures", *store_args]
    elif command_kind == "provenance":
        argv = ["provenance", "a" * 32, *store_args]
    elif command_kind == "replay":
        argv = [
            "execution",
            "replay",
            "exec-1",
            "--operation",
            "artisan.operations.examples.data_generator:DataGenerator",
            "--debug-root",
            str(tmp_path / "debug"),
            *store_args,
        ]
    elif command_kind == "repair":
        argv = [
            "store",
            "repair",
            "--staging-root",
            str(tmp_path / "staging"),
            *store_args,
        ]
    elif command_kind == "inspect":
        argv = ["inspect", "run", "list_runs", *store_args]
    else:
        argv = [
            "evidence",
            "export",
            "assess_outcomes",
            "--request",
            str(request_file),
            "--output",
            str(tmp_path / "export-out"),
            *store_args,
        ]

    if json_mode:
        argv.append("--json")

    code = cli_main(argv)
    captured = capsys.readouterr()
    assert code == 1
    if json_mode:
        payload = json.loads(captured.out)
        assert payload["code"] == "incompatible_store"
        assert payload["error_type"] == "config"
        assert payload["recovery_hint"] == "CHECK_INPUT"
        assert "Remote pipeline store" in payload["message"]
    else:
        assert "Remote pipeline store" in captured.err


@pytest.mark.parametrize("json_mode", [False, True])
def test_cli_store_repair_rejects_remote_staging_root(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    json_mode: bool,
) -> None:
    argv = [
        "store",
        "repair",
        "--delta-root",
        str(tmp_path / "delta"),
        "--staging-root",
        "s3://bucket/staging",
    ]
    if json_mode:
        argv.append("--json")

    code = cli_main(argv)
    captured = capsys.readouterr()
    assert code == 1
    if json_mode:
        payload = json.loads(captured.out)
        assert payload["code"] == "incompatible_store"
        assert payload["error_type"] == "config"
        assert payload["recovery_hint"] == "CHECK_INPUT"
        assert "Remote pipeline store" in payload["message"]
    else:
        assert "Remote pipeline store" in captured.err
