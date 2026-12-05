"""Output source bindings identify a configured store without repeated reads."""

from __future__ import annotations

import shutil
from pathlib import Path

import polars as pl
import pytest
from deltalake import DeltaTable
from fsspec import AbstractFileSystem
from fsspec.implementations.local import LocalFileSystem

from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.schemas.enums import TablePath
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.storage.core.table_schemas import get_physical_schema_for_path
from artisan.storage.io.retained_commit import RetainedCommitter, _identity_root
from artisan.storage.io.retained_store import create_retained_store, open_retained_store


def _create(root: Path) -> RetainedCommitter:
    return create_retained_store(
        str(root / "delta"), str(root / "files"), fs=LocalFileSystem()
    )


def test_store_identity_is_captured_at_open_and_stable_across_append(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    committer = _create(tmp_path)
    identity = committer.store_identity
    tracker = RetainedStepTracker(committer, "source-run")
    tracker.create_attempt(
        StepStartRecord(
            step_run_id="a" * 32,
            step_number=0,
            step_name="source",
            operation_class="example.Source",
            params_json="{}",
            input_refs_json="{}",
            compute_backend="local",
            compute_options_json="{}",
            output_roles_json='["data"]',
            output_types_json='{"data":"csv"}',
        )
    )
    reopened = open_retained_store(
        committer.delta_root, committer.files_root, fs=committer.fs
    )
    assert reopened.store_identity == identity
    assert DeltaTable(str(tmp_path / "delta" / TablePath.STEPS.value)).version() > 0

    def forbidden_snapshot(table_path: str) -> None:
        pytest.fail(f"Cached identity reopened {table_path}")

    monkeypatch.setattr(reopened, "_snapshot", forbidden_snapshot)
    assert reopened.store_identity is reopened.store_identity


def test_local_store_aliases_share_identity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    committer = _create(tmp_path / "source")
    (tmp_path / "alias").symlink_to(tmp_path / "source", target_is_directory=True)
    monkeypatch.chdir(tmp_path)
    bindings = (
        ("source/delta", "source/files"),
        ((tmp_path / "source/delta").as_uri(), (tmp_path / "source/files").as_uri()),
        (str(tmp_path / "alias/delta"), str(tmp_path / "alias/files")),
    )
    for delta_root, files_root in bindings:
        reopened = open_retained_store(delta_root, files_root, fs=committer.fs)
        assert reopened.store_identity == committer.store_identity


def test_copied_store_and_different_files_binding_have_distinct_identity(
    tmp_path: Path,
) -> None:
    committer = _create(tmp_path / "source")
    copy_root = tmp_path / "copy"
    shutil.copytree(tmp_path / "source", copy_root)
    copied = open_retained_store(
        str(copy_root / "delta"), str(copy_root / "files"), fs=committer.fs
    )
    rebound = open_retained_store(
        committer.delta_root, str(tmp_path / "other-files"), fs=committer.fs
    )
    assert (
        copied.store_identity.steps_table_id == committer.store_identity.steps_table_id
    )
    assert copied.store_identity != committer.store_identity
    assert rebound.store_identity != committer.store_identity


def test_replaced_steps_table_changes_store_identity(tmp_path: Path) -> None:
    committer = _create(tmp_path)
    identity = committer.store_identity
    steps = tmp_path / "delta" / TablePath.STEPS.value
    shutil.rmtree(steps)
    pl.DataFrame(
        schema=get_physical_schema_for_path(TablePath.STEPS.value)
    ).write_delta(str(steps))
    reopened = open_retained_store(
        committer.delta_root, committer.files_root, fs=committer.fs
    )
    assert reopened.store_identity.delta_root == identity.delta_root
    assert reopened.store_identity.steps_table_id != identity.steps_table_id


def test_independent_stores_have_distinct_table_ids(tmp_path: Path) -> None:
    first, second = _create(tmp_path / "first"), _create(tmp_path / "second")
    assert first.store_identity.steps_table_id != second.store_identity.steps_table_id


def test_remote_identity_preserves_object_key_components() -> None:
    fs = AbstractFileSystem()
    assert _identity_root("s3://bucket/a/../b//prefix/", fs) == (
        "s3://bucket/a/../b//prefix"
    )
    assert _identity_root("s3://bucket/prefix//", fs) != _identity_root(
        "s3://bucket/prefix/", fs
    )
