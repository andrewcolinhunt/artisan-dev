"""Unit tests for single-store and multi-store run history queries."""

from __future__ import annotations

import logging
import os
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from deltalake.exceptions import DeltaError

from artisan.errors import (
    ArtisanError,
    IncompatibleStoreError,
    PersistenceIntegrityError,
    StoreIntegrityError,
)
from artisan.schemas.composites.plan import DefinitionIdentity
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.schemas.orchestration.step_state import StepState
from artisan.visualization import StoreHistories, read_histories, read_history
from artisan.visualization import history as history_mod
from artisan.visualization.history import (
    _HISTORIES_SCHEMA,
    _SCHEMA,
    _UNREADABLE_SCHEMA,
    _call_entry,
    _filter_steps_by_params,
    _parse_params_json,
)


class _BytesPath:
    def __fspath__(self) -> bytes:
        return b"/tmp/store"


def _empty_single_frame() -> pl.DataFrame:
    return pl.DataFrame(schema=_SCHEMA)


def _sample_single_frame(artifact_id: str) -> pl.DataFrame:
    return pl.DataFrame(
        [
            {
                "pipeline_run_id": "run-1",
                "run_name": "alpha",
                "step_number": 0,
                "step_name": "gen",
                "step_run_id": "step-1",
                "operation": "pkg.Gen",
                "params": '{"seed":1}',
                "called_params": None,
                "other_settings": "{}",
                "role": "out",
                "artifact_type": "csv",
                "artifact_id": artifact_id,
                "produced": True,
                "reused_from": None,
                "finished_at": datetime(2026, 1, 1, tzinfo=UTC),
            }
        ],
        schema=_SCHEMA,
    )


def test_read_histories_empty_stores_returns_empty_schemas_without_warning(
    caplog: pytest.LogCaptureFixture,
) -> None:
    with caplog.at_level(logging.WARNING, logger="artisan.visualization.history"):
        result = read_histories([])
        with_params = read_histories([], params={"nonexistent_param": 1})

    for current in (result, with_params):
        assert isinstance(current, StoreHistories)
        assert current.rows.is_empty()
        assert current.rows.schema == _HISTORIES_SCHEMA
        assert len(current.rows.columns) == 16
        assert current.unreadable.is_empty()
        assert current.unreadable.schema == _UNREADABLE_SCHEMA
        assert len(current.unreadable.columns) == 3
    assert not caplog.records


@pytest.mark.parametrize(
    "bad_stores",
    [
        "runs/a/delta",
        b"runs/a/delta",
        Path("runs/a/delta"),
        123,
        ["runs/a/delta", b"runs/b/delta"],
        ["runs/a/delta", 123],
        [_BytesPath()],
    ],
)
def test_read_histories_rejects_invalid_stores_upfront(
    bad_stores: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    opened: list[str] = []

    def fail_if_called(*args: Any, **kwargs: Any) -> Any:
        opened.append(str(args))
        msg = "should not open any store"
        raise AssertionError(msg)

    monkeypatch.setattr(history_mod, "_read_store_history", fail_if_called)

    with pytest.raises(TypeError):
        read_histories(bad_stores)
    assert opened == []


@pytest.mark.parametrize("bad_ids", ["abc", b"abc", 123, [123]])
def test_history_readers_reject_invalid_artifact_ids(
    tmp_path: Path, bad_ids: Any
) -> None:
    with pytest.raises(TypeError):
        read_history(tmp_path, artifact_ids=bad_ids)
    with pytest.raises(TypeError):
        read_histories([], artifact_ids=bad_ids)
    with pytest.raises(TypeError):
        read_histories([tmp_path], artifact_ids=bad_ids)


@pytest.mark.parametrize(
    ("bad_params", "expected_error"),
    [
        ("seed=1", TypeError),
        ([("seed", 1)], TypeError),
        (42, TypeError),
        ({1: "a"}, TypeError),
        ({"seed": object()}, ValueError),
    ],
)
def test_history_readers_validate_params_upfront(
    tmp_path: Path, bad_params: Any, expected_error: type[Exception]
) -> None:
    with pytest.raises(expected_error):
        read_history(tmp_path, params=bad_params)
    with pytest.raises(expected_error):
        read_histories([], params=bad_params)


@pytest.mark.parametrize(
    ("stores", "files_root", "storage", "expected_error"),
    [
        ([], None, StorageConfig(protocol="s3"), ValueError),
        ([], None, "file", TypeError),
        ([], "", None, ValueError),
        ([], "   ", None, ValueError),
        ([], "s3://bucket/files", None, ValueError),
        ([], "file:///tmp/files?token=abc", None, ValueError),
        ([], b"/tmp/files", None, TypeError),
        (["s3://bucket/delta"], None, None, ValueError),
        (["/tmp/local-store", "s3://bucket/delta"], None, None, ValueError),
        ([""], None, None, ValueError),
        (["   "], None, None, ValueError),
        (["file:///tmp/delta?token=abc"], None, None, ValueError),
    ],
)
def test_read_histories_validates_storage_and_roots_upfront(
    stores: list[str],
    files_root: Any,
    storage: Any,
    expected_error: type[Exception],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    opened: list[str] = []

    def fail_if_called(store_path: str, **_kwargs: Any) -> Any:
        opened.append(store_path)
        msg = "should not open any store"
        raise AssertionError(msg)

    monkeypatch.setattr(history_mod, "_read_store_history", fail_if_called)

    with pytest.raises(expected_error):
        read_histories(stores, files_root=files_root, storage=storage)
    assert opened == []


def test_read_histories_deduplicates_exact_fspath_without_resolving(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    real_dir = tmp_path / "real_store"
    real_dir.mkdir()
    link_dir = tmp_path / "link_store"
    os.symlink(real_dir, link_dir)

    seen_paths: list[str] = []

    def fake_read(store_path: str, **_kwargs: Any) -> tuple[pl.DataFrame, set[str]]:
        seen_paths.append(store_path)
        return _sample_single_frame(f"art-{len(seen_paths)}"), set()

    monkeypatch.setattr(history_mod, "_read_store_history", fake_read)

    result = read_histories(
        [
            link_dir,
            str(link_dir),
            real_dir,
            "./relative/store",
            "relative/store",
            "./relative/store",
        ]
    )

    expected_order = [
        str(link_dir),
        str(real_dir),
        "./relative/store",
        "relative/store",
    ]
    assert seen_paths == expected_order
    assert result.rows["store"].to_list() == expected_order
    assert result.unreadable.is_empty()


def test_read_histories_forwards_files_root_and_storage_to_every_store(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    recorded: list[tuple[str, str | None, StorageConfig | None]] = []

    def fake_open(
        delta_root: str,
        *,
        files_root: str | None = None,
        storage: StorageConfig | None = None,
    ) -> Any:
        recorded.append((delta_root, files_root, storage))
        msg = "no manifest"
        raise IncompatibleStoreError(msg)

    from artisan.storage.io import retained_store

    monkeypatch.setattr(retained_store, "open_configured_store", fake_open)

    custom_files = str(tmp_path / "shared-files")
    storage = StorageConfig(protocol="file")
    stores = [str(tmp_path / "a"), str(tmp_path / "b")]

    result = read_histories(stores, files_root=custom_files, storage=storage)

    assert recorded == [
        (stores[0], custom_files, storage),
        (stores[1], custom_files, storage),
    ]
    assert result.unreadable["store"].to_list() == stores


def test_read_histories_exception_boundary_and_error_type_class_names(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    failures: dict[str, Exception] = {
        "store_incompat": IncompatibleStoreError("wrong format"),
        "store_integrity": StoreIntegrityError("missing table"),
        "store_persist": PersistenceIntegrityError("bad params json"),
        "store_os": PermissionError("access denied"),
        "store_delta": DeltaError("corrupt delta log"),
    }

    def fake_read(store_path: str, **_kwargs: Any) -> tuple[pl.DataFrame, set[str]]:
        if store_path in failures:
            raise failures[store_path]
        return _sample_single_frame("a" * 32), {"seed"}

    monkeypatch.setattr(history_mod, "_read_store_history", fake_read)

    with caplog.at_level(logging.WARNING, logger="artisan.visualization.history"):
        result = read_histories(["store_ok", *failures])

    assert result.rows["store"].to_list() == ["store_ok"]
    assert result.unreadable.to_dicts() == [
        {
            "store": "store_incompat",
            "error_type": "IncompatibleStoreError",
            "message": "wrong format",
        },
        {
            "store": "store_integrity",
            "error_type": "StoreIntegrityError",
            "message": "missing table",
        },
        {
            "store": "store_persist",
            "error_type": "PersistenceIntegrityError",
            "message": "bad params json",
        },
        {
            "store": "store_os",
            "error_type": "PermissionError",
            "message": "access denied",
        },
        {
            "store": "store_delta",
            "error_type": "DeltaError",
            "message": "corrupt delta log",
        },
    ]
    assert len(caplog.records) == 1
    assert "5 of 6" in caplog.records[0].getMessage()


@pytest.mark.parametrize(
    "unexpected",
    [ValueError("bad value"), TypeError("bad type"), RuntimeError("boom")],
)
def test_read_histories_propagates_non_storage_exceptions(
    unexpected: Exception,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    def fake_read(store_path: str, **_kwargs: Any) -> tuple[pl.DataFrame, set[str]]:
        if store_path == "bad_store":
            raise unexpected
        return _empty_single_frame(), set()

    monkeypatch.setattr(history_mod, "_read_store_history", fake_read)

    with (
        caplog.at_level(logging.WARNING, logger="artisan.visualization.history"),
        pytest.raises(type(unexpected), match=str(unexpected)),
    ):
        read_histories(["ok_store", "bad_store"])
    assert not caplog.records


def test_read_histories_unknown_param_raises_before_warning(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    def fake_read(store_path: str, **_kwargs: Any) -> tuple[pl.DataFrame, set[str]]:
        if store_path == "damaged":
            msg = "damaged"
            raise StoreIntegrityError(msg)
        return _empty_single_frame(), {"scale_factor"}

    monkeypatch.setattr(history_mod, "_read_store_history", fake_read)

    with (
        caplog.at_level(logging.WARNING, logger="artisan.visualization.history"),
        pytest.raises(ArtisanError, match="'scale_facter'") as caught,
    ):
        read_histories(["damaged", "healthy"], params={"scale_facter": 2.0})

    assert caught.value.envelope.suggestions == ["scale_factor"]
    assert not caplog.records


@pytest.mark.parametrize("raw", ["{broken", "[1, 2]", "null", "42"])
def test_parse_params_json_wraps_corrupt_values_as_persistence_integrity_error(
    raw: str,
) -> None:
    with pytest.raises(PersistenceIntegrityError):
        _parse_params_json(raw)

    definition = DefinitionIdentity(
        kind="creator",
        module="pkg.mod",
        qualname="Op",
        name="op",
        version="1",
    )
    with pytest.raises(PersistenceIntegrityError):
        _call_entry(("step",), definition, raw)

    state = StepState(
        pipeline_run_id="run-1",
        step_run_id="a" * 32,
        step_number=0,
        step_name="step",
        step_spec_id="spec-1",
        status=StepStatus.FAILED,
        state_sequence=1,
        operation_class="pkg.mod.Op",
        params_json=raw,
        input_refs_json="{}",
        compute_backend="local",
        compute_options_json="{}",
        total_count=1,
        succeeded_count=0,
        failed_count=1,
        timestamp=datetime(2026, 1, 1, tzinfo=UTC),
        duration_seconds=0.1,
        output_roles=frozenset(),
        output_types={},
    )
    with pytest.raises(PersistenceIntegrityError):
        _filter_steps_by_params([state], {"seed": 1})
