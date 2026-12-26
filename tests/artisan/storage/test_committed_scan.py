"""Pure visibility and owner-audit rules used by verified retained reads."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from fsspec.implementations.local import LocalFileSystem

from artisan.errors import StoreIntegrityError
from artisan.schemas.enums import TablePath
from artisan.storage.core import committed_scan
from artisan.storage.core.committed_scan import (
    audit_table_owners,
    filter_committed_rows,
    verify_snapshot_effect,
)
from artisan.storage.core.table_schemas import (
    ARTIFACT_INDEX_SCHEMA,
    LOGICAL_COMMITS_SCHEMA,
    get_physical_schema_for_path,
)
from artisan.storage.io.commit_contract import TableEffect
from artisan.storage.io.delta_files import TABLE_CONFIGURATION, DeltaSnapshot
from artisan.storage.io.logical_control import planned_control
from artisan.storage.io.plan_evidence import canonical_table_plan_key


@pytest.mark.parametrize("owner", [None, "input_registration:unknown"])
def test_scan_hides_invalid_owners_while_explicit_audit_rejects(owner):
    physical = pl.DataFrame(
        {"artifact_id": ["a" * 32], "logical_commit_id": [owner]},
        schema={"artifact_id": pl.String, "logical_commit_id": pl.String},
    )
    controls = pl.DataFrame(schema=LOGICAL_COMMITS_SCHEMA)
    assert filter_committed_rows(
        physical, TablePath.ARTIFACT_INDEX.value, controls
    ).is_empty()
    with pytest.raises(StoreIntegrityError, match="unowned|unknown owners"):
        audit_table_owners(physical, TablePath.ARTIFACT_INDEX.value, controls)


def test_step_visibility_requires_valid_terminal_owner():
    complete_id = "step_result:" + "a" * 32
    controls = pl.DataFrame({"logical_commit_id": [complete_id], "state": ["complete"]})
    physical = pl.DataFrame(
        {
            "step_run_id": ["a" * 32] * 6,
            "status": [
                "running",
                "succeeded",
                "partial",
                "succeeded",
                "cancelled",
                "succeeded",
            ],
            "logical_commit_id": [
                None,
                None,
                None,
                "step_result:unknown",
                None,
                complete_id,
            ],
        }
    )
    assert filter_committed_rows(physical, TablePath.STEPS.value, controls)[
        "status"
    ].to_list() == ["running", "cancelled", "succeeded"]
    with pytest.raises(StoreIntegrityError):
        audit_table_owners(physical, TablePath.STEPS.value, controls)


@dataclass(frozen=True)
class _SmallTable:
    table_path: str
    natural_key: tuple[str, ...]
    row_keys: tuple[tuple[Any, ...], ...]
    row_count: int
    table_plan_key: str


@dataclass(frozen=True)
class _SmallPlan:
    effect: _SmallTable
    logical_commit_id: str = "retained_result:" + "a" * 32
    commit_kind: str = "retained_result"
    step_run_id: str = "b" * 32
    recovery_batch_id: str | None = None
    step_number: int = 0
    plan_digest: str = "c" * 32

    def table(self, table_path: str) -> TableEffect | None:
        return self.effect if table_path == self.effect.table_path else None

    def expected_origin(self, table_path: str, key: tuple[Any, ...]) -> int:
        return 0


def _write_artifact_index_snapshot(
    tmp_path: Path, frame: pl.DataFrame, *, name: str
) -> DeltaSnapshot:
    table_path = TablePath.ARTIFACT_INDEX.value
    delta_dir = str(tmp_path / name)
    frame.write_delta(
        delta_dir, delta_write_options={"configuration": TABLE_CONFIGURATION}
    )
    return DeltaSnapshot(
        delta_dir,
        get_physical_schema_for_path(table_path),
        fs=LocalFileSystem(),
    )


def test_verify_snapshot_effect_uses_in_memory_fast_path_for_small_clean_effects(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    table_path = TablePath.ARTIFACT_INDEX.value
    rows = pl.DataFrame(
        {
            "artifact_id": ["a" * 32],
            "artifact_type": ["metric"],
            "origin_step_number": [0],
            "metadata": ["{}"],
        },
        schema=ARTIFACT_INDEX_SCHEMA,
    )
    owner = "retained_result:" + "a" * 32
    plan = _SmallPlan(
        _SmallTable(
            table_path=table_path,
            natural_key=("artifact_id",),
            row_keys=(("a" * 32,),),
            row_count=1,
            table_plan_key=canonical_table_plan_key(owner, table_path, rows),
        )
    )
    controls = planned_control(plan)
    snapshot = _write_artifact_index_snapshot(
        tmp_path,
        rows.with_columns(pl.lit(owner).alias("logical_commit_id")),
        name="small_clean",
    )

    monkeypatch.setattr(
        committed_scan,
        "DiskTable",
        lambda *_args, **_kwargs: pytest.fail("DiskTable should not be used"),
    )
    verify_snapshot_effect(plan, table_path, snapshot, controls)

    tampered = _write_artifact_index_snapshot(
        tmp_path,
        rows.with_columns(
            pl.lit('{"tampered":true}').alias("metadata"),
            pl.lit(owner).alias("logical_commit_id"),
        ),
        name="small_tampered",
    )
    with pytest.raises(StoreIntegrityError, match="conflicting"):
        verify_snapshot_effect(plan, table_path, tampered, controls)


def test_verify_snapshot_effect_falls_back_to_disk_table_when_byte_ceiling_exceeded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    table_path = TablePath.ARTIFACT_INDEX.value
    large_metadata = "x" * (committed_scan._SMALL_EFFECT_MAX_BYTES + 1024)
    rows = pl.DataFrame(
        {
            "artifact_id": ["a" * 32],
            "artifact_type": ["metric"],
            "origin_step_number": [0],
            "metadata": [large_metadata],
        },
        schema=ARTIFACT_INDEX_SCHEMA,
    )
    owner = "retained_result:" + "a" * 32
    plan = _SmallPlan(
        _SmallTable(
            table_path=table_path,
            natural_key=("artifact_id",),
            row_keys=(("a" * 32,),),
            row_count=1,
            table_plan_key=canonical_table_plan_key(owner, table_path, rows),
        )
    )
    controls = planned_control(plan)
    snapshot = _write_artifact_index_snapshot(
        tmp_path,
        rows.with_columns(pl.lit(owner).alias("logical_commit_id")),
        name="large_single_row",
    )

    real_disk_table = committed_scan.DiskTable
    disk_table_calls = 0

    def tracking_disk_table(*args: Any, **kwargs: Any) -> Any:
        nonlocal disk_table_calls
        disk_table_calls += 1
        return real_disk_table(*args, **kwargs)

    monkeypatch.setattr(committed_scan, "DiskTable", tracking_disk_table)
    verify_snapshot_effect(plan, table_path, snapshot, controls)
    assert disk_table_calls == 1


def test_verify_snapshot_effect_uses_disk_table_when_foreign_rows_present(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    table_path = TablePath.ARTIFACT_INDEX.value
    rows = pl.DataFrame(
        {
            "artifact_id": ["a" * 32],
            "artifact_type": ["metric"],
            "origin_step_number": [0],
            "metadata": ["{}"],
        },
        schema=ARTIFACT_INDEX_SCHEMA,
    )
    owner = "retained_result:" + "a" * 32
    foreign_owner = "retained_result:" + "f" * 32
    plan = _SmallPlan(
        _SmallTable(
            table_path=table_path,
            natural_key=("artifact_id",),
            row_keys=(("a" * 32,),),
            row_count=1,
            table_plan_key=canonical_table_plan_key(owner, table_path, rows),
        )
    )
    controls = pl.concat(
        [
            planned_control(plan),
            planned_control(plan).with_columns(
                pl.lit(foreign_owner).alias("logical_commit_id")
            ),
        ]
    )
    physical = pl.concat(
        [
            rows.with_columns(pl.lit(owner).alias("logical_commit_id")),
            rows.with_columns(
                pl.lit('{"conflict":true}').alias("metadata"),
                pl.lit(foreign_owner).alias("logical_commit_id"),
            ),
        ]
    )
    snapshot = _write_artifact_index_snapshot(
        tmp_path, physical, name="foreign_conflict"
    )

    real_disk_table = committed_scan.DiskTable
    disk_table_calls = 0

    def tracking_disk_table(*args: Any, **kwargs: Any) -> Any:
        nonlocal disk_table_calls
        disk_table_calls += 1
        return real_disk_table(*args, **kwargs)

    monkeypatch.setattr(committed_scan, "DiskTable", tracking_disk_table)
    with pytest.raises(StoreIntegrityError, match="conflicting values"):
        verify_snapshot_effect(plan, table_path, snapshot, controls)
    assert disk_table_calls == 1
