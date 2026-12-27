"""Safety, tamper-parity, and scaling invariants for incremental proof verification."""

from __future__ import annotations

import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from deltalake import DeltaTable
from fixtures.candidate_outputs import prepare_scientific
from fixtures.retained_acceptance import admit_case, open_committer
from fixtures.retained_curators import admit_curator, stage_curator
from fixtures.retained_inspection import commit_inspection_attempt, inspection_store
from fixtures.retained_readers import Backend, admit_read_case, lookup_step_hit
from fixtures.retained_results import retained_case
from fsspec import AbstractFileSystem
from fsspec.implementations.local import LocalFileSystem

from artisan.errors import StoreIntegrityError
from artisan.operations.curator.merge import Merge
from artisan.schemas.enums import CachePolicy, TablePath
from artisan.schemas.execution.assignment import AssignmentIdentity
from artisan.storage.core.assignment_schema import ASSIGNMENT_DECISIONS_SCHEMA
from artisan.storage.core.projection_schemas import PROJECTION_TABLES
from artisan.storage.core.retained_reader import RetainedReader
from artisan.storage.core.table_schemas import (
    LOGICAL_COMMITS_SCHEMA,
    get_physical_schema_for_path,
)
from artisan.storage.io import delta_files
from artisan.storage.io.admission import admission_directory
from artisan.storage.io.curator_admission import curator_admission_path
from artisan.storage.io.delta_files import (
    _ARROW_SCHEMA_CACHE,
    _ARROW_SCHEMA_MAX,
    _DELTA_METADATA_CACHE,
    _DELTA_METADATA_MAX,
    TABLE_CONFIGURATION,
    DeltaSnapshot,
    _arrow_schema,
    append_table_files,
    create_table,
)
from artisan.storage.io.retained_effects import retained_plan_directory
from artisan.storage.io.retained_plan import retained_plan_digest
from artisan.storage.io.retained_recovery import apply_retained_repair
from artisan.storage.io.retained_repair import inspect_retained_store
from artisan.storage.io.retained_store import create_retained_store
from artisan.storage.io.step_result_plan import step_result_directory
from artisan.utils.hashing import canonical_json_bytes
from artisan.utils.path import uri_join


class _NonLocalProxyFS(AbstractFileSystem):
    """Non-LocalFileSystem wrapper forwarding calls to LocalFileSystem."""

    protocol = "mockremote"

    def __init__(self) -> None:
        super().__init__()
        self._local = LocalFileSystem()

    def _strip_protocol(self, path: str) -> str:  # type: ignore[override]
        return self._local._strip_protocol(path)

    def exists(self, path: str, **kwargs: Any) -> bool:
        return self._local.exists(path, **kwargs)

    def _open(self, path: str, mode: str = "rb", **kwargs: Any) -> Any:
        return self._local._open(path, mode=mode, **kwargs)

    def makedirs(self, path: str, exist_ok: bool = False) -> None:
        self._local.makedirs(path, exist_ok=exist_ok)

    def rm(
        self, path: str, recursive: bool = False, maxdepth: int | None = None
    ) -> None:
        self._local.rm(path, recursive=recursive, maxdepth=maxdepth)

    def ls(self, path: str, detail: bool = True, **kwargs: Any) -> list[Any]:
        return self._local.ls(path, detail=detail, **kwargs)

    def info(self, path: str, **kwargs: Any) -> dict[str, Any]:
        return self._local.info(path, **kwargs)

    def glob(self, path: str, **kwargs: Any) -> list[str]:
        return self._local.glob(path, **kwargs)

    def find(self, path: str, **kwargs: Any) -> list[str]:
        return self._local.find(path, **kwargs)


def test_nonlocal_and_storage_options_bypass_snapshot_and_watermark_caches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    local = LocalFileSystem()
    root = str(tmp_path / "store")
    from artisan.schemas.execution.storage_config import StorageConfig

    committer = open_committer(root, local, StorageConfig(), initialize=True)
    _, receipt = admit_case(committer, tmp_path / "worker", kind="alias")
    committer.accept(receipt)

    proxy_fs = _NonLocalProxyFS()
    remote = open_committer(root, proxy_fs, StorageConfig())
    delta_opens = 0
    orig_delta = delta_files.DeltaTable

    def count_delta(*args: Any, **kwargs: Any) -> Any:
        nonlocal delta_opens
        delta_opens += 1
        return orig_delta(*args, **kwargs)

    monkeypatch.setattr(delta_files, "DeltaTable", count_delta)
    assert remote._control_proof().controls.height == 1
    assert remote._verified_proof is None
    assert remote.journal._verified_journal is None
    first_opens = delta_opens
    assert first_opens > 0
    assert remote._control_proof().controls.height == 1
    assert delta_opens == first_opens * 2

    delta_opens = 0
    table_path = uri_join(root, TablePath.LOGICAL_COMMITS.value)
    DeltaSnapshot(
        table_path,
        LOGICAL_COMMITS_SCHEMA,
        fs=local,
        storage_options={"custom_option": "1"},
    )
    DeltaSnapshot(
        table_path,
        LOGICAL_COMMITS_SCHEMA,
        fs=local,
        storage_options={"custom_option": "1"},
    )
    assert delta_opens == 2


def test_logical_commits_watermark_handles_updates_and_falls_back_on_terminal_remove(
    raw_backend_fs: Backend, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/store", fs, storage, initialize=True)
    cold_calls = 0
    orig_cold = committer._cold_control_proof

    def count_cold(*, use_watermark: bool = True) -> Any:
        nonlocal cold_calls
        cold_calls += 1
        return orig_cold(use_watermark=use_watermark)

    monkeypatch.setattr(committer, "_cold_control_proof", count_cold)
    commit_inspection_attempt(committer.delta_root, number=0, committer=committer)
    assert cold_calls == 1
    commit_inspection_attempt(committer.delta_root, number=1, committer=committer)
    commit_inspection_attempt(committer.delta_root, number=2, committer=committer)
    assert cold_calls == 1

    logical_path = uri_join(committer.delta_root, TablePath.LOGICAL_COMMITS.value)
    controls = pl.read_delta(logical_path, storage_options=committer.storage_options)
    controls.with_columns(
        pl.when(
            pl.col("step_number") if "step_number" in controls.columns else pl.lit(True)
        )
        .then(pl.lit("f" * 32))
        .otherwise(pl.col("plan_digest"))
        .alias("plan_digest")
    ).write_delta(
        logical_path, mode="overwrite", storage_options=committer.storage_options
    )

    with pytest.raises(StoreIntegrityError):
        committer._control_proof()
    assert cold_calls == 2


def test_logical_commits_watermark_rejects_terminal_row_update_and_recreation(
    raw_backend_fs: Backend, monkeypatch: pytest.MonkeyPatch
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/store", fs, storage, initialize=True)
    commit_inspection_attempt(committer.delta_root, number=0, committer=committer)
    commit_inspection_attempt(committer.delta_root, number=1, committer=committer)
    assert committer._verified_proof is not None

    logical_path = uri_join(committer.delta_root, TablePath.LOGICAL_COMMITS.value)
    table = DeltaTable(logical_path, storage_options=committer.storage_options)
    controls_before = committer._controls()
    target_id = controls_before["logical_commit_id"][0]
    # deltalake 1.4.0's update(predicate=None) only updates one DataFusion partition
    # when active files exceed CPU count, and string predicates hit a Utf8/Utf8View
    # mismatch on update-rewritten Parquet files; predicate on completed_at instead.
    metrics = table.update(
        predicate="completed_at IS NOT NULL",
        updates={
            "state": "'planned'",
            "completed_at": "CAST(NULL AS TIMESTAMP)",
            "store_sequence": "NULL",
        },
    )
    assert metrics["num_updated_rows"] == controls_before.height
    cold_calls = 0
    orig_cold = committer._cold_control_proof

    def count_cold(*, use_watermark: bool = True) -> Any:
        nonlocal cold_calls
        cold_calls += 1
        return orig_cold(use_watermark=use_watermark)

    monkeypatch.setattr(committer, "_cold_control_proof", count_cold)
    proof = committer._control_proof()
    assert cold_calls == 1
    assert (
        proof.controls.filter(pl.col("logical_commit_id") == target_id)["state"][0]
        == "planned"
    )
    assert proof.controls["state"].to_list() == ["planned"] * controls_before.height

    # Recreate LOGICAL_COMMITS at version 0 with a different table_id / v0_stat.
    import shutil

    shutil.rmtree(logical_path)
    committer.create_table(TablePath.LOGICAL_COMMITS.value)
    rebuilt = committer._control_proof()
    assert cold_calls == 2
    assert rebuilt.controls.is_empty()


def test_watermark_falls_back_on_checkpoint_gap_and_unsupported_log_action(
    raw_backend_fs: Backend, monkeypatch: pytest.MonkeyPatch
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/store", fs, storage, initialize=True)
    commit_inspection_attempt(committer.delta_root, number=0, committer=committer)
    assert committer._verified_proof is not None

    logical_path = uri_join(committer.delta_root, TablePath.LOGICAL_COMMITS.value)
    table = DeltaTable(logical_path, storage_options=committer.storage_options)
    table.create_checkpoint()

    cold_calls = 0
    orig_cold = committer._cold_control_proof

    def count_cold(*, use_watermark: bool = True) -> Any:
        nonlocal cold_calls
        cold_calls += 1
        return orig_cold(use_watermark=use_watermark)

    monkeypatch.setattr(committer, "_cold_control_proof", count_cold)
    committer._control_proof()
    assert cold_calls == 1

    # Next commit after checkpoint runs incrementally, then injecting a txn action forces fallback.
    commit_inspection_attempt(committer.delta_root, number=1, committer=committer)
    assert cold_calls == 1

    latest_version = DeltaTable(logical_path).version()
    next_log = Path(logical_path) / "_delta_log" / f"{latest_version + 1:020d}.json"
    next_log.write_text(
        json.dumps({"txn": {"appId": "external", "version": 1}}) + "\n",
        encoding="utf-8",
    )
    committer._control_proof()
    assert cold_calls == 2


def test_out_of_band_tamper_rejected_after_twenty_commits(
    raw_backend_fs: Backend, tmp_path: Path
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/store", fs, storage, initialize=True)

    # 1. Commit a retained producer + curator commit that pins PROJECTION_TABLES.
    _, producer_receipt = admit_read_case(
        committer, retained_case(tmp_path / "p", kind="alias"), step_run_id="a" * 32
    )
    committer.accept(producer_receipt)
    produced_artifact = (
        RetainedReader(committer).read(producer_receipt).output("data")[0]
    )

    curator_op = Merge()
    curator_coords, curator_adm, curator_ref = admit_curator(
        committer,
        curator_op,
        {"data": (produced_artifact,)},
        step_run_id="b" * 32,
    )
    staged_cur, terminal_cur = stage_curator(curator_coords, curator_adm, curator_op)
    assert staged_cur.execution_run_id is not None
    curator_coords.finish(curator_ref, staged_cur.execution_run_id, terminal_cur)

    # 2. Commit a scientific step and a WholeStepReuse step.
    step_id_src, _ = commit_inspection_attempt(
        committer.delta_root, number=1, step_run_id="c" * 32, committer=committer
    )
    # Build an explicit WholeStepReuse step via RetainedStepResults.
    sci_case = retained_case(tmp_path / "reuse", kind="alias")
    res_orig, adm_orig, receipts_orig = prepare_scientific(
        committer, sci_case, step_run_id="d" * 32, count=1
    )
    committer.accept(receipts_orig[0])
    res_orig.publish_step_result(adm_orig.step_run_id)
    res_reuse, adm_reuse, _ = prepare_scientific(
        committer, sci_case, step_run_id="e" * 32, count=1
    )
    hit = lookup_step_hit(res_reuse, adm_reuse.step_run_id, CachePolicy.ALL_SUCCEEDED)
    assert hit is not None
    res_reuse.reuse(hit)

    # 3. Pad with 16 more inspection commits (> 20 logical commits total).
    for idx in range(2, 18):
        commit_inspection_attempt(
            committer.delta_root, number=idx + 10, committer=committer
        )
    proof = committer._control_proof()
    assert len(proof.plans) >= 20

    # A. Tamper historical retained plan.json in place without advancing LOGICAL_COMMITS.
    ret_plan_path = Path(
        uri_join(
            retained_plan_directory(
                committer.delta_root, producer_receipt.delivery.attempt.assignment
            ),
            "plan.json",
        )
    )
    ret_orig = ret_plan_path.read_bytes()
    ret_payload = json.loads(ret_orig)
    ret_payload["step_number"] = 999
    ret_payload["plan_digest"] = retained_plan_digest(
        {k: v for k, v in ret_payload.items() if k != "plan_digest"}
    )
    ret_plan_path.write_bytes(canonical_json_bytes(ret_payload))
    with pytest.raises(StoreIntegrityError):
        committer._control_proof()
    ret_plan_path.write_bytes(ret_orig)
    committer._control_proof()

    # B. Conflicting sibling step-results/<id>/plan.json alongside curator-commits/<id>/plan.json.
    conflict_path = Path(
        uri_join(step_result_directory(committer.delta_root, "b" * 32), "plan.json")
    )
    conflict_path.parent.mkdir(parents=True, exist_ok=True)
    src_payload = json.loads(
        Path(
            uri_join(
                step_result_directory(committer.delta_root, step_id_src), "plan.json"
            )
        ).read_bytes()
    )
    conflict_path.write_bytes(canonical_json_bytes(src_payload))
    with pytest.raises(StoreIntegrityError, match="another owner|conflicting"):
        committer._control_proof()
    conflict_path.unlink()
    committer._control_proof()

    # C. Delete historical unit admission.json referenced by WholeStepReuse.
    unit_adm_path = Path(
        uri_join(
            admission_directory(committer.delta_root, adm_reuse.assignments[0].attempt),
            "admission.json",
        )
    )
    unit_adm_orig = unit_adm_path.read_bytes()
    unit_adm_path.unlink()
    with pytest.raises((FileNotFoundError, StoreIntegrityError)):
        committer._control_proof()
    unit_adm_path.write_bytes(unit_adm_orig)
    committer._control_proof()

    # D. Tamper historical curator-admissions/<id>/admission.json.
    cur_adm_path = Path(curator_admission_path(committer.delta_root, "b" * 32))
    cur_adm_orig = cur_adm_path.read_bytes()
    cur_adm_path.write_bytes(b"{not valid json")
    with pytest.raises((ValueError, StoreIntegrityError)):
        committer._control_proof()
    cur_adm_path.write_bytes(cur_adm_orig)
    committer._control_proof()

    # E. Tamper pinned PROJECTION_TABLES Parquet file at historical version.
    pinned_table = PROJECTION_TABLES[0].table_path
    pinned_ver = curator_adm.view.table(pinned_table)
    assert pinned_ver is not None
    snap = DeltaSnapshot(
        uri_join(committer.delta_root, pinned_table),
        get_physical_schema_for_path(pinned_table),
        fs=fs,
        version=pinned_ver.version,
    )
    if snap.files:
        pinned_file = Path(
            uri_join(committer.delta_root, pinned_table, snap.files[0].path)
        )
        pinned_bytes = pinned_file.read_bytes()
        pinned_file.write_bytes(b"corrupted parquet bytes")
        with pytest.raises(StoreIntegrityError):
            committer._control_proof()
        pinned_file.write_bytes(pinned_bytes)
        committer._control_proof()

    # F. Append duplicate delivery_id to ASSIGNMENT_DECISIONS without advancing LOGICAL_COMMITS.
    foreign = producer_receipt.delivery.attempt.model_copy(
        update={"assignment": AssignmentIdentity(step_run_id="f" * 32, unit_index=77)}
    )
    committer.journal.admit(
        foreign, admission_digest=adm_orig.assignments[0].record_digest
    )
    jsnap = committer.journal._snapshot()
    jrows = pl.concat(list(jsnap.iter_frames()))
    row = jrows.filter(
        (pl.col("action") == "claim")
        & (
            pl.col("assignment_id")
            == producer_receipt.delivery.attempt.assignment.assignment_id
        )
    ).row(0, named=True)
    row.update(
        assignment_id=foreign.assignment.assignment_id,
        step_run_id=foreign.assignment.step_run_id,
        unit_index=foreign.assignment.unit_index,
        sequence=0,
    )
    append_table_files(
        jsnap,
        [pl.DataFrame([row], schema=ASSIGNMENT_DECISIONS_SCHEMA)],
        step_number=0,
        statistics_columns=["assignment_id", "sequence"],
    )
    with pytest.raises(StoreIntegrityError, match="another assignment"):
        committer._control_proof()


def test_delta_snapshot_cache_hit_laziness_and_symlink_escape(tmp_path: Path) -> None:
    schema = {"id": pl.String, "origin_step_number": pl.Int64}
    table_dir = tmp_path / "bounded"
    DeltaTable.create(
        str(table_dir),
        _arrow_schema(schema),
        partition_by=["origin_step_number"],
        configuration=TABLE_CONFIGURATION,
    )
    fs = LocalFileSystem()
    s0 = DeltaSnapshot(str(table_dir), schema, fs=fs)
    append_table_files(
        s0,
        [pl.DataFrame({"id": ["x"], "origin_step_number": [7]}, schema=schema)],
        step_number=7,
        statistics_columns=["id"],
    )

    cold = DeltaSnapshot(str(table_dir), schema, fs=fs)
    assert "delta" in cold.__dict__
    hit = DeltaSnapshot(str(table_dir), schema, fs=fs)
    assert "delta" not in hit.__dict__
    assert hit.version == 1
    assert hit.table_id == cold.table_id
    assert "delta" not in hit.__dict__

    # Materialize .delta lazily and mutate via append_table_files without touching cached metadata.
    append_table_files(
        hit,
        [pl.DataFrame({"id": ["y"], "origin_step_number": [7]}, schema=schema)],
        step_number=7,
        statistics_columns=["id"],
    )
    assert "delta" in hit.__dict__
    assert hit.version == 1
    v1_again = DeltaSnapshot(str(table_dir), schema, fs=fs, version=1)
    assert len(v1_again.files) == 1

    # Replace active parquet file in v1 with an external symlink without advancing Delta version.
    active = table_dir / v1_again.files[0].path
    outside = tmp_path / "outside.parquet"
    active.rename(outside)
    active.symlink_to(outside)
    with pytest.raises(StoreIntegrityError, match="escapes"):
        DeltaSnapshot(str(table_dir), schema, fs=fs, version=1)


def test_fresh_plans_ensures_single_plan_open_across_cold_and_warm_proofs(
    raw_backend_fs: Backend, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/store", fs, storage, initialize=True)
    _, receipt = admit_case(committer, tmp_path / "w", kind="alias")
    committer.accept(receipt)

    plan_path = fs._strip_protocol(
        uri_join(
            retained_plan_directory(
                committer.delta_root, receipt.delivery.attempt.assignment
            ),
            "plan.json",
        )
    )
    opens = 0
    fs_type = type(fs)
    orig_open = fs_type.open

    def count_open(self: Any, path: Any, *args: Any, **kwargs: Any) -> Any:
        nonlocal opens
        if self._strip_protocol(str(path)) == plan_path:
            opens += 1
        return orig_open(self, path, *args, **kwargs)

    monkeypatch.setattr(fs_type, "open", count_open)
    reader = RetainedReader(committer)

    # Warm proof: _control_proof skips reading plan.json; verified_plan reads it once.
    opens = 0
    reader.read_many((receipt, receipt))
    assert opens == 1

    # Cold proof: _control_proof reads plan.json once; verified_plan skips re-reading.
    cold_committer = open_committer(committer.delta_root, fs, storage)
    cold_reader = RetainedReader(cold_committer)
    opens = 0
    cold_reader.read_many((receipt, receipt))
    assert opens == 1


def test_inspect_and_repair_bypass_watermarks_on_cached_store(
    raw_backend_fs: Backend, tmp_path: Path
) -> None:
    fs, storage, root = raw_backend_fs
    committer = create_retained_store(
        f"{root}/store",
        f"{root}/store/files",
        fs=fs,
        storage_options=storage.delta_storage_options(),
    )
    _, receipt = admit_case(committer, tmp_path / "w", kind="alias")
    committer.accept(receipt)
    assert committer._verified_proof is not None
    assert committer.journal._verified_journal is not None
    assert committer._table_indices

    # Inject a silent in-memory discrepancy in cached watermark/table-index state: audit must still succeed from disk.
    orig_plans = dict(committer._verified_proof.plans)
    plan = next(iter(orig_plans.values()))
    table_path = plan.tables[0].table_path
    committer._verified_proof.plans.clear()
    table_index = committer._table_indices.get(table_path)
    assert table_index is not None
    saved_owners = dict(table_index._by_owner)
    table_index._by_owner.clear()
    report = inspect_retained_store(
        committer, staging_root=f"{committer.delta_root}/staging"
    )
    assert not report.blocking
    assert [item.classification for item in report.items] == ["complete"]
    committer._verified_proof.plans.update(orig_plans)
    table_index._by_owner.update(saved_owners)

    # Corrupt an active data/projection parquet file on disk without advancing Delta version: warm read catches StatStamp change.
    t_snap = committer._snapshot(table_path)
    t_file = Path(uri_join(t_snap.path, t_snap.files[0].path))
    t_saved = t_file.read_bytes()
    t_file.write_bytes(b"corrupt table parquet")
    with pytest.raises((OSError, StoreIntegrityError, ValueError)):
        RetainedReader(committer).read(receipt)
    t_file.write_bytes(t_saved)

    # Corrupt an assignment parquet file when watermark caches were warm.
    jsnap = committer.journal._snapshot()
    jfile = Path(uri_join(jsnap.path, jsnap.files[0].path))
    saved = jfile.read_bytes()
    jfile.write_bytes(b"corrupt parquet")

    blocked = inspect_retained_store(
        committer, staging_root=f"{committer.delta_root}/staging"
    )
    assert blocked.blocking
    repaired = apply_retained_repair(
        committer, staging_root=f"{committer.delta_root}/staging"
    )
    assert repaired.blocking
    jfile.write_bytes(saved)


def test_delta_caches_remain_bounded_and_thread_safe(tmp_path: Path) -> None:
    schema = {"id": pl.String}
    fs = LocalFileSystem()
    table_dir = tmp_path / "concurrent"
    create_table(str(table_dir), schema, fs=fs)

    def open_snap(_: int) -> tuple[int, str]:
        snap = DeltaSnapshot(str(table_dir), schema, fs=fs)
        return snap.version, snap.table_id

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(open_snap, range(32)))
    assert len(set(results)) == 1
    assert len(_ARROW_SCHEMA_CACHE) <= _ARROW_SCHEMA_MAX
    assert len(_DELTA_METADATA_CACHE) <= _DELTA_METADATA_MAX


def test_incremental_commit_scaling_stays_flat(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    committer = inspection_store(tmp_path / "delta")
    delta_opens = 0
    collects = 0
    orig_delta = delta_files.DeltaTable
    from artisan.storage.io import logical_control

    orig_lc_delta = logical_control.DeltaTable
    orig_collect = pl.LazyFrame.collect

    def count_delta(*args: Any, **kwargs: Any) -> Any:
        nonlocal delta_opens
        delta_opens += 1
        return orig_delta(*args, **kwargs)

    def count_lc_delta(*args: Any, **kwargs: Any) -> Any:
        nonlocal delta_opens
        delta_opens += 1
        return orig_lc_delta(*args, **kwargs)

    def count_collect(self: pl.LazyFrame, *args: Any, **kwargs: Any) -> pl.DataFrame:
        nonlocal collects
        collects += 1
        return orig_collect(self, *args, **kwargs)

    monkeypatch.setattr(delta_files, "DeltaTable", count_delta)
    monkeypatch.setattr(logical_control, "DeltaTable", count_lc_delta)
    monkeypatch.setattr(pl.LazyFrame, "collect", count_collect)

    counts: list[tuple[int, int]] = []
    for idx in range(10):
        delta_opens = 0
        collects = 0
        commit_inspection_attempt(committer.delta_root, number=idx, committer=committer)
        counts.append((delta_opens, collects))

    # Commit 2..9 must stay constant O(1) in DeltaTable opens and collect() calls.
    assert counts[9][0] == counts[1][0]
    assert counts[9][1] <= counts[1][1] + 5
