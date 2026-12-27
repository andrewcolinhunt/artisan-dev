"""Retained history shares existing lifecycle rules and one fresh metadata proof."""

from __future__ import annotations

import json
import shutil
from collections import Counter
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from deltalake import DeltaTable
from fixtures.candidate_outputs import external_case, prepare_scientific
from fixtures.curator_cache import STAMPS, DynamicCurator, stage_observed
from fixtures.retained_acceptance import admit_case
from fixtures.retained_curators import admit_curator, stage_curator
from fixtures.retained_inspection import commit_inspection_attempt
from fixtures.retained_results import retained_case

from artisan.errors import PersistenceIntegrityError, StoreIntegrityError
from artisan.inspection import inspect_evidence
from artisan.operations.curator.merge import Merge
from artisan.orchestration import list_runs
from artisan.orchestration.engine.retained_run_status import (
    list_retained_runs,
    resolve_retained_step_number,
    retained_run_status,
)
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.orchestration.run_status import run_status
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.orchestration.step_lifecycle import (
    CancellationAcknowledgement,
    CancellationStatus,
    StepStatus,
)
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.storage.cache.curator_lookup import CuratorCacheHit, lookup_curator
from artisan.storage.core.assignment_schema import ASSIGNMENT_DECISIONS_PATH
from artisan.storage.core.curator_reader import CuratorReader
from artisan.storage.core.projection_schemas import PROJECTION_TABLES
from artisan.storage.core.retained_reader import RetainedReader
from artisan.storage.io.delta_files import DeltaSnapshot, append_table_files
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_read import RetainedControlProof, RetainedReadSnapshot
from artisan.storage.io.retained_store import (
    create_retained_store,
    open_configured_store,
)
from artisan.utils.path import uri_join


@pytest.fixture
def committer(tmp_path: Path) -> RetainedCommitter:
    return create_retained_store(
        str(tmp_path / "store"),
        str(tmp_path / "files"),
        fs=StorageConfig().filesystem(),
    )


def _pending(
    tracker: RetainedStepTracker, owner: str, *, number: int = 1
) -> StepStartRecord:
    record = StepStartRecord(
        step_run_id=owner * 32,
        step_number=number,
        step_name=f"step-{owner}",
        operation_class="synthetic.Operation",
        params_json="{}",
        input_refs_json="{}",
        compute_backend="local",
        compute_options_json="{}",
        output_roles_json="[]",
        output_types_json="{}",
    )
    tracker.create_attempt(record)
    return record


def test_empty_history_preserves_existing_columns_and_dtypes(
    committer: RetainedCommitter,
) -> None:
    history = list_retained_runs(committer)
    assert history.is_empty()
    assert history.schema == {
        "pipeline_run_id": pl.String,
        "run_name": pl.String,
        "step_count": pl.UInt32,
        "last_status": pl.String,
        "started_at": pl.Datetime("us", "UTC"),
        "ended_at": pl.Datetime("us", "UTC"),
    }


@pytest.mark.parametrize("capability", ["list_runs", "get_run_status"])
def test_public_run_history_opens_only_proof_tables(
    committer: RetainedCommitter, monkeypatch: pytest.MonkeyPatch, capability: str
) -> None:
    tracker = RetainedStepTracker(committer, "run")
    attempt = _pending(tracker, "a")
    tracker.transition(attempt.step_run_id, StepStatus.PENDING, StepStatus.RUNNING)
    opened: Counter[str] = Counter()
    init = DeltaSnapshot.__init__

    def track(self: DeltaSnapshot, path: str, *args: Any, **kwargs: Any) -> None:
        opened[Path(path).relative_to(committer.delta_root).as_posix()] += 1
        init(self, path, *args, **kwargs)

    monkeypatch.setattr(DeltaSnapshot, "__init__", track)
    arguments = {"pipeline_run_id": "run"} if capability == "get_run_status" else {}
    result = inspect_evidence(capability, arguments, delta_root=committer.delta_root)
    payload = result.model_dump()
    row = payload["items"][0] if capability == "list_runs" else payload
    assert row["last_status"] == "running"
    assert set(opened) == {
        ASSIGNMENT_DECISIONS_PATH,
        TablePath.LOGICAL_COMMITS.value,
        TablePath.STEPS.value,
    }
    assert opened[TablePath.LOGICAL_COMMITS.value] == opened[TablePath.STEPS.value] == 1


@pytest.mark.parametrize("malformed", [False, True])
def test_history_and_full_open_validate_their_required_tables(
    committer: RetainedCommitter, malformed: bool
) -> None:
    root = committer.delta_root
    path = Path(root, TablePath.ARTIFACT_INDEX.value)
    shutil.rmtree(path)
    if malformed:
        pl.DataFrame(schema={"wrong": pl.String}).write_delta(path)

    assert list_runs(root).is_empty()
    assert run_status(root, "unknown").steps == []
    with pytest.raises(StoreIntegrityError, match=path.name):
        open_configured_store(root)
    assert path.exists() == malformed


@pytest.mark.parametrize(
    "table",
    [TablePath.STEPS.value, TablePath.LOGICAL_COMMITS.value, ASSIGNMENT_DECISIONS_PATH],
)
@pytest.mark.parametrize("malformed", [False, True])
def test_public_run_history_rejects_missing_or_malformed_proof_tables(
    committer: RetainedCommitter, table: str, malformed: bool
) -> None:
    root = committer.delta_root
    path = Path(root, table)
    shutil.rmtree(path)
    if malformed:
        pl.DataFrame(schema={"wrong": pl.String}).write_delta(path)

    message = "unexpected schema" if malformed else "required Delta table"
    with pytest.raises(StoreIntegrityError, match=message):
        inspect_evidence("list_runs", {}, delta_root=root)
    with pytest.raises(StoreIntegrityError, match=message):
        inspect_evidence("get_run_status", {"pipeline_run_id": "run"}, delta_root=root)
    assert path.exists() == malformed


def test_run_status_requires_index_for_selected_output_counts(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    results, admission, receipts = prepare_scientific(
        committer, retained_case(tmp_path, kind="alias")
    )
    committer.accept(receipts[0])
    results.publish_step_result(admission.step_run_id)
    root = committer.delta_root
    path = Path(root, TablePath.ARTIFACT_INDEX.value)
    shutil.rmtree(path)

    assert list_runs(root)["last_status"].to_list() == ["succeeded"]
    with pytest.raises(StoreIntegrityError, match="required Delta table"):
        run_status(root, "synthetic-pipeline")


def test_run_history_rejects_missing_active_control_file(
    committer: RetainedCommitter,
) -> None:
    root = committer.delta_root
    commit_inspection_attempt(root, committer=committer)
    controls = committer._snapshot(TablePath.LOGICAL_COMMITS.value)
    committer.fs.rm(controls.delta.file_uris()[0])

    with pytest.raises(StoreIntegrityError, match="required Delta table"):
        inspect_evidence("list_runs", {}, delta_root=root)


@pytest.mark.parametrize(
    "required",
    [TablePath.CACHE_REUSE, TablePath.ARTIFACT_INDEX, TablePath.EXECUTION_EDGES],
)
def test_dynamic_history_requires_only_its_summary_tables(
    committer: RetainedCommitter, required: TablePath
) -> None:
    operation = DynamicCurator(params=DynamicCurator.Params(empty=True))
    curator, admission, reference = admit_curator(
        committer, operation, {}, step_run_id="a" * 32, **STAMPS
    )
    staged, terminal, _ = stage_observed(curator, admission, operation)
    curator.finish(reference, staged.execution_run_id, terminal)
    root = Path(committer.delta_root)
    unrelated = root / "artifacts/metrics"
    shutil.rmtree(unrelated)
    pl.DataFrame(schema={"wrong": pl.String}).write_delta(unrelated)

    assert list_runs(str(root))["last_status"].to_list() == ["succeeded"]
    assert (
        run_status(str(root), "synthetic-pipeline").last_status == StepStatus.SUCCEEDED
    )

    shutil.rmtree(root / required.value)
    with pytest.raises(StoreIntegrityError, match="required Delta table"):
        list_runs(str(root))
    with pytest.raises(StoreIntegrityError, match="required Delta table"):
        run_status(str(root), "synthetic-pipeline")


def test_history_validates_curator_projection_at_its_admitted_version(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    _, receipt = admit_case(committer, tmp_path, kind="alias")
    committer.accept(receipt)
    source = RetainedReader(committer).read(receipt).output("data")[0]
    operation = Merge()
    curator, admission, reference = admit_curator(
        committer, operation, {"first": (source,)}, step_run_id="b" * 32
    )
    staged, terminal = stage_curator(curator, admission, operation)
    curator.finish(reference, staged.execution_run_id, terminal)
    path = PROJECTION_TABLES[0].table_path
    admitted = admission.view.table(path)
    assert admitted is not None
    table = DeltaTable(str(Path(committer.delta_root, path)))
    assert table.version() == admitted.version
    table.alter.set_table_properties(
        {"delta.deletedFileRetentionDuration": "interval 1 week"}
    )
    assert table.version() > admitted.version
    assert list_runs(committer.delta_root)["last_status"].to_list() == ["succeeded"]

    log = Path(committer.delta_root, path, "_delta_log")
    new_actions = (log / f"{table.version():020d}.json").read_text().splitlines()
    metadata = next(line for line in new_actions if "metaData" in json.loads(line))
    admitted_log = log / f"{admitted.version:020d}.json"
    admitted_log.write_text(
        "\n".join([*admitted_log.read_text().splitlines(), metadata, ""])
    )
    with pytest.raises(StoreIntegrityError, match="Unsupported Delta protocol"):
        list_runs(committer.delta_root)
    with pytest.raises(StoreIntegrityError, match="Unsupported Delta protocol"):
        run_status(committer.delta_root, "synthetic-pipeline")


def test_history_keeps_latest_positions_start_times_and_unknown_ownership(
    committer: RetainedCommitter,
) -> None:
    first = RetainedStepTracker(committer, "first")
    initial = _pending(first, "a")
    started = first.current_state(initial.step_run_id).timestamp
    first.skip_pending(initial.step_run_id)
    replacement = _pending(first, "b")
    first.transition(replacement.step_run_id, StepStatus.PENDING, StepStatus.RUNNING)
    for status in (CancellationStatus.REQUESTED, CancellationStatus.UNKNOWN):
        first.record_cancellation(
            replacement.step_run_id,
            StepStatus.RUNNING,
            CancellationAcknowledgement(status),
        )
    second = RetainedStepTracker(committer, "second")
    later = _pending(second, "c")
    second.skip_pending(later.step_run_id)
    history = list_retained_runs(committer)
    assert history["pipeline_run_id"].to_list() == ["second", "first"]
    assert history["step_count"].to_list() == [1, 1]
    assert history["last_status"].to_list() == ["skipped", "running"]
    assert history["started_at"][1] == started
    assert history["ended_at"][1] is None
    assert history["ended_at"][0] == second.current_state(later.step_run_id).timestamp
    assert first.current_state(replacement.step_run_id).cancellation_status == (
        CancellationStatus.UNKNOWN
    )


def test_equal_timestamps_preserve_distinct_logical_positions(
    committer: RetainedCommitter,
) -> None:
    tracker = RetainedStepTracker(committer, "run")
    first = _pending(tracker, "a", number=2)
    _pending(tracker, "b", number=1)
    timestamp = tracker.current_state(first.step_run_id).timestamp
    path = uri_join(committer.delta_root, TablePath.STEPS.value)
    pl.read_delta(path).with_columns(pl.lit(timestamp).alias("timestamp")).write_delta(
        path, mode="overwrite"
    )
    history = list_retained_runs(committer)
    assert history["step_count"].to_list() == [2]
    assert history["started_at"][0] == timestamp
    assert history["ended_at"][0] is None
    assert [step.name for step in retained_run_status(committer, "run").steps] == [
        "step-b",
        "step-a",
    ]


def test_completed_history_reads_each_active_steps_file_once(
    committer: RetainedCommitter, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    scientific, admitted, receipts = prepare_scientific(
        committer, external_case(tmp_path)
    )
    plan = committer.accept(receipts[0])
    scientific.publish_step_result(admitted.step_run_id)
    operation = DynamicCurator()
    curator, admission, reference = admit_curator(
        committer, operation, {}, step_run_id="b" * 32, **STAMPS
    )
    staged, terminal, _ = stage_observed(curator, admission, operation)
    curator.finish(reference, staged.execution_run_id, terminal)
    reused, _, reference = admit_curator(
        committer, operation, {}, step_run_id="c" * 32, step_number=9, **STAMPS
    )
    hit = lookup_curator(reference, reader=CuratorReader(committer))
    assert isinstance(hit, CuratorCacheHit)
    reused.reuse(hit)

    fs = committer.fs
    active = {
        fs._strip_protocol(path)
        for path in committer._snapshot(TablePath.STEPS.value).delta.file_uris()
    }
    assert len(active) > 1
    opened: Counter[str] = Counter()
    fs_type = type(fs)
    open_file = fs_type.open

    def track(self: Any, path: str, *args: Any, **kwargs: Any) -> Any:
        normalized = self._strip_protocol(path)
        if normalized in active:
            opened[normalized] += 1
        return open_file(self, path, *args, **kwargs)

    monkeypatch.setattr(fs_type, "open", track)
    expected = list_runs(committer.delta_root)
    assert opened == Counter(dict.fromkeys(active, 1))
    assert expected["step_count"].to_list() == [3]
    assert expected["last_status"].to_list() == ["succeeded"]
    assert expected["ended_at"][0] is not None
    committer.fs.rm(uri_join(committer.files_root, plan.carriers[0].relative_path))
    opened.clear()
    assert list_runs(committer.delta_root).equals(expected)
    assert opened == Counter(dict.fromkeys(active, 1))


@pytest.mark.parametrize(
    ("changed", "message"),
    [
        ("missing", "is missing"),
        ("extra", "owns unplanned"),
        ("duplicate", "Duplicate natural key"),
        ("foreign", "belongs to another commit"),
        ("unowned", "contains unowned rows"),
    ],
)
def test_history_checks_terminal_membership_across_all_physical_rows(
    committer: RetainedCommitter, changed: str, message: str
) -> None:
    root = committer.delta_root
    owner, _ = commit_inspection_attempt(root, committer=committer)
    assert list_runs(root)["last_status"].to_list() == ["succeeded"]
    snapshot = committer._snapshot(TablePath.STEPS.value)
    rows = pl.read_delta(snapshot.path)
    if changed == "missing":
        rows.head(0).write_delta(snapshot.path, mode="overwrite")
    else:
        terminal = rows.filter(pl.col("logical_commit_id").is_not_null())
        if changed == "extra":
            terminal = terminal.with_columns(pl.lit("f" * 32).alias("step_run_id"))
        elif changed == "foreign":
            terminal = terminal.with_columns(
                pl.lit(f"step_result:{'f' * 32}").alias("logical_commit_id")
            )
        elif changed == "unowned":
            terminal = terminal.with_columns(
                pl.lit(None, dtype=pl.String).alias("logical_commit_id"),
                pl.lit(99, dtype=pl.Int64).alias("store_sequence"),
            )
        append_table_files(
            snapshot, [terminal], step_number=0, statistics_columns=["step_run_id"]
        )
    with pytest.raises(StoreIntegrityError, match=message):
        list_runs(root)
    with pytest.raises(StoreIntegrityError, match=message):
        RetainedStepTracker(committer, "source-run").current_state(owner)


@pytest.mark.parametrize(
    "acknowledgement", [None, CancellationStatus.CONFIRMED, CancellationStatus.UNKNOWN]
)
def test_curator_without_execution_preserves_verified_terminal_history(
    committer: RetainedCommitter, acknowledgement: CancellationStatus | None
) -> None:
    curator, _, reference = admit_curator(committer, Merge(), {}, step_run_id="a" * 32)
    if acknowledgement is not None:
        for status in (CancellationStatus.REQUESTED, acknowledgement):
            curator.record_cancellation(
                reference.step_run_id, CancellationAcknowledgement(status)
            )
    terminal = curator.finish_without_execution(
        reference, error="worker ended before producing a result"
    )
    assert list_retained_runs(committer)["last_status"].to_list() == [
        terminal.status.value
    ]
    status = retained_run_status(committer, "synthetic-pipeline")
    assert status.steps[0].status == terminal.status
    assert resolve_retained_step_number(committer, "synthetic-pipeline", "merge") == 8

    path = uri_join(committer.delta_root, TablePath.STEPS.value)
    pl.read_delta(path).filter(pl.col("status") != terminal.status.value).write_delta(
        path, mode="overwrite"
    )
    with pytest.raises(StoreIntegrityError):
        list_retained_runs(committer)


@pytest.mark.parametrize("query", ["history", "status", "name"])
def test_each_query_uses_one_global_proof_and_next_call_is_fresh(
    committer: RetainedCommitter,
    monkeypatch: pytest.MonkeyPatch,
    query: str,
) -> None:
    operation = DynamicCurator()
    curator, admission, reference = admit_curator(
        committer, operation, {}, step_run_id="a" * 32, **STAMPS
    )
    staged, terminal, _ = stage_observed(curator, admission, operation)
    curator.finish(reference, staged.execution_run_id, terminal)
    calls = 0
    prove = committer._control_proof

    def counted() -> RetainedControlProof:
        nonlocal calls
        calls += 1
        return prove()

    def inspect() -> object:
        if query == "history":
            return list_retained_runs(committer)
        if query == "status":
            return retained_run_status(committer, "synthetic-pipeline")
        return resolve_retained_step_number(
            committer, "synthetic-pipeline", operation.name
        )

    monkeypatch.setattr(committer, "_control_proof", counted)
    inspect()
    assert calls == 1
    inspect()
    assert calls == 2


@pytest.mark.parametrize("query", ["history", "name"])
def test_captured_lifecycle_does_not_splice_a_new_attempt(
    committer: RetainedCommitter, monkeypatch: pytest.MonkeyPatch, query: str
) -> None:
    tracker = RetainedStepTracker(committer, "run")
    first = _pending(tracker, "a")
    tracker.skip_pending(first.step_run_id)
    snapshot = RetainedReadSnapshot.snapshot
    inserted = False

    def capture_then_submit(
        read: RetainedReadSnapshot, table: str, *, version: int | None = None
    ) -> DeltaSnapshot:
        nonlocal inserted
        physical = snapshot(read, table, version=version)
        if table == TablePath.STEPS.value and not inserted:
            inserted = True
            _pending(tracker, "b")
        return physical

    monkeypatch.setattr(RetainedReadSnapshot, "snapshot", capture_then_submit)
    if query == "history":
        old = list_retained_runs(committer)
        current = list_retained_runs(committer)
        assert old["last_status"].to_list() == ["skipped"]
        assert old["ended_at"][0] is not None
        assert current["last_status"].to_list() == ["pending"]
        assert current["ended_at"][0] is None
    else:
        assert resolve_retained_step_number(committer, "run", "step-a") == 1
        assert resolve_retained_step_number(committer, "run", "step-a") is None
        assert resolve_retained_step_number(committer, "run", "step-b") == 1
    assert inserted


def test_lifecycle_tamper_is_rejected_by_the_next_history_read(
    committer: RetainedCommitter,
) -> None:
    tracker = RetainedStepTracker(committer, "run")
    record = _pending(tracker, "a")
    tracker.skip_pending(record.step_run_id)
    assert list_retained_runs(committer)["last_status"].to_list() == ["skipped"]
    path = uri_join(committer.delta_root, TablePath.STEPS.value)
    pl.read_delta(path).with_columns(
        pl.when(pl.col("status") == "skipped")
        .then(pl.lit("different-owner-name"))
        .otherwise(pl.col("step_name"))
        .alias("step_name")
    ).write_delta(path, mode="overwrite")
    with pytest.raises(PersistenceIntegrityError, match="changed owner"):
        list_retained_runs(committer)


def test_completed_history_verifies_the_captured_steps_version(
    committer: RetainedCommitter, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = committer.delta_root
    commit_inspection_attempt(root, committer=committer)
    snapshot = RetainedReadSnapshot.snapshot
    replaced = False

    def capture_then_replace(
        read: RetainedReadSnapshot, table: str, *, version: int | None = None
    ) -> DeltaSnapshot:
        nonlocal replaced
        physical = snapshot(read, table, version=version)
        if table == TablePath.STEPS.value and not replaced:
            replaced = True
            pl.read_delta(physical.delta).with_columns(
                pl.when(pl.col("logical_commit_id").is_not_null())
                .then(pl.col("timestamp") + pl.duration(days=1))
                .otherwise(pl.col("timestamp"))
                .alias("timestamp")
            ).write_delta(physical.path, mode="overwrite")
        return physical

    monkeypatch.setattr(RetainedReadSnapshot, "snapshot", capture_then_replace)
    assert list_runs(root)["last_status"].to_list() == ["succeeded"]
    assert replaced
    with pytest.raises(StoreIntegrityError, match="has conflicting"):
        list_runs(root)


@pytest.mark.parametrize("kind", ["scientific", "curator"])
@pytest.mark.parametrize("changed", ["timestamp", "counts", "removed"])
def test_completed_terminal_requires_exact_effect_before_history_or_names(
    committer: RetainedCommitter, tmp_path: Path, kind: str, changed: str
) -> None:
    if kind == "scientific":
        results, admitted, receipts = prepare_scientific(
            committer, retained_case(tmp_path, kind="alias")
        )
        committer.accept(receipts[0])
        results.publish_step_result(admitted.step_run_id)
    else:
        operation = DynamicCurator()
        curator, admission, reference = admit_curator(
            committer, operation, {}, step_run_id="a" * 32, **STAMPS
        )
        staged, terminal, _ = stage_observed(curator, admission, operation)
        curator.finish(reference, staged.execution_run_id, terminal)
    assert list_retained_runs(committer)["last_status"].to_list() == ["succeeded"]
    path = uri_join(committer.delta_root, TablePath.STEPS.value)
    rows = pl.read_delta(path)
    if changed == "removed":
        rows = rows.filter(pl.col("status") != "succeeded")
    elif changed == "timestamp":
        rows = rows.with_columns(
            pl.when(pl.col("status") == "succeeded")
            .then(pl.col("timestamp") + pl.duration(days=1))
            .otherwise(pl.col("timestamp"))
            .alias("timestamp")
        )
    else:
        rows = rows.with_columns(
            pl.when(pl.col("status") == "succeeded")
            .then(pl.col(column) + 1)
            .otherwise(pl.col(column))
            .alias(column)
            for column in ("total_count", "succeeded_count")
        )
    rows.write_delta(path, mode="overwrite")
    with pytest.raises(StoreIntegrityError):
        list_retained_runs(committer)
    with pytest.raises(StoreIntegrityError):
        resolve_retained_step_number(committer, "synthetic-pipeline", "irrelevant")


def test_public_inspection_refreshes_retry_membership_and_keeps_protected_origins(
    committer: RetainedCommitter,
    tmp_path: Path,
) -> None:
    from artisan.orchestration.run_status import resolve_step_number
    from artisan.storage.core.artifact_query import query_artifacts

    case = retained_case(tmp_path, kind="alias")
    results, admission, receipts = prepare_scientific(committer, case)
    committer.accept(receipts[0])
    results.publish_step_result(admission.step_run_id)
    root = committer.delta_root
    run_id = "synthetic-pipeline"
    assert list_runs(root)["pipeline_run_id"].to_list() == [run_id]
    assert run_status(root, run_id).last_status == StepStatus.SUCCEEDED
    name = results.tracker.current_state(admission.step_run_id).step_name
    assert resolve_step_number(root, run_id, name) == 7
    selected = query_artifacts(root, pipeline_run_id=run_id)
    assert len(selected) == 1
    assert selected[0].current_step_number == 7
    assert selected[0].origin_step_number == 1
    global_before = query_artifacts(root)
    assert global_before
    assert all(item.current_step_number is None for item in global_before)

    previous = results.tracker.current_state(admission.step_run_id)
    retry = StepStartRecord(
        step_run_id="b" * 32,
        step_number=7,
        step_name=name,
        operation_class=previous.operation_class,
        params_json=previous.params_json,
        input_refs_json=previous.input_refs_json,
        compute_backend=previous.compute_backend,
        compute_options_json=previous.compute_options_json,
        output_roles_json='["data"]',
        output_types_json='{"data": "csv"}',
    )
    results.tracker.create_attempt(retry)
    assert run_status(root, run_id).last_status == StepStatus.PENDING
    assert list_runs(root)["step_count"].to_list() == [1]
    assert query_artifacts(root, pipeline_run_id=run_id) == []
    assert query_artifacts(root) == global_before
    assert query_artifacts(root, pipeline_run_id="unknown") == []
