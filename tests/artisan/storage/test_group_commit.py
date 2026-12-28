"""Units that commit together keep separate winners, plans and recovery."""

from __future__ import annotations

import itertools
import posixpath
from collections.abc import Callable, Iterable, Sequence
from contextlib import ExitStack
from pathlib import Path
from typing import Any

import polars as pl
import pytest
from deltalake import DeltaTable
from fixtures.candidate_outputs import prepare_scientific
from fixtures.retained_acceptance import admit_prepared_case, stop_controller
from fixtures.retained_results import RetainedCase, retained_case

from artisan.errors import StoreIntegrityError
from artisan.execution.lineage.graph import OccurrenceGraph
from artisan.orchestration.engine.pipeline_recovery import recover_pipeline_results
from artisan.orchestration.engine.retained_step_results import RetainedStepResults
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.assignment import SealedDelivery
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.schemas.provenance.projection import (
    AcceptedOccurrence,
    BoundaryInputAttribution,
)
from artisan.schemas.specs.output_spec import OutputSpec
from artisan.storage.core.assignment_schema import ASSIGNMENT_DECISIONS_PATH
from artisan.storage.core.projection_schemas import PROJECTION_TABLES
from artisan.storage.core.table_schemas import get_natural_key
from artisan.storage.io import retained_commit, table_effect
from artisan.storage.io.admission import admission_directory
from artisan.storage.io.delta_files import DeltaSnapshot
from artisan.storage.io.repair import repair_store
from artisan.storage.io.retained_commit import RetainedCommitter, acceptance_groups
from artisan.storage.io.retained_plan import RetainedCommitPlan, retained_table_paths
from artisan.storage.io.retained_store import create_retained_store, open_retained_store

_WRITTEN_TABLES = [
    "artifacts/file_refs",
    TablePath.ARTIFACT_INDEX.value,
    TablePath.ARTIFACT_LOCATIONS.value,
    *(table.table_path for table in PROJECTION_TABLES),
]


@pytest.fixture
def committer(raw_backend_fs) -> RetainedCommitter:
    fs, storage, root = raw_backend_fs
    return create_retained_store(
        f"{root}/store",
        f"{root}/store/files",
        fs=fs,
        storage_options=storage.delta_storage_options(),
    )


def _reopen(committer: RetainedCommitter) -> RetainedCommitter:
    return open_retained_store(
        committer.delta_root,
        committer.files_root,
        fs=committer.fs,
        storage_options=committer.storage_options,
    )


def _cases(root: Path, *, equal: bool) -> list[RetainedCase]:
    return [
        retained_case(
            root / f"unit-{index}", content=b"equal\n" if equal else b"%d\n" % index
        )
        for index in range(3)
    ]


def _prepare(
    committer: RetainedCommitter, cases: Sequence[RetainedCase]
) -> tuple[SealedDelivery, ...]:
    _, _, receipts = prepare_scientific(committer, cases[0], siblings=cases[1:])
    return receipts


def _rows(committer: RetainedCommitter, table_path: str) -> pl.DataFrame:
    return pl.read_delta(
        f"{committer.delta_root}/{table_path}",
        storage_options=committer.storage_options,
    )


def _assert_accepted_once(
    committer: RetainedCommitter,
    receipts: Sequence[SealedDelivery],
    cases: Sequence[RetainedCase],
) -> None:
    claims = _rows(committer, ASSIGNMENT_DECISIONS_PATH).filter(
        pl.col("action") == "claim"
    )
    assignments = [item.delivery.attempt.assignment.assignment_id for item in receipts]
    assert sorted(claims["assignment_id"]) == sorted(assignments)
    controls = _rows(committer, TablePath.LOGICAL_COMMITS.value)
    assert sorted(controls["logical_commit_id"]) == sorted(
        f"retained_result:{assignment}" for assignment in assignments
    )
    assert set(controls["state"]) == {"complete"}
    for table_path in retained_table_paths():
        rows = _rows(committer, table_path)
        key = list(get_natural_key(table_path))
        assert rows.height == rows.select(key).unique().height, table_path
    for receipt, case in zip(receipts, cases, strict=True):
        assert committer.accepted_projection(receipt) == case.projection


def _repair(committer: RetainedCommitter) -> None:
    report = repair_store(
        delta_root=committer.delta_root,
        files_root=committer.files_root,
        fs=committer.fs,
        storage_options=committer.storage_options,
        apply=True,
        staging_root=f"{committer.delta_root}/staging",
    )
    assert not report.blocking


def _resume(committer: RetainedCommitter) -> None:
    recover_pipeline_results(
        committer,
        pipeline_run_id="synthetic-pipeline",
    )


def _interrupt_at(
    monkeypatch: pytest.MonkeyPatch,
    committer: RetainedCommitter,
    receipts: Sequence[SealedDelivery],
    boundary: str,
    table_path: str | None = None,
) -> None:
    def stop(reached: str, _receipt: object, reached_table: str | None) -> None:
        if (reached, reached_table) == (boundary, table_path):
            raise InterruptedError(boundary)

    with monkeypatch.context() as patch:
        patch.setattr(committer, "_checkpoint", stop)
        with pytest.raises(InterruptedError):
            committer.accept_group(receipts)


@pytest.mark.parametrize("equal", [False, True])
@pytest.mark.parametrize(
    ("boundary", "table_path", "unit_index"),
    [
        ("claimed", None, 0),
        ("plan", None, 0),
        ("plan", None, 2),
        ("carrier", None, 1),
        ("planned", None, 0),
        *(("table", path, 0) for path in _WRITTEN_TABLES),
        ("complete", None, 0),
        ("cleanup", None, 0),
        ("cleanup", None, 2),
    ],
)
def test_killed_group_commit_is_finished_once_per_unit(
    raw_backend_fs,
    committer: RetainedCommitter,
    tmp_path: Path,
    boundary: str,
    table_path: str | None,
    unit_index: int,
    equal: bool,
) -> None:
    _, storage, _ = raw_backend_fs
    cases = _cases(tmp_path, equal=equal)
    receipts = _prepare(committer, cases)
    stop_controller(
        committer, receipts, storage, boundary, table_path, unit_index=unit_index
    )

    for finish in (_repair, _resume) if equal else (_resume, _repair):
        finish(_reopen(committer))
        _assert_accepted_once(_reopen(committer), receipts, cases)
    tracker = RetainedStepTracker(_reopen(committer), "synthetic-pipeline")
    finished = RetainedStepResults(tracker).publish_step_result("a" * 32)
    assert finished.status == StepStatus.SUCCEEDED
    assert finished.succeeded_count == 3


@pytest.mark.parametrize("order", itertools.permutations(range(3)))
@pytest.mark.parametrize(
    "table_path", ["artifacts/file_refs", PROJECTION_TABLES[-1].table_path]
)
def test_equal_content_keeps_one_row_in_any_recovery_order(
    committer: RetainedCommitter,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    table_path: str,
    order: tuple[int, ...],
) -> None:
    cases = _cases(tmp_path, equal=True)
    receipts = _prepare(committer, cases)
    _interrupt_at(monkeypatch, committer, receipts, "table", table_path)

    controller = _reopen(committer)
    for position in order:
        controller.recover(receipts[position].delivery.attempt.assignment)
    _assert_accepted_once(controller, receipts, cases)


def test_first_unit_owns_a_row_that_its_group_shares(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    cases = _cases(tmp_path, equal=True)
    receipts = _prepare(committer, cases)
    plans = committer.accept_group(receipts)

    _assert_accepted_once(committer, receipts, cases)
    assert isinstance(plans[0], RetainedCommitPlan)
    owners = _rows(committer, "artifacts/file_refs")["logical_commit_id"]
    assert set(owners) == {plans[0].logical_commit_id}


def test_group_replaces_rows_that_its_interrupted_units_wrote_separately(
    committer: RetainedCommitter, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    cases = _cases(tmp_path, equal=True)
    receipts = _prepare(committer, cases)
    for receipt in receipts[1:]:
        _interrupt_at(
            monkeypatch,
            _reopen(committer),
            [receipt],
            "table",
            TablePath.ARTIFACT_LOCATIONS.value,
        )
    assert _rows(committer, "artifacts/file_refs").height == 4

    controller = _reopen(committer)
    controller.accept_group(receipts)
    _assert_accepted_once(controller, receipts, cases)


@pytest.mark.parametrize("defect", ["changed file", "cancelled"])
def test_refused_delivery_records_no_winner_and_the_others_commit(
    committer: RetainedCommitter, tmp_path: Path, defect: str
) -> None:
    cases = _cases(tmp_path, equal=True)
    receipts = _prepare(committer, cases)
    refused = receipts[0]
    if defect == "cancelled":
        committer.journal.cancel(
            refused.delivery.attempt, reason="test cancellation", kind="failure"
        )
    else:
        staged = next(Path(refused.seal_uri).parent.glob("*.parquet"))
        staged.write_bytes(staged.read_bytes() + b"changed")

    outcomes = committer.accept_group(receipts)

    assert isinstance(outcomes[0], StoreIntegrityError)
    state = committer.journal.state(refused.delivery.attempt.assignment)
    assert state is not None
    assert state.winner is None
    _assert_accepted_once(committer, receipts[1:], cases[1:])


def _consumer(
    producer: RetainedCase, receipt: SealedDelivery, name: str
) -> RetainedCase:
    """Return a unit that passes on one file which another unit produced."""
    address, artifact = next(
        item
        for item in producer.artifacts.items()
        if item[1].artifact_type == "file_ref"
    )
    graph = OccurrenceGraph(boundary_invocation=name)
    source = graph.add_input("data", artifact)
    attribution = BoundaryInputAttribution(
        boundary=source,
        producer=AcceptedOccurrence(
            delivery_id=receipt.delivery.delivery_id,
            seal_digest=receipt.seal_digest,
            accepted_by=receipt.delivery.attempt.assignment,
            address=address,
        ),
    )
    projection = graph.project(
        {"data": [source]}, {"data": OutputSpec()}, input_attribution=(attribution,)
    )
    return RetainedCase(projection, {source: artifact}, {})


def test_producer_changed_after_the_checks_refuses_only_its_consumers(
    committer: RetainedCommitter, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    table = f"{committer.delta_root}/provenance/retained_occurrences"
    producers, receipts, changed_file = _cases(tmp_path, equal=False)[:2], [], ""
    for index, case in enumerate(producers):
        receipts.append(admit_prepared_case(committer, case, unit_index=index))
        committer.accept(receipts[-1])
        if index == 0:
            (changed_file,) = DeltaTable(
                table, storage_options=committer.storage_options
            ).file_uris()
    consumers = [
        _consumer(producers[source], receipts[source], f"consumer-{index}")
        for index, source in enumerate((0, 1, 0, 1))
    ]
    group = [
        admit_prepared_case(committer, case, unit_index=index)
        for index, case in enumerate(consumers, start=2)
    ]
    check = committer._check_delivery

    def change_producer_after_last_check(
        receipt: SealedDelivery, captures: ExitStack
    ) -> Any:
        checked = check(receipt, captures)
        if receipt == group[-1]:
            with committer.fs.open(changed_file, "rb") as stream:
                rows = pl.read_parquet(stream)
            with committer.fs.open(changed_file, "wb") as stream:
                rows.with_columns(artifact_id=pl.lit("0" * 32)).write_parquet(stream)
        return checked

    monkeypatch.setattr(committer, "_check_delivery", change_producer_after_last_check)
    outcomes = committer.accept_group(group)

    assert [type(item) for item in outcomes] == [
        StoreIntegrityError,
        RetainedCommitPlan,
        StoreIntegrityError,
        RetainedCommitPlan,
    ]
    for receipt, outcome in zip(group, outcomes, strict=True):
        state = committer.journal.state(receipt.delivery.attempt.assignment)
        assert state is not None
        assert (state.winner is None) == isinstance(outcome, StoreIntegrityError)


def _assert_group_completes_no_unit(
    committer: RetainedCommitter, receipts: Sequence[SealedDelivery], match: str
) -> None:
    with pytest.raises(StoreIntegrityError, match=match):
        committer.accept_group(receipts)
    controls = _rows(committer, TablePath.LOGICAL_COMMITS.value)
    assert controls["state"].to_list() == ["planned"] * len(receipts)


def test_carrier_changed_before_completion_completes_no_unit(
    committer: RetainedCommitter, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    receipts = _prepare(committer, _cases(tmp_path, equal=False))

    def change_carrier(boundary: str, receipt: SealedDelivery, _table: object) -> None:
        if (boundary, receipt) == ("planned", receipts[1]):
            plan = retained_commit.read_retained_plan(
                committer.delta_root, receipt.delivery.attempt.assignment, committer.fs
            )
            assert plan is not None
            path = f"{committer.files_root}/{plan.carriers[0].relative_path}"
            with committer.fs.open(path, "wb") as stream:
                stream.write(b"changed")

    monkeypatch.setattr(committer, "_checkpoint", change_carrier)
    _assert_group_completes_no_unit(committer, receipts, "carrier")


def test_wrong_row_in_a_group_effect_completes_no_unit(
    committer: RetainedCommitter, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    receipts = _prepare(committer, _cases(tmp_path, equal=False))
    append = table_effect.append_table_files

    def append_wrong_row(
        snapshot: DeltaSnapshot, frames: Iterable[pl.DataFrame], **options: Any
    ) -> int:
        if "original_name" in snapshot.schema:
            frames = (
                frame.with_columns(original_name=pl.lit("changed")) for frame in frames
            )
        return append(snapshot, frames, **options)

    monkeypatch.setattr(table_effect, "append_table_files", append_wrong_row)
    _assert_group_completes_no_unit(committer, receipts, "conflicting")


def _stop_after(calls: int) -> Callable[[], None]:
    remaining = itertools.repeat(None, calls)

    def check_cancelled() -> None:
        try:
            next(remaining)
        except StopIteration:
            raise InterruptedError from None

    return check_cancelled


def test_group_stopped_before_its_winners_are_recorded_accepts_none(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    receipts = _prepare(committer, _cases(tmp_path, equal=False))
    for calls in range(2 * len(receipts) + 1):
        with pytest.raises(InterruptedError):
            committer.accept_group(receipts, check_cancelled=_stop_after(calls))
        for receipt in receipts:
            state = committer.journal.state(receipt.delivery.attempt.assignment)
            assert state is not None
            assert state.winner is None


@pytest.mark.parametrize("equal", [False, True])
def test_group_stopped_anywhere_later_is_finished_by_repeating_it(
    committer: RetainedCommitter, tmp_path: Path, equal: bool
) -> None:
    cases = _cases(tmp_path, equal=equal)
    receipts = _prepare(committer, cases)
    stops = 0
    for calls in itertools.count(2 * len(receipts) + 1):
        try:
            committer.accept_group(receipts, check_cancelled=_stop_after(calls))
        except InterruptedError:
            stops += 1
        else:
            break
    assert stops > len(receipts) + len(_WRITTEN_TABLES)
    _assert_accepted_once(committer, receipts, cases)


def _groups(
    committer: RetainedCommitter, receipts: Sequence[SealedDelivery]
) -> list[tuple[SealedDelivery, ...]]:
    return list(
        acceptance_groups(receipts, delta_root=committer.delta_root, fs=committer.fs)
    )


def test_groups_follow_unit_order_and_both_limits(
    committer: RetainedCommitter, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    receipts = _prepare(committer, _cases(tmp_path, equal=True))
    assert _groups(committer, tuple(reversed(receipts))) == [receipts]

    monkeypatch.setattr(retained_commit, "GROUP_UNITS", 2)
    assert _groups(committer, receipts) == [receipts[:2], receipts[2:]]

    monkeypatch.setattr(retained_commit, "GROUP_BYTES", 1)
    assert _groups(committer, receipts) == [(item,) for item in receipts]


def test_group_size_counts_external_files_and_admitted_inputs(
    committer: RetainedCommitter, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    receipts = _prepare(committer, _cases(tmp_path, equal=False))
    first_two = 0
    for receipt in receipts[:2]:
        staged = posixpath.dirname(receipt.seal_uri)
        admitted = admission_directory(committer.delta_root, receipt.delivery.attempt)
        assert committer.fs.glob(f"{staged}/carrier-*.bin")
        assert committer.fs.glob(f"{admitted}/*.parquet")
        first_two += committer.fs.du(staged) + committer.fs.du(admitted)

    monkeypatch.setattr(retained_commit, "GROUP_BYTES", first_two)
    assert _groups(committer, receipts)[0] == receipts[:2]
    monkeypatch.setattr(retained_commit, "GROUP_BYTES", first_two - 1)
    assert _groups(committer, receipts)[0] == receipts[:1]
