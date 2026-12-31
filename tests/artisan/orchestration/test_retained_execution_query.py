"""Current execution inspection preserves exact sources without payload reads."""

from __future__ import annotations

from pathlib import Path
from uuid import uuid4

import pytest
from fixtures.candidate_outputs import (
    external_case,
    lookup_prepared_step_hit,
    prepare_scientific,
    publish_prepared_step,
    reuse_prepared_step,
)
from fixtures.curator_steps import DynamicCurator, run_curator
from fixtures.retained_acceptance import commit_receipt
from fixtures.retained_readers import Backend
from fixtures.retained_results import retained_case
from fsspec.implementations.local import LocalFileSystem

from artisan.errors import ArtifactIntegrityError, StoreIntegrityError
from artisan.orchestration.engine import retained_execution_query as query
from artisan.orchestration.engine.retained_step_results import StepUnitFailure
from artisan.schemas.enums import CachePolicy, FailurePolicy, TablePath
from artisan.schemas.execution.assignment import DeliveryIdentity
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.execution.store_snapshot import StoreSnapshot
from artisan.schemas.orchestration.step_lifecycle import (
    CancellationAcknowledgement,
    CancellationStatus,
    StepStatus,
)
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.storage.core.artifact_store import ArtifactStore
from artisan.storage.core.execution_source import UnitExecutionSource
from artisan.storage.core.retained_reader import RetainedReader
from artisan.storage.io.retained_commit import RetainedCommitter, ReusedUnitCommit
from artisan.storage.io.retained_store import create_retained_store


@pytest.fixture
def backend_fs(tmp_path: Path) -> Backend:
    return LocalFileSystem(), StorageConfig(), str(tmp_path)


@pytest.fixture
def committer(backend_fs: Backend) -> RetainedCommitter:
    fs, storage, root = backend_fs
    return create_retained_store(
        f"{root}/store",
        f"{root}/files",
        fs=fs,
        storage_options=storage.delta_storage_options(),
    )


def _query(committer: RetainedCommitter) -> tuple[query.ExecutionMembership, ...]:
    return query.read_retained_execution_membership(
        committer, pipeline_run_id="synthetic-pipeline"
    )


def test_ordered_repeated_unit_reuse_resolves_each_original_once_per_call(
    committer: RetainedCommitter, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    case = retained_case(tmp_path, kind="alias")
    original, prepared, receipts = prepare_scientific(committer, case, count=2)
    for receipt in receipts:
        commit_receipt(committer, receipt)
    publish_prepared_step(original, prepared)
    current, admitted, _ = prepare_scientific(
        committer, case, step_run_id="b" * 32, count=3
    )
    selected = (receipts[1], receipts[0], receipts[1])
    committer.commit_reused_batch(
        [
            ReusedUnitCommit(
                unit_id=uuid4().hex,
                pipeline_run_id=admitted.pipeline_run_id,
                step_run_id=admitted.step_run_id,
                step_number=admitted.step_number,
                unit_index=idx,
                match_key=ref.attempt.match_key,
                recipe_digest=ref.attempt.recipe_digest,
                software_digest=ref.attempt.software_digest,
                software_cacheable=ref.attempt.software_cacheable,
                source_unit_id=receipt.delivery.delivery_id,
                target_boundary=unit.boundary,
                assignment_id=ref.attempt.assignment.assignment_id,
                input_roles=tuple(g.role for g in unit.boundary.boundary_inputs),
                output_roles=tuple(item.role for item in admitted.recipe.outputs),
            )
            for idx, (ref, unit, receipt) in enumerate(
                zip(admitted.assignments, admitted.units, selected, strict=True)
            )
        ]
    )
    publish_prepared_step(current, admitted)
    calls: list[str] = []
    resolve = query.read_execution_source

    def counted(store: RetainedCommitter, identity: str) -> UnitExecutionSource | None:
        calls.append(identity)
        return resolve(store, identity)

    monkeypatch.setattr(query, "read_execution_source", counted)
    members = _query(committer)
    assert [item.unit_index for item in members] == [0, 1, 2]
    assert all(
        item.cache_hit and item.state.step_run_id == admitted.step_run_id
        for item in members
    )
    for member, receipt in zip(members, selected, strict=True):
        assert isinstance(member.source, UnitExecutionSource)
        assert not member.source.is_failed
        assert member.source.unit_id == receipt.delivery.delivery_id
        assert member.source.assignment == receipt.delivery.attempt.assignment
    assert members[0].source is members[2].source
    assert calls == [receipts[1].delivery.delivery_id, receipts[0].delivery.delivery_id]
    assert _query(committer) == members
    assert len(calls) == 4


def test_whole_partial_reuse_keeps_original_failure_and_omits_infrastructure_slot(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    case = retained_case(tmp_path, kind="alias")
    original, prepared, receipts = prepare_scientific(committer, case, count=3)
    commit_receipt(committer, receipts[0])
    failed = DeliveryIdentity.new(prepared.assignments[1].attempt)
    publish_prepared_step(
        original,
        prepared,
        failures={
            1: StepUnitFailure(error="authored failure", failed_delivery=failed),
            2: StepUnitFailure(error="worker never produced a closed delivery"),
        },
    )
    direct = _query(committer)
    assert len(direct) == 2
    assert [item.unit_index for item in direct] == [0, 1]
    assert not any(item.cache_hit for item in direct)
    current, admitted, _ = prepare_scientific(
        committer, case, step_run_id="b" * 32, count=3
    )
    hit = lookup_prepared_step_hit(current, admitted, CachePolicy.STEP_COMPLETED)
    assert hit is not None
    reuse_prepared_step(current, admitted, hit)
    reused = _query(committer)
    assert [item.source for item in reused] == [item.source for item in direct]
    assert all(
        item.cache_hit and item.state.status == StepStatus.PARTIAL for item in reused
    )
    assert all(item.state.step_run_id == admitted.step_run_id for item in reused)
    failure = reused[1].source
    assert isinstance(failure, UnitExecutionSource)
    assert failure.is_failed
    assert failure.unit_id == failed.delivery_id
    assert failure.error == "authored failure"
    assert failure.step_run_id == prepared.step_run_id


@pytest.mark.parametrize("empty", [False, True])
def test_curator_reuse_keeps_original_execution_even_without_exports(
    committer: RetainedCommitter, empty: bool
) -> None:
    params = {"empty": empty}
    original = run_curator(committer, DynamicCurator, params=params)
    run_curator(
        committer, DynamicCurator, params=params, step_number=9, skip_cache=False
    )
    members = _query(committer)
    assert [member.state.step_number for member in members] == [8, 9]
    assert [member.cache_hit for member in members] == [False, True]
    assert members[0].source is members[1].source
    source = members[1].source
    assert isinstance(source, UnitExecutionSource)
    assert not source.is_failed
    assert source.step_run_id == original.step_run_id


def test_failed_curator_remains_an_execution(committer: RetainedCommitter) -> None:
    failed = run_curator(committer, DynamicCurator, params={"fail": True})
    (member,) = _query(committer)
    assert member.state.status == StepStatus.FAILED
    assert not member.cache_hit
    assert isinstance(member.source, UnitExecutionSource)
    assert member.source.is_failed
    assert member.source.unit_id == failed.execution_run_id


@pytest.mark.parametrize(
    "latest", ["pending", "running", "unknown", "skipped", "failed", "cancelled"]
)
def test_latest_attempt_masks_earlier_execution_without_inventing_work(
    committer: RetainedCommitter, tmp_path: Path, latest: str
) -> None:
    case = retained_case(tmp_path, kind="alias")
    original, prepared, receipts = prepare_scientific(committer, case)
    commit_receipt(committer, receipts[0])
    publish_prepared_step(original, prepared)
    current, admitted, _ = prepare_scientific(
        committer,
        case,
        step_run_id="b" * 32,
        count=0 if latest == "skipped" else 1,
        admit=latest not in {"pending", "cancelled", "skipped"},
    )
    if latest == "skipped":
        current.tracker.skip_pending(admitted.step_run_id)
    elif latest == "failed":
        publish_prepared_step(
            current, admitted, failures={0: StepUnitFailure(error="startup failed")}
        )
    elif latest in {"cancelled", "unknown"}:
        expected = StepStatus.PENDING if latest == "cancelled" else StepStatus.RUNNING
        status = (
            CancellationStatus.CONFIRMED
            if latest == "cancelled"
            else CancellationStatus.UNKNOWN
        )
        for acknowledgement in (CancellationStatus.REQUESTED, status):
            current.tracker.record_cancellation(
                admitted.step_run_id,
                CancellationAcknowledgement(acknowledgement),
            )
        if latest == "cancelled":
            current.tracker.transition(
                admitted.step_run_id,
                expected,
                StepStatus.CANCELLED,
                result=StepResult(
                    step_run_id=admitted.step_run_id,
                    step_number=7,
                    step_name="produce",
                    status=StepStatus.CANCELLED,
                    cancellation_status=status,
                ),
            )
    assert _query(committer) == ()


def test_incomplete_running_step_is_not_exposed_or_recovered(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    results, prepared, receipts = prepare_scientific(
        committer, retained_case(tmp_path, kind="alias")
    )
    commit_receipt(committer, receipts[0])
    assert _query(committer) == ()
    assert (
        results.tracker.current_state(prepared.step_run_id).status == StepStatus.RUNNING
    )


def test_failed_outer_step_still_lists_its_actual_successful_execution(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    results, prepared, receipts = prepare_scientific(
        committer,
        retained_case(tmp_path, kind="alias"),
        count=2,
        failure_policy=FailurePolicy.FAIL_FAST,
    )
    commit_receipt(committer, receipts[0])
    publish_prepared_step(
        results,
        prepared,
        failures={1: StepUnitFailure(error="unowned failure")},
    )
    (member,) = _query(committer)
    assert member.state.status == StepStatus.FAILED
    assert member.unit_index == 0
    assert isinstance(member.source, UnitExecutionSource)
    assert not member.source.is_failed
    assert member.source.unit_id == receipts[0].delivery.delivery_id


def test_metadata_membership_never_reads_carriers_or_optional_diagnostics(
    committer: RetainedCommitter, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    results, prepared, receipts = prepare_scientific(
        committer, external_case(tmp_path / "scratch")
    )
    commit_receipt(committer, receipts[0])
    publish_prepared_step(results, prepared)
    carrier = committer.scan_table(TablePath.ARTIFACT_LOCATIONS).collect()["uri"][0]
    committer.fs.rm(carrier)
    diagnostic = (
        f"{committer.delta_root}/_artisan/diagnostics/replay/"
        f"{receipts[0].delivery.delivery_id}/configuration.json"
    )
    committer.fs.makedirs(diagnostic.rsplit("/", 1)[0], exist_ok=True)
    committer.fs.pipe_file(diagnostic, b"invalid optional diagnostic")

    def forbidden(*args: object, **kwargs: object) -> None:
        pytest.fail("Metadata query attempted payload hydration")

    monkeypatch.setattr(ArtifactStore, "get_artifact", forbidden)
    (member,) = _query(committer)
    assert isinstance(member.source, UnitExecutionSource)
    assert member.source.unit_id == receipts[0].delivery.delivery_id
    accepted = RetainedReader(committer).read_unit(receipts[0].delivery.delivery_id)
    with pytest.raises(
        (ArtifactIntegrityError, FileNotFoundError, StoreIntegrityError)
    ):
        accepted.outputs[0].occurrences[0].artifact.verify_external_content(
            fs=committer.fs
        )


def test_run_scope_and_one_captured_latest_attempt_selection(
    committer: RetainedCommitter, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    results, prepared, receipts = prepare_scientific(
        committer, retained_case(tmp_path, kind="alias")
    )
    commit_receipt(committer, receipts[0])
    publish_prepared_step(results, prepared)
    assert (
        query.read_retained_execution_membership(committer, pipeline_run_id="other")
        == ()
    )
    with pytest.raises(ValueError, match="explicit pipeline"):
        query.read_retained_execution_membership(committer, pipeline_run_id="")
    capture = committer.capture_snapshot
    submitted = False

    def capture_then_submit() -> StoreSnapshot:
        nonlocal submitted
        snapshot = capture()
        if not submitted:
            submitted = True
            results.tracker.create_attempt(
                StepStartRecord(
                    step_run_id="b" * 32,
                    step_number=7,
                    step_name="replacement",
                    operation_class="synthetic.Operation",
                    params_json="{}",
                    input_refs_json="{}",
                    compute_backend="local",
                    compute_options_json="{}",
                    output_roles_json="[]",
                    output_types_json="{}",
                )
            )
        return snapshot

    with monkeypatch.context() as context:
        context.setattr(committer, "capture_snapshot", capture_then_submit)
        (member,) = _query(committer)
    assert submitted
    assert member.state.step_run_id == prepared.step_run_id
    assert _query(committer) == ()


def test_lifecycle_and_sources_share_one_fresh_snapshot(
    committer: RetainedCommitter,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    results, prepared, receipts = prepare_scientific(
        committer, retained_case(tmp_path, kind="alias")
    )
    commit_receipt(committer, receipts[0])
    publish_prepared_step(results, prepared)
    calls = 0
    capture = committer.capture_snapshot

    def counted() -> StoreSnapshot:
        nonlocal calls
        calls += 1
        return capture()

    monkeypatch.setattr(committer, "capture_snapshot", counted)
    assert len(_query(committer)) == 1
    assert calls == 1
    assert len(_query(committer)) == 1
    assert calls == 2
