"""Inspection proves current membership and index metadata without payload reads."""

from __future__ import annotations

from pathlib import Path
from uuid import uuid4

import pytest
from deltalake.exceptions import TableNotFoundError
from fixtures.candidate_outputs import (
    external_case,
    lookup_prepared_step_hit,
    prepare_scientific,
    publish_prepared_step,
    reuse_prepared_step,
)
from fixtures.curator_steps import DynamicCurator, run_curator
from fixtures.retained_acceptance import commit_receipt
from fixtures.retained_results import (
    RetainedCase,
    _derive,
    boundary_artifact,
    retained_case,
)

from artisan.errors import ArtifactIntegrityError, StoreIntegrityError
from artisan.execution.lineage.graph import OccurrenceGraph
from artisan.orchestration.engine.current_outputs import read_current_step_outputs
from artisan.orchestration.engine.retained_artifact_query import (
    query_retained_artifacts,
)
from artisan.orchestration.engine.retained_step_results import StepUnitFailure
from artisan.schemas.artifact.csv import CSVArtifact
from artisan.schemas.artifact.metric import MetricArtifact
from artisan.schemas.enums import CachePolicy, TablePath
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.execution.store_snapshot import StoreSnapshot
from artisan.schemas.orchestration.step_lifecycle import (
    CancellationAcknowledgement,
    CancellationStatus,
    StepStatus,
)
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.specs.output_spec import OutputSpec
from artisan.storage.core.retained_reader import (
    AcceptedArtifact,
    AcceptedResult,
    RetainedReader,
)
from artisan.storage.io.retained_commit import RetainedCommitter, ReusedUnitCommit
from artisan.storage.io.retained_store import create_retained_store
from artisan.utils.path import uri_join


@pytest.fixture
def committer(tmp_path: Path) -> RetainedCommitter:
    return create_retained_store(
        str(tmp_path / "store"),
        str(tmp_path / "files"),
        fs=StorageConfig().filesystem(),
    )


def _query(committer: RetainedCommitter) -> list[tuple[int | None, str, int]]:
    return [
        (item.current_step_number, item.artifact_id, item.origin_step_number)
        for item in query_retained_artifacts(
            committer, pipeline_run_id="synthetic-pipeline"
        )
    ]


def _role(result: AcceptedResult, role: str) -> tuple[AcceptedArtifact, ...]:
    return next(group.occurrences for group in result.outputs if group.role == role)


def test_artifact_query_uses_one_snapshot_per_call(
    committer: RetainedCommitter,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = retained_case(tmp_path, kind="alias")
    results, prepared, receipts = prepare_scientific(committer, case)
    commit_receipt(committer, receipts[0])
    publish_prepared_step(results, prepared)
    capture = committer.capture_snapshot
    calls = 0

    def counted() -> StoreSnapshot:
        nonlocal calls
        calls += 1
        return capture()

    monkeypatch.setattr(committer, "capture_snapshot", counted)
    query_retained_artifacts(committer, pipeline_run_id="synthetic-pipeline")
    assert calls == 1
    query_retained_artifacts(committer, pipeline_run_id="synthetic-pipeline")
    assert calls == 2


def test_inspection_deduplicates_only_current_step_and_preserves_unit_reuse(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    case = retained_case(tmp_path, kind="alias")
    results, prepared, receipts = prepare_scientific(committer, case, count=2)
    for receipt in receipts:
        commit_receipt(committer, receipt)
    publish_prepared_step(results, prepared)
    artifact = next(iter(case.boundary.values()))
    assert _query(committer) == [(7, artifact.artifact_id, 1)]
    assert (
        len(read_current_step_outputs(committer, prepared.step_run_id)[0].occurrences)
        == 4
    )
    current, admitted, _ = prepare_scientific(committer, case, step_run_id="b" * 32)
    attempt = admitted.assignments[0].attempt
    unit = admitted.units[0]
    committer.commit_reused_batch(
        [
            ReusedUnitCommit(
                unit_id=uuid4().hex,
                pipeline_run_id=admitted.pipeline_run_id,
                step_run_id=admitted.step_run_id,
                step_number=admitted.step_number,
                unit_index=0,
                match_key=attempt.match_key,
                recipe_digest=attempt.recipe_digest,
                software_digest=attempt.software_digest,
                software_cacheable=attempt.software_cacheable,
                source_unit_id=receipts[0].delivery.delivery_id,
                target_boundary=unit.boundary,
                assignment_id=attempt.assignment.assignment_id,
                input_roles=tuple(g.role for g in unit.boundary.boundary_inputs),
                output_roles=tuple(item.role for item in admitted.recipe.outputs),
            )
        ]
    )
    publish_prepared_step(current, admitted)
    assert _query(committer) == [(7, artifact.artifact_id, 1)]
    assert (
        len(read_current_step_outputs(committer, admitted.step_run_id)[0].occurrences)
        == 2
    )
    assert query_retained_artifacts(committer, pipeline_run_id="other") == []
    assert (
        query_retained_artifacts(
            committer, pipeline_run_id="synthetic-pipeline", artifact_type="metric"
        )
        == []
    )


def test_partial_whole_step_reuse_lists_only_original_successful_units(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    case = retained_case(tmp_path, kind="alias")
    results, prepared, receipts = prepare_scientific(committer, case, count=2)
    commit_receipt(committer, receipts[0])
    result = publish_prepared_step(
        results,
        prepared,
        failures={1: StepUnitFailure(error="tool failed")},
    )
    assert result.status == StepStatus.PARTIAL
    expected = _query(committer)
    current, admitted, _ = prepare_scientific(
        committer, case, step_run_id="b" * 32, count=2
    )
    hit = lookup_prepared_step_hit(current, admitted, CachePolicy.STEP_COMPLETED)
    assert hit is not None
    reuse_prepared_step(current, admitted, hit)
    assert _query(committer) == expected
    assert (
        len(read_current_step_outputs(committer, admitted.step_run_id)[0].occurrences)
        == 2
    )


@pytest.mark.parametrize("empty", [False, True])
def test_curator_reuse_lists_current_steps_with_original_origins(
    committer: RetainedCommitter, empty: bool
) -> None:
    params = {"empty": empty}
    run_curator(committer, DynamicCurator, params=params)
    original = _query(committer)
    run_curator(
        committer, DynamicCurator, params=params, step_number=9, skip_cache=False
    )
    assert _query(committer) == original + [
        (9, artifact_id, origin) for _, artifact_id, origin in original
    ]


@pytest.mark.parametrize(
    "latest", ["failed", "skipped", "pending", "running", "cancelled"]
)
def test_latest_unusable_attempt_masks_previous_success(
    committer: RetainedCommitter, tmp_path: Path, latest: str
) -> None:
    case = retained_case(tmp_path, kind="alias")
    results, prepared, receipts = prepare_scientific(committer, case)
    commit_receipt(committer, receipts[0])
    publish_prepared_step(results, prepared)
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
            current, admitted, failures={0: StepUnitFailure(error="tool failed")}
        )
    elif latest == "cancelled":
        for status in (CancellationStatus.REQUESTED, CancellationStatus.CONFIRMED):
            current.tracker.record_cancellation(
                admitted.step_run_id,
                CancellationAcknowledgement(status),
            )
        current.tracker.transition(
            admitted.step_run_id,
            StepStatus.PENDING,
            StepStatus.CANCELLED,
            result=StepResult(
                step_run_id=admitted.step_run_id,
                step_number=7,
                step_name="produce",
                status=StepStatus.CANCELLED,
                cancellation_status=CancellationStatus.CONFIRMED,
            ),
        )
    assert _query(committer) == []


def test_incomplete_running_step_is_not_recovered_or_exposed(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    results, prepared, receipts = prepare_scientific(
        committer, retained_case(tmp_path, kind="alias")
    )
    commit_receipt(committer, receipts[0])
    assert _query(committer) == []
    assert (
        results.tracker.current_state(prepared.step_run_id).status == StepStatus.RUNNING
    )


def test_support_only_content_is_not_listed(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    case = retained_case(tmp_path)
    results, prepared, receipts = prepare_scientific(committer, case)
    commit_receipt(committer, receipts[0])
    publish_prepared_step(results, prepared)
    assert len(case.projection.support) == 2
    selected = query_retained_artifacts(committer, pipeline_run_id="synthetic-pipeline")
    assert [item.artifact_type for item in selected] == ["config"]


def test_metric_exports_preserve_direct_associations_and_scientific_duplicate_order(
    committer: RetainedCommitter,
) -> None:
    graph = OccurrenceGraph()
    seed = graph.add_input("data", boundary_artifact())
    final = _derive(
        graph, "final", CSVArtifact.draft(b"x\n2\n", "final.csv", 7).finalize(), [seed]
    )
    hidden = _derive(
        graph,
        "hidden",
        CSVArtifact.draft(b"x\n3\n", "hidden.csv", 7).finalize(),
        [final],
    )
    direct = _derive(
        graph,
        "direct",
        MetricArtifact.draft({"score": 1}, "direct.json", 7).finalize(),
        [final],
    )
    indirect = _derive(
        graph,
        "indirect",
        MetricArtifact.draft({"score": 2}, "indirect.json", 7).finalize(),
        [hidden],
    )
    projection = graph.project(
        {"data": [final], "metrics": [indirect, direct, indirect]},
        {"data": OutputSpec(), "metrics": OutputSpec()},
    )
    case = RetainedCase(
        projection,
        {seed: graph.nodes[seed].artifact},
        {
            item.address: graph.nodes[item.address].artifact
            for item in projection.occurrences
            if item.address != seed
        },
    )
    results, prepared, receipts = prepare_scientific(committer, case)
    commit_receipt(committer, receipts[0])
    publish_prepared_step(results, prepared)
    selected = query_retained_artifacts(
        committer, pipeline_run_id="synthetic-pipeline", artifact_type="metric"
    )
    assert {item.artifact_id for item in selected} == {
        graph.nodes[direct].artifact.artifact_id,
        graph.nodes[indirect].artifact.artifact_id,
    }
    reader = RetainedReader(committer)
    accepted = reader.read_unit(receipts[0].delivery.delivery_id)
    assert [item.reference.address for item in _role(accepted, "metrics")] == [
        indirect,
        direct,
        indirect,
    ]
    assert [
        item.reference.address
        for item in reader.associated(_role(accepted, "data")[0].reference, "metric")
    ] == [direct]
    assert set(accepted.projection.occurrences) == set(projection.occurrences)
    assert accepted.projection.model_copy(
        update={
            "occurrences": tuple(
                sorted(accepted.projection.occurrences, key=lambda o: o.address.key)
            )
        }
    ) == projection.model_copy(
        update={
            "occurrences": tuple(
                sorted(projection.occurrences, key=lambda o: o.address.key)
            )
        }
    )


@pytest.mark.parametrize("changed", ["missing", "bytes", "payload_table"])
def test_metadata_never_proves_payload_availability_even_within_same_snapshot(
    committer: RetainedCommitter, tmp_path: Path, changed: str
) -> None:
    case = external_case(tmp_path)
    results, prepared, receipts = prepare_scientific(committer, case)
    commit_receipt(committer, receipts[0])
    publish_prepared_step(results, prepared)
    expected = _query(committer)
    carrier = committer.scan_table(TablePath.ARTIFACT_LOCATIONS).collect()["uri"][0]
    if changed == "missing":
        committer.fs.rm(carrier)
    elif changed == "bytes":
        with committer.fs.open(carrier, "wb") as stream:
            stream.write(b"changed")
    else:
        committer.fs.rm(
            uri_join(committer.delta_root, "artifacts/file_refs"), recursive=True
        )
        committer.invalidate_handles()
    assert _query(committer) == expected
    outputs = read_current_step_outputs(committer, prepared.step_run_id)
    with pytest.raises(
        (
            ArtifactIntegrityError,
            StoreIntegrityError,
            FileNotFoundError,
            TableNotFoundError,
        )
    ):
        for role in outputs:
            for item in role.occurrences:
                artifact = item.artifact
                artifact.verify_external_content(fs=committer.fs)
