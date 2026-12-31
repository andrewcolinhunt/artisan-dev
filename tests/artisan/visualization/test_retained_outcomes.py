"""Exact metric-role membership and content share one retained read boundary."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import polars as pl
import pytest
from fixtures.candidate_outputs import (
    lookup_prepared_step_hit,
    prepare_scientific,
    publish_prepared_step,
    reuse_prepared_step,
)
from fixtures.curator_steps import run_curator
from fixtures.retained_acceptance import commit_receipt
from fixtures.retained_results import (
    RetainedCase,
    _derive,
    boundary_artifact,
    retained_case,
)

from artisan.errors import (
    ArtifactIntegrityError,
    OutcomeSelectionError,
    PersistenceIntegrityError,
    StoreIntegrityError,
)
from artisan.execution.lineage.graph import OccurrenceGraph
from artisan.operations.curator.merge import Merge
from artisan.orchestration.engine.retained_step_results import StepUnitFailure
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.schemas import (
    ExecutionConfigArtifact,
    FileRefArtifact,
    MetricArtifact,
    OutputSpec,
)
from artisan.schemas.enums import CachePolicy, TablePath
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.execution.store_snapshot import StoreSnapshot
from artisan.schemas.orchestration.step_lifecycle import (
    CancellationAcknowledgement,
    CancellationStatus,
    StepDisposition,
    StepStatus,
)
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage.core.fixed_store_view import FixedStoreView
from artisan.storage.core.retained_reader import RetainedReader
from artisan.storage.io.retained_commit import RetainedCommitter, ReusedUnitCommit
from artisan.storage.io.retained_seal import load_done_marker
from artisan.storage.io.retained_store import create_retained_store
from artisan.utils.hashing import compute_content_digest
from artisan.utils.path import uri_join
from artisan.visualization import retained_outcomes
from artisan.visualization.outcomes import (
    MetricObservationSet,
    OutcomeSelection,
    ResolvedOutcomeSelection,
)
from artisan.visualization.retained_outcomes import (
    read_retained_metric_observations,
)


@pytest.fixture
def committer(tmp_path: Path) -> RetainedCommitter:
    return create_retained_store(
        str(tmp_path / "store"),
        str(tmp_path / "files"),
        fs=StorageConfig().filesystem(),
    )


def _case(
    *, score: int = 3, empty: bool = False, external: Path | None = None
) -> RetainedCase:
    graph = OccurrenceGraph()
    seed = graph.add_input("data", boundary_artifact())
    metric = _derive(
        graph,
        "score",
        MetricArtifact.draft(
            {"score": score}, "score.json", 7, metadata={"case": "one"}
        ).finalize(),
        [seed],
    )
    hidden = _derive(
        graph,
        "support",
        MetricArtifact.draft({"score": -100}, "support.json", 7).finalize(),
        [seed],
    )
    references = {"hidden": {"$artifact": graph.nodes[hidden].artifact.artifact_id}}
    parents = [hidden]
    if external is not None:
        payload = b"unrelated carrier bytes"
        external.write_bytes(payload)
        file = _derive(
            graph,
            "external",
            FileRefArtifact.draft(
                str(external), compute_content_digest(payload), len(payload), 7
            ).finalize(),
            [seed],
        )
        parents.append(file)
        references["file"] = {"$artifact": graph.nodes[file].artifact.artifact_id}
    config = _derive(
        graph,
        "config",
        ExecutionConfigArtifact.draft(
            references,
            "config.json",
            7,
        ).finalize(),
        parents,
    )
    projection = graph.project(
        {"config": [config], "metrics": [] if empty else [metric, metric]},
        {"config": OutputSpec(), "metrics": OutputSpec(required=not empty)},
    )
    return RetainedCase(
        projection,
        {seed: graph.nodes[seed].artifact},
        {
            item.address: graph.nodes[item.address].artifact
            for item in projection.occurrences
            if item.address != seed
        },
    )


def _selection(
    *, step_run_id: str | None = None, role: str = "metrics", name: str = "produce"
) -> OutcomeSelection:
    return OutcomeSelection(
        pipeline_run_id="synthetic-pipeline",
        step_name=name,
        role=role,
        step_run_id=step_run_id,
    )


def _finish(
    committer: RetainedCommitter, case: RetainedCase, step_run_id: str = "a" * 32
) -> None:
    results, admission, receipts = prepare_scientific(
        committer, case, step_run_id=step_run_id
    )
    commit_receipt(committer, receipts[0])
    publish_prepared_step(results, admission)


def test_role_population_deduplicates_exports_and_excludes_required_support(
    committer: RetainedCommitter,
) -> None:
    _finish(committer, _case(score=9007199254740993))
    report = read_retained_metric_observations(committer, _selection(), [["score"]])
    assert report.observation_count == 1
    assert report.population_status == "available"
    observed = report.observations[0]
    assert observed.measurements[0].value == 9007199254740993
    assert type(observed.measurements[0].value) is int
    assert observed.origin_step_number == observed.step_number == 7
    with pytest.raises(OutcomeSelectionError, match="metric"):
        read_retained_metric_observations(committer, _selection(role="config"), [])
    with pytest.raises(OutcomeSelectionError, match="no such output"):
        read_retained_metric_observations(committer, _selection(role="absent"), [])


def test_empty_declared_role_is_available_without_support_metrics(
    committer: RetainedCommitter,
) -> None:
    _finish(committer, _case(empty=True))
    result = read_retained_metric_observations(committer, _selection(), [["score"]])
    assert result.population_status == "available"
    assert result.observation_count == 0
    assert result.observations == []


@pytest.mark.parametrize(
    "status", ["pending", "running", "failed", "cancelled", "skipped"]
)
def test_latest_unusable_attempt_masks_history_but_exact_selection_survives(
    committer: RetainedCommitter, status: str
) -> None:
    case = _case()
    _finish(committer, case)
    original = read_retained_metric_observations(
        committer, _selection(step_run_id="a" * 32), [["score"]]
    )
    current, admission, _ = prepare_scientific(
        committer,
        case,
        step_run_id="b" * 32,
        count=0 if status == "skipped" else 1,
        admit=status not in {"pending", "cancelled", "skipped"},
    )
    if status == "skipped":
        current.tracker.skip_pending(admission.step_run_id)
    elif status == "failed":
        publish_prepared_step(
            current, admission, failures={0: StepUnitFailure(error="tool failed")}
        )
    elif status == "cancelled":
        for acknowledgement in (
            CancellationStatus.REQUESTED,
            CancellationStatus.CONFIRMED,
        ):
            current.tracker.record_cancellation(
                admission.step_run_id,
                CancellationAcknowledgement(acknowledgement),
            )
        current.tracker.transition(
            admission.step_run_id,
            StepStatus.PENDING,
            StepStatus.CANCELLED,
            result=StepResult(
                step_run_id=admission.step_run_id,
                step_number=7,
                step_name="produce",
                status=StepStatus.CANCELLED,
                cancellation_status=CancellationStatus.CONFIRMED,
            ),
        )
    latest = read_retained_metric_observations(
        committer, _selection(role="cleared-or-dynamic"), [["score"]]
    )
    assert latest.population_status == "unavailable"
    assert latest.observation_count is None
    assert latest.selection.step_run_id == "b" * 32
    assert latest.selection.execution_status == StepStatus(status)
    assert (
        read_retained_metric_observations(
            committer, _selection(step_run_id="a" * 32), [["score"]]
        )
        == original
    )


@pytest.mark.parametrize("whole", [False, True])
def test_cached_population_preserves_exact_source_and_partial_state(
    committer: RetainedCommitter, whole: bool
) -> None:
    case = _case()
    results, admission, receipts = prepare_scientific(committer, case, count=2)
    commit_receipt(committer, receipts[0])
    publish_prepared_step(
        results, admission, failures={1: StepUnitFailure(error="failed slot")}
    )
    current, admitted, _ = prepare_scientific(
        committer, case, step_run_id="b" * 32, count=2 if whole else 1
    )
    if whole:
        hit = lookup_prepared_step_hit(current, admitted, CachePolicy.STEP_COMPLETED)
        assert hit is not None
        reuse_prepared_step(current, admitted, hit)
    else:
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
                    output_roles=tuple(o.role for o in admitted.recipe.outputs),
                )
            ]
        )
        publish_prepared_step(current, admitted)
    observed = read_retained_metric_observations(committer, _selection(), [["score"]])
    assert observed.selection.step_run_id == "b" * 32
    assert observed.selection.execution_status == (
        StepStatus.PARTIAL if whole else StepStatus.SUCCEEDED
    )
    assert observed.observation_count == 1
    assert observed.observations[0].measurements[0].value == 3


def test_multi_selection_read_uses_one_proof_and_one_lifecycle_snapshot(
    committer: RetainedCommitter, monkeypatch: pytest.MonkeyPatch
) -> None:
    _finish(committer, _case(score=3))
    _finish(committer, _case(score=5), "b" * 32)
    capture = committer.capture_snapshot
    calls = 0

    def counted() -> StoreSnapshot:
        nonlocal calls
        calls += 1
        return capture()

    monkeypatch.setattr(committer, "capture_snapshot", counted)
    original = retained_outcomes._read_population
    inserted = False

    def insert_retry(
        view: FixedStoreView,
        state: StepState,
        selection: ResolvedOutcomeSelection,
        projection: retained_outcomes._Projection,
    ) -> MetricObservationSet:
        nonlocal inserted
        result = original(view, state, selection, projection)
        if not inserted:
            inserted = True
            path = uri_join(committer.delta_root, TablePath.STEPS.value)
            rows = pl.read_delta(path)
            pending = rows.filter(
                (pl.col("step_run_id") == "b" * 32) & (pl.col("state_sequence") == 0)
            ).with_columns(
                pl.lit("c" * 32).alias("step_run_id"),
                pl.lit(datetime.now(UTC)).alias("timestamp"),
            )
            pending.write_delta(path, mode="append")
        return result

    monkeypatch.setattr(retained_outcomes, "_read_population", insert_retry)
    baseline, candidate = retained_outcomes._read_populations(
        committer,
        (_selection(step_run_id="a" * 32), _selection()),
        [["score"]],
        metadata_keys=["case"],
    )
    assert baseline.selection.step_run_id == "a" * 32
    assert candidate.selection.step_run_id == "b" * 32
    assert baseline.observations[0].measurements[0].value == 3
    assert candidate.observations[0].measurements[0].value == 5
    assert calls == 1
    latest = read_retained_metric_observations(committer, _selection(), [["score"]])
    assert latest.selection.step_run_id == "c" * 32
    assert latest.population_status == "unavailable"
    assert calls == 2


def test_selected_content_version_is_fixed_and_next_read_detects_tampering(
    committer: RetainedCommitter, monkeypatch: pytest.MonkeyPatch
) -> None:
    _finish(committer, _case())
    original = retained_outcomes._step_output_rows
    changed = False

    def mutate(
        view: FixedStoreView,
        step_run_ids: list[str],
        *,
        role: str | None = None,
        artifact_type: str | None = None,
    ) -> pl.DataFrame:
        nonlocal changed
        if not changed:
            changed = True
            path = uri_join(committer.delta_root, "artifacts/metrics")
            pl.read_delta(path).with_columns(
                pl.lit(b'{"score":999}').alias("content")
            ).write_delta(path, mode="overwrite")
        return original(view, step_run_ids, role=role, artifact_type=artifact_type)

    monkeypatch.setattr(retained_outcomes, "_step_output_rows", mutate)
    observed = read_retained_metric_observations(committer, _selection(), [["score"]])
    assert observed.observations[0].measurements[0].value == 3
    with pytest.raises((StoreIntegrityError, ArtifactIntegrityError)):
        read_retained_metric_observations(committer, _selection(), [["score"]])


@pytest.mark.parametrize("changed", ["index", "metric", "missing_metric", "projection"])
def test_protected_selected_evidence_rejects_tampering(
    committer: RetainedCommitter, changed: str
) -> None:
    _finish(committer, _case())
    assert (
        read_retained_metric_observations(committer, _selection(), []).observation_count
        == 1
    )
    if changed == "index":
        path, expression = (
            TablePath.ARTIFACT_INDEX.value,
            pl.lit(9).cast(pl.Int32).alias("origin_step_number"),
        )
    elif changed == "projection":
        path, expression = (
            TablePath.PROVENANCE_OCCURRENCES.value,
            pl.lit("f" * 32).alias("artifact_id"),
        )
    else:
        path, expression = "artifacts/metrics", pl.lit(b"changed").alias("content")
    uri = uri_join(committer.delta_root, path)
    rows = pl.read_delta(uri)
    if changed == "missing_metric":
        rows = rows.head(0)
    else:
        rows = rows.with_columns(expression)
    rows.write_delta(uri, mode="overwrite")
    with pytest.raises(
        (StoreIntegrityError, ArtifactIntegrityError, PersistenceIntegrityError)
    ):
        read_retained_metric_observations(committer, _selection(), [["score"]])


@pytest.mark.parametrize("metric", [True, False])
def test_curator_metric_reuse_keeps_current_membership_and_original_origin(
    committer: RetainedCommitter,
    tmp_path: Path,
    metric: bool,
) -> None:
    case = _case() if metric else retained_case(tmp_path, kind="alias")
    results, admission, receipts = prepare_scientific(committer, case)
    commit_receipt(committer, receipts[0])
    publish_prepared_step(results, admission)
    unit_result = RetainedReader(committer).read_unit(receipts[0].delivery.delivery_id)
    outputs_by_role = {role.role: role.occurrences for role in unit_result.outputs}
    inputs = {"selected": outputs_by_role["metrics" if metric else "data"]}
    merged = run_curator(committer, Merge, inputs)
    if not metric:
        with pytest.raises(OutcomeSelectionError, match="Every artifact"):
            read_retained_metric_observations(
                committer, _selection(name="merge", role="merged"), []
            )
        return
    first = read_retained_metric_observations(
        committer,
        _selection(name="merge", role="merged", step_run_id=merged.step_run_id),
        [["score"]],
    )
    assert first.observation_count == 1
    reused = run_curator(committer, Merge, inputs, step_number=9, skip_cache=False)
    assert reused.result.disposition == StepDisposition.CACHE_HIT
    observed = read_retained_metric_observations(
        committer,
        _selection(name="merge", role="merged", step_run_id=reused.step_run_id),
        [["score"]],
    )
    assert observed.observations[0].step_number == 9
    assert observed.observations[0].origin_step_number == 7
    assert observed.observations[0].artifact_id == first.observations[0].artifact_id
    named = read_retained_metric_observations(
        committer, _selection(name="merge", role="merged"), [["score"]]
    )
    assert named == observed


def test_invalid_selection_fails_before_any_store_read(
    committer: RetainedCommitter, monkeypatch: pytest.MonkeyPatch
) -> None:
    def unexpected() -> StoreSnapshot:
        pytest.fail("invalid request must not read authority")

    monkeypatch.setattr(committer, "capture_snapshot", unexpected)
    invalid = _selection().model_copy(update={"pipeline_run_id": ""})
    with pytest.raises(OutcomeSelectionError):
        read_retained_metric_observations(committer, invalid, [["score"]])


def test_selected_inline_metrics_do_not_hydrate_required_external_support(
    committer: RetainedCommitter, tmp_path: Path
) -> None:
    case = _case(external=tmp_path / "support.bin")
    results, admission, receipts = prepare_scientific(committer, case)
    marker = load_done_marker(receipts[0].done_uri)
    commit_receipt(committer, receipts[0])
    publish_prepared_step(results, admission)
    assert len(marker.carriers) == 1
    committer.fs.rm(uri_join(committer.files_root, marker.carriers[0].relative_path))
    observed = read_retained_metric_observations(committer, _selection(), [["score"]])
    assert observed.observations[0].measurements[0].value == 3
    unit_result = RetainedReader(committer).read_unit(receipts[0].delivery.delivery_id)
    with pytest.raises(ArtifactIntegrityError):
        _ = [item.artifact for item in unit_result.support]


def test_diagnostic_attempt_is_not_an_assessable_population(
    committer: RetainedCommitter,
) -> None:
    tracker = RetainedStepTracker(committer, "synthetic-pipeline")
    tracker.create_attempt(
        StepStartRecord(
            step_run_id="d" * 32,
            step_number=7,
            step_name="produce",
            operation_class="synthetic.Operation",
            params_json="{}",
            input_refs_json="{}",
            compute_backend="local",
            compute_options_json="{}",
            output_roles_json="[]",
            output_types_json="{}",
            replay_of_execution_run_id="a" * 32,
        )
    )
    with pytest.raises(OutcomeSelectionError, match="Diagnostic"):
        read_retained_metric_observations(
            committer, _selection(step_run_id="d" * 32), []
        )
