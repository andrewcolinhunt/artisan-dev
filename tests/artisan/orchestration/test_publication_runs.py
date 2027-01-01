"""Portable runs preserve selections without recreating live acceptance authority."""

from __future__ import annotations

import json
import shutil
from pathlib import Path
from uuid import uuid4

import polars as pl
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
from fixtures.retained_results import retained_case
from fsspec.implementations.local import LocalFileSystem

from artisan.errors import StoreIntegrityError
from artisan.orchestration.engine import publication_runs as inspection
from artisan.orchestration.engine.retained_artifact_query import (
    query_retained_artifacts,
)
from artisan.orchestration.engine.retained_run_status import (
    list_retained_runs,
    retained_run_status,
)
from artisan.orchestration.engine.retained_step_results import StepUnitFailure
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.enums import CachePolicy
from artisan.schemas.execution.assignment import DeliveryIdentity
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.storage._retained_publication import (
    PublicationExport,
    V2PublicationManifest,
)
from artisan.storage.core.artifact_store import ArtifactStore
from artisan.storage.core.retained_reader import RetainedReader
from artisan.storage.io.retained_commit import RetainedCommitter, ReusedUnitCommit
from artisan.storage.io.retained_store import create_retained_store
from artisan.storage.publication import export_publication


@pytest.fixture
def committer(tmp_path: Path) -> RetainedCommitter:
    return create_retained_store(
        str(tmp_path / "store"), str(tmp_path / "files"), fs=LocalFileSystem()
    )


def _export(committer: RetainedCommitter, target: Path) -> PublicationExport:
    return inspection.export_retained_runs(RetainedReader(committer), target)


def _lifecycle_only(
    committer: RetainedCommitter,
    *,
    identity: str = "e" * 32,
    run: str = "synthetic-pipeline",
    pending: bool = False,
    error: str = "preparation failed",
    input_refs: str = "{}",
    empty_outputs: bool = False,
) -> None:
    tracker = RetainedStepTracker(committer, run)
    tracker.create_attempt(
        StepStartRecord(
            step_run_id=identity,
            step_number=7,
            step_name="latest",
            operation_class="synthetic.Operation",
            params_json="{}",
            input_refs_json=input_refs,
            compute_backend="local",
            compute_options_json="{}",
            output_roles_json="[]" if empty_outputs else '["data"]',
            output_types_json="{}" if empty_outputs else '{"data":"csv"}',
        )
    )
    if not pending:
        tracker.transition(identity, StepStatus.PENDING, StepStatus.RUNNING)
        tracker.transition(
            identity,
            StepStatus.RUNNING,
            StepStatus.FAILED,
            result=StepResult(
                step_run_id=identity,
                step_number=7,
                step_name="latest",
                status=StepStatus.FAILED,
                total_count=1,
                succeeded_count=0,
                failed_count=1,
                error=error,
            ),
        )


def test_whole_partial_keeps_original_failed_delivery_and_moved_run_history(
    committer: RetainedCommitter,
    tmp_path: Path,
) -> None:
    case = retained_case(tmp_path, kind="alias")
    original, prepared, receipts = prepare_scientific(committer, case, count=3)
    commit_receipt(committer, receipts[0])
    failed = DeliveryIdentity.new(prepared.assignments[1].attempt)
    publish_prepared_step(
        original,
        prepared,
        failures={
            1: StepUnitFailure(
                error="private-token authored failure", failed_delivery=failed
            ),
            2: StepUnitFailure(error="no closed delivery"),
        },
    )
    current, admitted, _ = prepare_scientific(
        committer, case, step_run_id="b" * 32, count=3
    )
    hit = lookup_prepared_step_hit(current, admitted, CachePolicy.STEP_COMPLETED)
    assert hit is not None
    reuse_prepared_step(current, admitted, hit)
    expected_status = retained_run_status(committer, "synthetic-pipeline")
    expected_history = list_retained_runs(committer)
    expected_refs = query_retained_artifacts(
        committer, pipeline_run_id="synthetic-pipeline"
    )
    publication = inspection.export_retained_runs(
        RetainedReader(committer), tmp_path / "bundle", redact=("private-token",)
    )
    manifest = publication.metadata()
    assert isinstance(manifest, V2PublicationManifest)
    units = pl.read_parquet(publication.directory / manifest.units.filename)
    orig_units = units.filter(pl.col("step_run_id") == prepared.step_run_id).sort(
        "unit_index"
    )
    assert orig_units["status"].to_list() == ["completed", "failed", "cancelled"]
    assert orig_units["unit_id"][0] == receipts[0].delivery.delivery_id
    assert orig_units["unit_id"][1] == failed.delivery_id
    assert orig_units["error"][1] == "[redacted] authored failure"
    reused_units = units.filter(pl.col("step_run_id") == admitted.step_run_id).sort(
        "unit_index"
    )
    assert reused_units["reused_from_unit_id"][0] == receipts[0].delivery.delivery_id
    assert reused_units["reused_from_unit_id"][1] == failed.delivery_id
    assert any(
        marker.location == "unit" and marker.index == 1
        for marker in manifest.redactions
    )
    assert not tuple(publication.directory.rglob("*done.json"))
    moved = tmp_path / "moved"
    shutil.move(publication.directory, moved)
    shutil.rmtree(committer.delta_root)
    if Path(committer.files_root).exists():
        shutil.rmtree(committer.files_root)
    publication = PublicationExport(moved)
    assert (
        inspection.publication_run_status(publication, "synthetic-pipeline")
        == expected_status
    )
    assert inspection.list_publication_runs(publication).equals(expected_history)
    assert (
        inspection.query_publication_artifacts(
            publication, pipeline_run_id="synthetic-pipeline"
        )
        == expected_refs
    )


def test_repeated_unit_selections_preserve_order_but_inspection_deduplicates(
    committer: RetainedCommitter,
    tmp_path: Path,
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
    publication = _export(committer, tmp_path / "bundle")
    manifest = publication.metadata()
    assert isinstance(manifest, V2PublicationManifest)
    units = (
        pl.read_parquet(publication.directory / manifest.units.filename)
        .filter(pl.col("step_run_id") == admitted.step_run_id)
        .sort("unit_index")
    )
    assert units["reused_from_unit_id"].to_list() == [
        receipt.delivery.delivery_id for receipt in selected
    ]
    references = inspection.query_publication_artifacts(
        publication, pipeline_run_id="synthetic-pipeline"
    )
    assert len(references) == 1
    assert all(item.current_step_number == 7 for item in references)


@pytest.mark.parametrize("empty", [False, True])
def test_curator_reuse_keeps_one_original_execution_and_terminal_roles(
    committer: RetainedCommitter,
    tmp_path: Path,
    empty: bool,
) -> None:
    params = {"empty": empty}
    first = run_curator(committer, DynamicCurator, params=params)
    second = run_curator(
        committer, DynamicCurator, params=params, step_number=9, skip_cache=False
    )
    expected = retained_run_status(committer, "synthetic-pipeline")
    publication = _export(committer, tmp_path / "bundle")
    manifest = publication.metadata()
    assert isinstance(manifest, V2PublicationManifest)
    units = pl.read_parquet(publication.directory / manifest.units.filename).sort(
        "step_number"
    )
    assert units["status"].to_list() == ["completed", "reused"]
    assert units["reused_from_unit_id"][1] == first.execution_run_id
    assert units["step_run_id"].to_list() == [first.step_run_id, second.step_run_id]
    assert (
        inspection.publication_run_status(publication, "synthetic-pipeline") == expected
    )
    assert len(
        inspection.query_publication_artifacts(
            publication, pipeline_run_id="synthetic-pipeline"
        )
    ) == (0 if empty else 2)


def test_latest_failure_masks_exports_and_preserves_prior_attempts_and_runs(
    committer: RetainedCommitter,
    tmp_path: Path,
) -> None:
    results, prepared, receipts = prepare_scientific(
        committer, retained_case(tmp_path, kind="alias")
    )
    commit_receipt(committer, receipts[0])
    publish_prepared_step(results, prepared)
    _lifecycle_only(committer)
    _lifecycle_only(committer, identity="f" * 32, run="another-run")
    expected = list_retained_runs(committer)
    publication = _export(committer, tmp_path / "bundle")
    assert inspection.list_publication_runs(publication).equals(expected)
    assert (
        inspection.query_publication_artifacts(
            publication, pipeline_run_id="synthetic-pipeline"
        )
        == []
    )
    assert (
        inspection.publication_run_status(publication, "synthetic-pipeline")
        .steps[0]
        .step_name
        == "latest"
    )


def test_metadata_index_does_not_hydrate_content_or_read_changed_carrier(
    committer: RetainedCommitter,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    results, prepared, receipts = prepare_scientific(
        committer, external_case(tmp_path / "external")
    )
    commit_receipt(committer, receipts[0])
    publish_prepared_step(results, prepared)
    publication = _export(committer, tmp_path / "bundle")
    expected = inspection.query_publication_artifacts(
        publication, pipeline_run_id="synthetic-pipeline"
    )
    manifest = publication.metadata()
    carrier = publication.directory / manifest.carriers[0].relative_path
    carrier.write_bytes(b"changed complete carrier")

    def forbidden(*args: object, **kwargs: object) -> None:
        pytest.fail("metadata query attempted artifact hydration")

    with monkeypatch.context() as scope:
        scope.setattr(ArtifactStore, "get_artifact", forbidden)
        scope.setattr(ArtifactTypeDef, "get_all", forbidden)
        assert (
            inspection.query_publication_artifacts(
                publication, pipeline_run_id="synthetic-pipeline"
            )
            == expected
        )
    with pytest.raises(StoreIntegrityError, match="carrier"), publication.artifacts():
        pass
    assert publication.artifact_index().height >= len(expected)


def test_empty_quiescent_store_has_portable_empty_metadata(
    committer: RetainedCommitter,
    tmp_path: Path,
) -> None:
    publication = _export(committer, tmp_path / "bundle")
    assert publication.artifact_index().is_empty()
    assert inspection.list_publication_runs(publication).equals(
        list_retained_runs(committer)
    )
    assert inspection.publication_run_status(
        publication, "absent"
    ) == retained_run_status(committer, "absent")
    assert (
        inspection.query_publication_artifacts(publication, pipeline_run_id="absent")
        == []
    )


def test_failed_curator_keeps_original_execution_and_no_exports(
    committer: RetainedCommitter,
    tmp_path: Path,
) -> None:
    failed = run_curator(committer, DynamicCurator, params={"fail": True})
    assert failed.execution_run_id is not None
    publication = _export(committer, tmp_path / "bundle")
    manifest = publication.metadata()
    assert isinstance(manifest, V2PublicationManifest)
    units = pl.read_parquet(publication.directory / manifest.units.filename)
    assert units["unit_id"].to_list() == [failed.execution_run_id]
    assert units["status"].to_list() == ["failed"]
    assert (
        inspection.query_publication_artifacts(
            publication, pipeline_run_id="synthetic-pipeline"
        )
        == []
    )


def test_run_publication_rejects_hidden_pending_attempt_until_quiescent(
    committer: RetainedCommitter,
    tmp_path: Path,
) -> None:
    _lifecycle_only(committer, pending=True, empty_outputs=True)
    _lifecycle_only(committer, identity="f" * 32)
    target = tmp_path / "blocked"
    with pytest.raises(StoreIntegrityError, match="quiescent"):
        _export(committer, target)
    assert not target.exists()
    tracker = RetainedStepTracker(committer, "synthetic-pipeline")
    tracker.skip_pending("e" * 32)
    publication = _export(committer, target)
    assert (publication.directory / "inspection.json").is_file()


def test_export_publication_rejects_string_redaction_before_capture(
    committer: RetainedCommitter,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = ArtifactStore(committer.delta_root, files_root=committer.files_root)
    target = tmp_path / "bundle"

    def forbidden(*args: object, **kwargs: object) -> None:
        pytest.fail("invalid redaction reached source capture or destination creation")

    monkeypatch.setattr(inspection, "_owned_destination", forbidden)
    with pytest.raises(ValueError, match="nonempty strings"):
        export_publication(source, target, redact="private-token")
    assert not target.exists()


@pytest.mark.parametrize("redact", [["private-token"], ("private-token",)])
def test_raw_locator_and_error_redaction_preserve_source_ids_and_mark_observations(
    committer: RetainedCommitter,
    tmp_path: Path,
    redact: list[str] | tuple[str, ...],
) -> None:
    _lifecycle_only(
        committer,
        error="private-token failed",
        input_refs=json.dumps(
            {"raw_paths": ["/private-token/input", "/private-token/input"]}
        ),
    )
    publication = export_publication(
        ArtifactStore(committer.delta_root, files_root=committer.files_root),
        tmp_path / "bundle",
        redact=redact,
    )
    manifest = publication.metadata()
    assert isinstance(manifest, V2PublicationManifest)
    assert manifest.redactions
    assert {marker.field for marker in manifest.redactions} == {
        "error",
        "input_refs_json",
    }
    rows = pl.read_parquet(publication.directory / manifest.steps.filename)
    assert "private-token" not in str(rows.to_dicts())
    assert rows["step_run_id"].unique().to_list() == ["e" * 32]
    assert (
        json.loads(rows["input_refs_json"][0])["raw_paths"] == ["/[redacted]/input"] * 2
    )


@pytest.mark.parametrize("tamper", ["steps", "index", "units"])
def test_bundle_rejects_corrupted_parquet_table(
    committer: RetainedCommitter,
    tmp_path: Path,
    tamper: str,
) -> None:
    results, prepared, receipts = prepare_scientific(
        committer, retained_case(tmp_path, kind="alias")
    )
    commit_receipt(committer, receipts[0])
    publish_prepared_step(results, prepared)
    publication = _export(committer, tmp_path / "bundle")
    manifest = publication.metadata()
    assert isinstance(manifest, V2PublicationManifest)
    descriptor = {
        "steps": manifest.steps,
        "index": manifest.artifact_index,
        "units": manifest.units,
    }[tamper]
    path = publication.directory / descriptor.filename
    path.write_bytes(path.read_bytes() + b"changed")
    with pytest.raises((StoreIntegrityError, ValueError)):
        inspection.query_publication_artifacts(
            publication, pipeline_run_id="synthetic-pipeline"
        )
