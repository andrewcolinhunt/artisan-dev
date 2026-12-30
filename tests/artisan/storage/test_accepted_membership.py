"""Curator selection uses frozen accepted membership rather than content origins."""

from __future__ import annotations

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
from fixtures.curator_steps import CuratorStep, DynamicCurator, run_curator
from fixtures.retained_acceptance import commit_receipt
from fixtures.retained_results import retained_case
from polars.testing import assert_frame_equal

from artisan.errors import StoreIntegrityError
from artisan.operations.curator.merge import Merge
from artisan.schemas.enums import CachePolicy, TablePath
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.storage.core.artifact_store import ArtifactStore
from artisan.storage.core.fixed_store_view import (
    FixedStoreView,
    SuppliedInput,
    ViewOwner,
    capture_store_snapshot,
)
from artisan.storage.core.retained_reader import RetainedReader
from artisan.storage.io.retained_commit import RetainedCommitter, ReusedUnitCommit
from artisan.storage.io.retained_store import create_retained_store


@pytest.fixture
def committer(tmp_path: Path) -> RetainedCommitter:
    return create_retained_store(
        str(tmp_path / "store"),
        str(tmp_path / "files"),
        fs=StorageConfig().filesystem(),
    )


def _produce(
    committer: RetainedCommitter, run: str, number: int, *, skip_cache: bool = True
) -> CuratorStep:
    return run_curator(
        committer,
        DynamicCurator,
        pipeline_run_id=run,
        step_number=number,
        skip_cache=skip_cache,
    )


def _view(committer: RetainedCommitter, run: str) -> FixedStoreView:
    view = FixedStoreView(committer, capture_store_snapshot(committer))
    view._pipeline_run_id = run
    return view


def _store(view: FixedStoreView) -> ArtifactStore:
    committer = view.committer
    return ArtifactStore(
        committer.delta_root,
        fs=committer.fs,
        storage_options=committer.storage_options,
        files_root=committer.files_root,
        _view=view,
    )


def test_membership_uses_owning_run_and_frozen_accepted_steps(
    committer: RetainedCommitter,
) -> None:
    original = _produce(committer, "historical", 0).outputs["found"][0].artifact
    reused = _produce(committer, "current", 1).outputs["found"][0].artifact
    assert original.artifact_id == reused.artifact_id
    _produce(committer, "unrelated", 4)
    store = _store(_view(committer, "current"))
    artifact_id = reused.artifact_id
    assert store.provenance.load_step_map([artifact_id]) == {artifact_id: 0}
    expected = {1: {artifact_id}}
    assert store.provenance.load_accepted_artifact_ids_by_step("csv") == expected
    _produce(committer, "current", 2)
    _produce(committer, "later", 1)
    assert store.provenance.load_accepted_artifact_ids_by_step("csv") == expected
    fresh = _store(_view(committer, "current"))
    assert fresh.provenance.load_accepted_artifact_ids_by_step("csv") == {
        1: {artifact_id},
        2: {artifact_id},
    }


def test_membership_excludes_incomplete_step_and_rejects_corrupt_history(
    committer: RetainedCommitter,
) -> None:
    produced = _produce(committer, "source", 1)
    path = f"{committer.delta_root}/{TablePath.STEPS.value}"
    rows = pl.read_delta(path)
    # Without a terminal succeeded row, the running step exposes no accepted artifacts.
    rows.filter(pl.col("status") != "succeeded").write_delta(path, mode="overwrite")
    committer.invalidate_handles()
    view = FixedStoreView(committer, capture_store_snapshot(committer))
    assert _store(view).provenance.load_accepted_artifact_ids_by_step("csv") == {}

    # Duplicate state_sequence corrupts step history and fails reads.
    rows.filter(pl.col("step_run_id") == produced.step_run_id).with_columns(
        pl.lit(0, dtype=pl.Int32).alias("state_sequence")
    ).write_delta(path, mode="overwrite")
    committer.invalidate_handles()
    corrupt_view = FixedStoreView(committer, capture_store_snapshot(committer))
    with pytest.raises(StoreIntegrityError):
        _store(corrupt_view).provenance.load_accepted_artifact_ids_by_step("csv")


@pytest.mark.parametrize("reuse", ["unit", "whole_step"])
def test_frozen_membership_reads_scientific_reuse_exports(
    committer: RetainedCommitter,
    tmp_path: Path,
    reuse: str,
) -> None:
    case = retained_case(tmp_path, kind="alias")
    results, admission, receipts = prepare_scientific(committer, case)
    commit_receipt(committer, receipts[0])
    publish_prepared_step(results, admission)
    current, admitted, _ = prepare_scientific(committer, case, step_run_id="b" * 32)
    if reuse == "unit":
        attempt = admitted.assignments[0].attempt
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
                    target_boundary=admitted.units[0].boundary,
                    assignment_id=attempt.assignment.assignment_id,
                    input_roles=tuple(
                        g.role for g in admitted.units[0].boundary.boundary_inputs
                    ),
                    output_roles=tuple(item.role for item in admitted.recipe.outputs),
                )
            ]
        )
        publish_prepared_step(current, admitted)
    else:
        hit = lookup_prepared_step_hit(current, admitted, CachePolicy.STEP_COMPLETED)
        assert hit is not None
        reuse_prepared_step(current, admitted, hit)
    view = _view(committer, "synthetic-pipeline")
    artifact = next(iter(case.boundary.values()))
    assert _store(view).provenance.load_accepted_artifact_ids_by_step(
        artifact.artifact_type
    ) == {
        7: {artifact.artifact_id},
    }
    outputs = _store(view).provenance.load_accepted_lineage(before_step=8).outputs
    assert outputs.select("step_number", "artifact_id", "output_id").rows() == [
        (7, artifact.artifact_id, artifact.artifact_id)
    ]


def test_accepted_lineage_follows_merged_content_to_its_producer(
    committer: RetainedCommitter,
    tmp_path: Path,
) -> None:
    results, admitted, receipts = prepare_scientific(committer, retained_case(tmp_path))
    commit_receipt(committer, receipts[0])
    publish_prepared_step(results, admitted)
    accepted = RetainedReader(committer).read_unit(receipts[0].delivery.delivery_id)
    original = next(
        group.occurrences for group in accepted.outputs if group.role == "config"
    )
    merged = run_curator(committer, Merge, {"source": original})

    view = _view(committer, "synthetic-pipeline")
    view._owner = ViewOwner(
        merged.step_run_id,
        tuple(
            SuppliedInput(
                role,
                str(item.artifact.artifact_id),
                item.artifact.artifact_type,
                (item.reference,),
            )
            for role, items in (
                ("direct", original),
                ("merged", merged.outputs["merged"]),
            )
            for item in items
        ),
    )
    provenance = _store(view).provenance
    lineage = provenance.load_accepted_lineage(before_step=9)
    (output_id,) = lineage.outputs["output_id"].unique()
    assert output_id.startswith(receipts[0].delivery.delivery_id)
    assert set(lineage.outputs.select("step_number", "input_role").rows()) == {
        (7, None),
        (8, None),
        (None, "direct"),
        (None, "merged"),
    }
    earlier = provenance.load_accepted_lineage(before_step=8).outputs
    assert 8 not in earlier["step_number"]
    _produce(committer, "synthetic-pipeline", 5)
    later = provenance.load_accepted_lineage(before_step=9)
    assert_frame_equal(later.outputs, lineage.outputs, check_row_order=False)


def test_frozen_membership_reads_curator_reuse_without_hydration(
    committer: RetainedCommitter,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    first = _produce(committer, "synthetic-pipeline", 1)
    artifact_id = first.outputs["found"][0].artifact.artifact_id
    second = _produce(committer, "synthetic-pipeline", 2, skip_cache=False)
    assert second.execution_run_id == first.execution_run_id
    view = _view(committer, "synthetic-pipeline")
    monkeypatch.setattr(
        ArtifactStore,
        "get_artifacts_by_type",
        lambda *_: pytest.fail("Membership must not hydrate payloads"),
    )
    assert _store(view).provenance.load_accepted_artifact_ids_by_step("csv") == {
        1: {artifact_id},
        2: {artifact_id},
    }
    membership = _store(view).provenance.load_accepted_membership_df()
    assert membership.select(
        "step_number",
        "step_name",
        "role",
        "artifact_type",
        "artifact_id",
        "origin_step_number",
    ).rows() == [
        (1, "observed_dynamic", "found", "csv", artifact_id, 1),
        (2, "observed_dynamic", "found", "csv", artifact_id, 1),
    ]
    outputs = _store(view).provenance.load_accepted_lineage(before_step=3).outputs
    assert outputs.select("step_number", "artifact_id").sort("step_number").rows() == [
        (1, artifact_id),
        (2, artifact_id),
    ]
    assert outputs["output_id"].n_unique() == 2
