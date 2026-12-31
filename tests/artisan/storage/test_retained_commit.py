"""Bottom-up Delta commits, crash recovery, deduplication, and store GC."""

from __future__ import annotations

import itertools
import shutil
from pathlib import Path

import polars as pl
import pytest
from fixtures.candidate_outputs import prepare_scientific, publish_prepared_step
from fixtures.retained_acceptance import (
    admit_case,
    admit_prepared_case,
    commit_receipt,
    open_committer,
    stop_controller,
)
from fixtures.retained_results import RetainedCase, _derive, boundary_artifact

from artisan.errors import StoreIntegrityError
from artisan.execution.lineage.graph import OccurrenceGraph
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.schemas.artifact.csv import CSVArtifact
from artisan.schemas.enums import TablePath
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.schemas.provenance.projection import (
    AcceptedOccurrence,
    BoundaryInputAttribution,
    BoundaryProjection,
)
from artisan.schemas.specs.output_spec import OutputSpec
from artisan.storage.core.fixed_store_view import FixedStoreView, capture_store_snapshot
from artisan.storage.core.retained_reader import RetainedReader
from artisan.storage.io.retained_commit import FailedUnitCommit, RetainedCommitter
from artisan.storage.io.retained_seal import load_done_marker
from artisan.storage.io.retained_store import create_retained_store


def _assert_projections_match(
    actual: BoundaryProjection, expected: BoundaryProjection
) -> None:
    assert actual.boundary_inputs == expected.boundary_inputs
    assert actual.exports == expected.exports
    assert actual.support == expected.support
    assert actual.frozen_context == expected.frozen_context
    assert set(actual.occurrences) == set(expected.occurrences)
    assert set(actual.input_attribution) == set(expected.input_attribution)
    assert set(actual.parents) == set(expected.parents)
    assert set(actual.associations) == set(expected.associations)
    assert set(actual.references) == set(expected.references)


@pytest.mark.parametrize("kind", ["file", "appendable", "alias", "empty"])
def test_retained_commit_survives_worker_and_staging_removal(
    raw_backend_fs, tmp_path: Path, kind: str
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    scratch = tmp_path / "worker"
    case, receipt = admit_case(committer, scratch, kind=kind)
    if scratch.exists():
        shutil.rmtree(scratch)
    written = commit_receipt(committer, receipt)
    assert written == 1
    unit_id = receipt.delivery.delivery_id
    _assert_projections_match(
        RetainedReader(committer).read_unit(unit_id).projection, case.projection
    )
    assert not fs.exists(receipt.done_uri)
    reopened = open_committer(committer.delta_root, fs, storage)
    _assert_projections_match(
        RetainedReader(reopened).read_unit(unit_id).projection, case.projection
    )
    if kind in {"file", "appendable"}:
        locations = pl.read_delta(
            f"{committer.delta_root}/{TablePath.ARTIFACT_LOCATIONS.value}",
            storage_options=storage.delta_storage_options(),
        )
        assert locations.height == 2
        for path in locations["uri"]:
            assert fs.exists(path)


def test_preserve_staging_keeps_done_marker_and_damaged_stage_is_refused(
    raw_backend_fs, tmp_path: Path
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    case, preserved = admit_case(committer, tmp_path / "keep", kind="file")
    assert commit_receipt(committer, preserved, preserve_staging=True) == 1
    assert fs.exists(preserved.done_uri)
    _assert_projections_match(
        RetainedReader(committer).read_unit(preserved.delivery.delivery_id).projection,
        case.projection,
    )

    _, damaged_carrier = admit_case(
        committer, tmp_path / "bad-carrier", kind="file", unit_index=1
    )
    marker = load_done_marker(damaged_carrier.done_uri)
    carrier_path = Path(damaged_carrier.done_uri).parent / marker.carriers[0].filename
    carrier_path.write_bytes(b"short")
    with pytest.raises(StoreIntegrityError, match="size mismatch"):
        commit_receipt(committer, damaged_carrier)
    units = committer.scan_table(TablePath.UNITS).collect()
    assert damaged_carrier.delivery.delivery_id not in units["unit_id"].to_list()

    _, damaged_parquet = admit_case(
        committer, tmp_path / "bad-parquet", kind="file", unit_index=2
    )
    pq_marker = load_done_marker(damaged_parquet.done_uri)
    pq_path = Path(damaged_parquet.done_uri).parent / pq_marker.tables[0].filename
    pq_path.write_bytes(b"not-parquet")
    with pytest.raises(StoreIntegrityError):
        commit_receipt(committer, damaged_parquet)
    units = committer.scan_table(TablePath.UNITS).collect()
    assert damaged_parquet.delivery.delivery_id not in units["unit_id"].to_list()


def test_retained_commit_preserves_independent_units(
    raw_backend_fs, tmp_path: Path
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    case, first = admit_case(committer, tmp_path / "first", unit_index=0)
    other_case, second = admit_case(committer, tmp_path / "second", unit_index=1)
    assert commit_receipt(committer, first) == 1
    assert commit_receipt(committer, second) == 1
    reader = RetainedReader(committer)
    _assert_projections_match(
        reader.read_unit(first.delivery.delivery_id).projection, case.projection
    )
    _assert_projections_match(
        reader.read_unit(second.delivery.delivery_id).projection, other_case.projection
    )


def test_retained_acceptance_preserves_order_and_exact_previous_equal_content_producers(
    raw_backend_fs, tmp_path: Path
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    artifact = boundary_artifact()
    graph = OccurrenceGraph()
    source = graph.add_input("data", artifact)
    first = _derive(graph, "first", artifact, [source])
    second = _derive(graph, "second", artifact, [first])
    case = RetainedCase(
        graph.project({"data": [second, first, second]}, {"data": OutputSpec()}),
        {source: artifact},
        {first: artifact, second: artifact},
    )
    receipt = admit_prepared_case(committer, case)
    commit_receipt(committer, receipt)
    reader = RetainedReader(committer)
    _assert_projections_match(
        reader.read_unit(receipt.delivery.delivery_id).projection, case.projection
    )
    assert case.projection.exports[0].occurrences == (second, first, second)

    consuming = OccurrenceGraph(boundary_invocation="next-boundary")
    slots = [consuming.add_input("data", artifact) for _ in range(2)]
    attribution = tuple(
        BoundaryInputAttribution(
            boundary=slot,
            producer=AcceptedOccurrence(
                unit_id=receipt.delivery.delivery_id,
                accepted_by=receipt.delivery.attempt.assignment,
                address=producer,
            ),
        )
        for slot, producer in zip(slots, (first, second), strict=True)
    )
    next_case = RetainedCase(
        consuming.project(
            {"data": [slots[1], slots[0], slots[1]]},
            {"data": OutputSpec()},
            input_attribution=attribution,
        ),
        dict.fromkeys(slots, artifact),
        {},
    )
    next_receipt = admit_prepared_case(committer, next_case, unit_index=1)
    commit_receipt(committer, next_receipt)
    projected = reader.read_unit(next_receipt.delivery.delivery_id).projection
    _assert_projections_match(projected, next_case.projection)
    assert set(projected.input_attribution) == set(attribution)


_CRASHES = [
    ("phase1_files", None),
    ("phase2_content", "artifacts/file_refs"),
    ("phase2_content", "artifacts/configs"),
    ("phase2_locations", TablePath.ARTIFACT_LOCATIONS.value),
    ("phase2_index", TablePath.ARTIFACT_INDEX.value),
    ("phase3_provenance", None),
    ("phase4_units", TablePath.UNITS.value),
    ("phase5_cleanup", None),
]


@pytest.mark.parametrize(("stage", "table_path"), _CRASHES)
def test_controller_process_death_recovers_exact_effects(
    raw_backend_fs, tmp_path: Path, stage: str, table_path: str | None
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    scratch = tmp_path / "worker"
    case, receipt = admit_case(committer, scratch)
    shutil.rmtree(scratch)
    stop_controller(committer, [receipt], storage, stage, table_path)

    reopened = open_committer(committer.delta_root, fs, storage)
    unit_id = receipt.delivery.delivery_id
    if stage in {"phase4_units", "phase5_cleanup"}:
        # Phase 4 already settled the unit atomically.
        _assert_projections_match(
            RetainedReader(reopened).read_unit(unit_id).projection, case.projection
        )
    else:
        # Before Phase 4, the unit is completely invisible to readers.
        view = FixedStoreView(reopened, capture_store_snapshot(reopened))
        assert view.committed_index().collect().is_empty()
        with pytest.raises(StoreIntegrityError, match=r"Settled unit\(s\) not found"):
            RetainedReader(reopened).read_unit(unit_id)
        assert commit_receipt(reopened, receipt) == 1
        _assert_projections_match(
            RetainedReader(reopened).read_unit(unit_id).projection, case.projection
        )
        assert set(_duplicate_artifact_rows(reopened).values()) == {0}


def _interrupt_after(
    monkeypatch: pytest.MonkeyPatch,
    committer: RetainedCommitter,
    stage: str,
    table_path: str | None,
) -> None:
    def stop(reached: str, reached_table: str | None) -> None:
        if (reached, reached_table if table_path is not None else None) == (
            stage,
            table_path,
        ):
            msg = "interrupted controller"
            raise RuntimeError(msg)

    monkeypatch.setattr(committer, "_checkpoint", stop)


def _duplicate_artifact_rows(committer: RetainedCommitter) -> dict[str, int]:
    duplicates = {}
    for path, key in {
        "artifacts/file_refs": ["artifact_id"],
        "artifacts/configs": ["artifact_id"],
        TablePath.ARTIFACT_INDEX.value: ["artifact_id"],
        TablePath.ARTIFACT_LOCATIONS.value: ["artifact_id", "uri"],
    }.items():
        rows = pl.read_delta(
            f"{committer.delta_root}/{path}",
            storage_options=committer.storage_options,
        )
        duplicates[path] = rows.height - rows.select(key).unique().height
    return duplicates


_PHASE1_2_CRASHES = [
    crash
    for crash in _CRASHES
    if crash[0]
    in {"phase1_files", "phase2_content", "phase2_locations", "phase2_index"}
]


@pytest.mark.parametrize(("stage", "table_path"), _PHASE1_2_CRASHES)
def test_interrupted_commit_recovers_after_equal_content_was_committed_again(
    raw_backend_fs,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    stage: str,
    table_path: str | None,
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    case, interrupted = admit_case(committer, tmp_path / "worker")
    repeated = admit_prepared_case(committer, case, unit_index=1)
    with monkeypatch.context() as patch:
        _interrupt_after(patch, committer, stage, table_path)
        with pytest.raises(RuntimeError, match="interrupted controller"):
            commit_receipt(committer, interrupted)

    controller = open_committer(committer.delta_root, fs, storage)
    commit_receipt(controller, repeated)
    _assert_projections_match(
        RetainedReader(controller).read_unit(repeated.delivery.delivery_id).projection,
        case.projection,
    )

    for retry_stage, retry_table in _PHASE1_2_CRASHES[1:]:
        controller = open_committer(committer.delta_root, fs, storage)
        with monkeypatch.context() as patch:
            _interrupt_after(patch, controller, retry_stage, retry_table)
            with pytest.raises(RuntimeError, match="interrupted controller"):
                commit_receipt(controller, interrupted)

    controller = open_committer(committer.delta_root, fs, storage)
    commit_receipt(controller, interrupted)
    assert set(_duplicate_artifact_rows(controller).values()) == {0}
    for receipt in (interrupted, repeated):
        _assert_projections_match(
            RetainedReader(controller)
            .read_unit(receipt.delivery.delivery_id)
            .projection,
            case.projection,
        )


@pytest.mark.parametrize("order", itertools.permutations(range(3)))
def test_interrupted_commits_with_equal_content_recover_in_any_order(
    raw_backend_fs,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    order: tuple[int, ...],
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    case, first = admit_case(committer, tmp_path / "worker")
    receipts = [
        first,
        *(admit_prepared_case(committer, case, unit_index=index) for index in (1, 2)),
    ]
    stops = (
        ("phase2_content", "artifacts/file_refs"),
        ("phase2_locations", TablePath.ARTIFACT_LOCATIONS.value),
        ("phase2_index", TablePath.ARTIFACT_INDEX.value),
    )
    for receipt, (stage, table_path) in zip(receipts, stops, strict=True):
        controller = open_committer(committer.delta_root, fs, storage)
        with monkeypatch.context() as patch:
            _interrupt_after(patch, controller, stage, table_path)
            with pytest.raises(RuntimeError, match="interrupted controller"):
                commit_receipt(controller, receipt)

    controller = open_committer(committer.delta_root, fs, storage)
    for position in order:
        commit_receipt(controller, receipts[position])
    assert set(_duplicate_artifact_rows(controller).values()) == {0}
    for receipt in receipts:
        _assert_projections_match(
            RetainedReader(controller)
            .read_unit(receipt.delivery.delivery_id)
            .projection,
            case.projection,
        )


def test_gc_requires_writer_lock_and_no_active_steps(
    raw_backend_fs, tmp_path: Path
) -> None:
    fs, storage, root = raw_backend_fs
    unlocked = open_committer(f"{root}/unlocked", fs, storage, initialize=True)
    with pytest.raises(StoreIntegrityError, match="writer lock"):
        unlocked.gc()

    locked = create_retained_store(
        f"{root}/locked",
        f"{root}/locked-files",
        fs=fs,
        storage_options=storage.delta_storage_options(),
        writer="gc-test",
    )
    try:
        tracker = RetainedStepTracker(locked, "gc-run")
        tracker.create_attempt(
            StepStartRecord(
                step_run_id="a" * 32,
                step_number=0,
                step_name="pending",
                operation_class="synthetic.Op",
                params_json="{}",
                input_refs_json="{}",
                compute_backend="local",
                compute_options_json="{}",
                output_roles_json="[]",
                output_types_json="{}",
            )
        )
        with pytest.raises(StoreIntegrityError, match="pending or running"):
            locked.gc()
    finally:
        locked.close()


def test_gc_sweeps_orphans_and_temp_files_while_protecting_settled_and_failed_units(
    raw_backend_fs, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fs, storage, root = raw_backend_fs
    committer = create_retained_store(
        f"{root}/store",
        f"{root}/files",
        fs=fs,
        storage_options=storage.delta_storage_options(),
        writer="gc-test",
    )
    try:
        # 1. Completed step with real managed carriers.
        good_case, _ = admit_case(
            committer, tmp_path / "good", kind="file", unit_index=0
        )
        results, prepared, receipts = prepare_scientific(
            committer, good_case, step_run_id="1" * 32
        )
        commit_receipt(committer, receipts[0])
        publish_prepared_step(results, prepared)

        # 2. Failed unit whose boundary input must be protected for replay.
        failed_input = CSVArtifact.draft(b"failed\n1\n", "failed_in.csv", 1).finalize()
        fgraph = OccurrenceGraph(boundary_invocation="failed-boundary")
        fslot = fgraph.add_input("data", failed_input)
        fboundary = fgraph.project({}, {})
        committer.commit_failed_or_cancelled_units(
            [
                FailedUnitCommit(
                    unit_id="2" * 32,
                    pipeline_run_id="synthetic-pipeline",
                    step_run_id="3" * 32,
                    step_number=8,
                    unit_index=0,
                    status="failed",
                    match_key=None,
                    recipe_digest="r" * 64,
                    software_digest="s" * 64,
                    software_cacheable=True,
                    read_beyond_inputs=False,
                    input_roles=("data",),
                    output_roles=(),
                    error="boom",
                    boundary=fboundary,
                    assignment_id="4" * 32,
                    artifacts={fslot: failed_input},
                )
            ]
        )

        # 3. Orphaned uncommitted unit stopped after Phase 3 (distinct file bytes).
        from fixtures.retained_results import retained_case

        orphan_case = retained_case(
            tmp_path / "orphan", kind="file", content=b"orphan-only-carrier-bytes\n"
        )
        orphan_receipt = admit_prepared_case(committer, orphan_case, unit_index=1)
        with monkeypatch.context() as patch:
            _interrupt_after(patch, committer, "phase3_provenance", None)
            with pytest.raises(RuntimeError, match="interrupted controller"):
                commit_receipt(committer, orphan_receipt)

        # 4. Stray publication temp file under files_root.
        stray_tmp = Path(committer.files_root) / ".tmp-orphan-carrier"
        stray_tmp.parent.mkdir(parents=True, exist_ok=True)
        stray_tmp.write_bytes(b"stray")

        report = committer.gc(vacuum=False)
        assert report.removed_provenance_rows > 0
        assert report.removed_artifact_rows > 0
        assert report.removed_carrier_files == 1
        assert report.removed_temp_files == 1
        assert not stray_tmp.exists()

        # Completed unit and failed unit's input remain intact in the store.
        _assert_projections_match(
            RetainedReader(committer)
            .read_unit(receipts[0].delivery.delivery_id)
            .projection,
            good_case.projection,
        )
        indexed_ids = set(
            committer.scan_table(TablePath.ARTIFACT_INDEX)
            .select("artifact_id")
            .collect()["artifact_id"]
            .to_list()
        )
        assert failed_input.artifact_id in indexed_ids
        assert not any(
            art.artifact_id in indexed_ids for art in orphan_case.artifacts.values()
        )
    finally:
        committer.close()
