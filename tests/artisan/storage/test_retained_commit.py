"""Controller winner eligibility and exact retained effects survive process death."""

from __future__ import annotations

import itertools
import json
import shutil
from pathlib import Path

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from deltalake import DeltaTable
from fixtures.retained_acceptance import (
    admit_case,
    admit_prepared_case,
    boundary_projection,
    open_committer,
    stop_controller,
    verify_each_producer,
)
from fixtures.retained_results import RetainedCase, _derive, boundary_artifact

from artisan.errors import StoreIntegrityError
from artisan.execution.lineage.graph import OccurrenceGraph
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.assignment import (
    AssignmentIdentity,
    DeliveryIdentity,
    SuccessfulDelivery,
)
from artisan.schemas.provenance.projection import (
    AcceptedOccurrence,
    BoundaryInputAttribution,
)
from artisan.schemas.specs.output_spec import OutputSpec
from artisan.storage.core.assignment_schema import ASSIGNMENT_DECISIONS_PATH
from artisan.storage.core.projection_schemas import PROJECTION_TABLES
from artisan.storage.io import retained_commit
from artisan.storage.io.admission import publish_admission
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_effects import (
    read_retained_plan,
    retained_plan_directory,
)
from artisan.storage.io.retained_plan import retained_plan_digest
from artisan.storage.io.retained_seal import stage_retained_result
from artisan.utils.hashing import canonical_json_bytes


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
    plan = committer.accept(receipt)
    assert committer.accepted_projection(receipt) == case.projection
    assert not fs.exists(receipt.seal_uri)
    reopened = open_committer(committer.delta_root, fs, storage)
    assert reopened.recover(receipt.delivery.attempt.assignment) == plan
    assert reopened.accepted_projection(receipt) == case.projection
    if kind in {"file", "appendable"}:
        assert len(plan.carriers) == 1
        locations = pl.read_delta(
            f"{committer.delta_root}/{TablePath.ARTIFACT_LOCATIONS.value}",
            storage_options=storage.delta_storage_options(),
        )
        assert locations.height == 2
        for path in locations["uri"]:
            assert fs.exists(path)


@pytest.mark.parametrize("already_complete", [False, True])
def test_retained_cleanup_failure_preserves_verified_result_and_retry(
    raw_backend_fs,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    already_complete: bool,
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    case, receipt = admit_case(committer, tmp_path / "worker")
    assignment = receipt.delivery.attempt.assignment
    if already_complete:
        original = committer.accept(receipt, preserve_staging=True)
        assert fs.exists(receipt.seal_uri)

    remove = fs.rm

    def fail_seal_removal(path: str) -> None:
        if path == receipt.seal_uri:
            msg = f"denied {path}"
            raise PermissionError(msg)
        remove(path)

    with (
        monkeypatch.context() as patch,
        caplog.at_level("WARNING", logger=retained_commit.__name__),
    ):
        patch.setattr(retained_commit.logger, "handlers", [caplog.handler])
        patch.setattr(fs, "rm", fail_seal_removal)
        plan = committer.accept(receipt)

    if already_complete:
        assert plan == original
    assert fs.exists(receipt.seal_uri)
    assert "PermissionError" in caplog.text
    assert receipt.delivery.delivery_id in caplog.text
    assert receipt.seal_uri not in caplog.text

    paths = (
        ASSIGNMENT_DECISIONS_PATH,
        TablePath.LOGICAL_COMMITS.value,
        *(table.table_path for table in plan.tables),
    )

    def versions() -> tuple[int, ...]:
        return tuple(
            DeltaTable(
                f"{committer.delta_root}/{path}",
                storage_options=committer.storage_options,
            ).version()
            for path in paths
        )

    before = versions()
    reopened = open_committer(committer.delta_root, fs, storage)
    assert reopened.accepted_projection(receipt) == case.projection
    assert reopened.recover(assignment) == plan
    assert not fs.exists(receipt.seal_uri)
    assert versions() == before


def test_retained_cleanup_rejects_seal_for_another_delivery(
    raw_backend_fs, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    _, receipt = admit_case(committer, tmp_path / "worker")
    committer.accept(receipt, preserve_staging=True)
    with fs.open(receipt.seal_uri, "rb") as stream:
        manifest = json.load(stream)
    other = DeliveryIdentity.new(receipt.delivery.attempt)
    manifest["completion"]["delivery"] = other.model_dump(mode="json")
    with fs.open(receipt.seal_uri, "wb") as stream:
        stream.write(canonical_json_bytes(manifest))

    monkeypatch.setattr(
        retained_commit, "compute_content_digest", lambda _: receipt.seal_digest
    )
    with pytest.raises(StoreIntegrityError, match="Cleanup seal belongs to another"):
        committer.accept(receipt)
    assert fs.exists(receipt.seal_uri)


@pytest.mark.parametrize("claim_first", [False, True])
def test_retained_commit_uses_same_winner_eligibility_for_cancelled_recovery(
    raw_backend_fs, tmp_path: Path, claim_first: bool, monkeypatch
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    case, receipt = admit_case(committer, tmp_path / "worker")
    if claim_first:

        def stop(boundary, *_):
            if boundary == "claimed":
                msg = "stopped after claim"
                raise RuntimeError(msg)

        monkeypatch.setattr(committer, "_checkpoint", stop)
        with pytest.raises(RuntimeError, match="stopped after claim"):
            committer.accept(receipt)
    committer.journal.cancel(
        receipt.delivery.attempt, reason="test cancellation", kind="failure"
    )
    reopened = open_committer(committer.delta_root, fs, storage)
    if claim_first:
        reopened.recover(receipt.delivery.attempt.assignment)
        assert reopened.accepted_projection(receipt) == case.projection
    else:
        with pytest.raises(StoreIntegrityError, match="ineligible|cancel|winner"):
            reopened.accept(receipt)
        with pytest.raises(StoreIntegrityError, match="orphan seals"):
            reopened.recover(receipt.delivery.attempt.assignment)


def test_retained_commit_rejects_redelivery_and_preserves_independent_units(
    raw_backend_fs, tmp_path: Path
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    case, receipt = admit_case(committer, tmp_path / "first")
    other_case, independent = admit_case(committer, tmp_path / "second", unit_index=1)
    redelivery = stage_retained_result(
        f"{committer.delta_root}/staging",
        SuccessfulDelivery(
            delivery=DeliveryIdentity.new(receipt.delivery.attempt),
            computation_complete=True,
            cleanup_complete=True,
            read_beyond_inputs=False,
        ),
        case.projection,
        case.artifacts,
        fs=fs,
    )
    with pytest.raises(StoreIntegrityError, match="orphan seals"):
        committer.recover(receipt.delivery.attempt.assignment)
    assert committer.journal.state(receipt.delivery.attempt.assignment).winner is None
    committer.accept(receipt)
    with pytest.raises(StoreIntegrityError, match="Another delivery"):
        committer.accept(redelivery)
    committer.accept(independent)
    assert committer.accepted_projection(independent) == other_case.projection
    assert committer.accepted_projection(receipt) == case.projection


def test_retained_commit_rejects_obsolete_delivery_before_replacement_acceptance(
    raw_backend_fs, tmp_path: Path
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    case, obsolete = admit_case(committer, tmp_path / "worker")
    replacement = admit_prepared_case(committer, case, generation=1)
    with pytest.raises(StoreIntegrityError, match="current admitted"):
        committer.accept(obsolete)
    with pytest.raises(StoreIntegrityError, match="orphan seals"):
        committer.recover(obsolete.delivery.attempt.assignment)
    committer.accept(replacement)
    assert committer.accepted_projection(replacement) == case.projection


def test_recovery_rejects_self_consistent_replacement_of_unapplied_plan(
    raw_backend_fs, tmp_path: Path, monkeypatch
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    _, receipt = admit_case(committer, tmp_path / "worker")

    def stop(boundary, *_):
        if boundary == "plan":
            msg = "stopped after plan"
            raise RuntimeError(msg)

    monkeypatch.setattr(committer, "_checkpoint", stop)
    with pytest.raises(RuntimeError, match="stopped after plan"):
        committer.accept(receipt)
    path = f"{retained_plan_directory(committer.delta_root, receipt.delivery.attempt.assignment)}/plan.json"
    with fs.open(path, "rb") as stream:
        payload = json.load(stream)
    payload["step_number"] = 99
    payload["plan_digest"] = retained_plan_digest(
        {key: value for key, value in payload.items() if key != "plan_digest"}
    )
    with fs.open(path, "wb") as stream:
        stream.write(canonical_json_bytes(payload))
    reopened = open_committer(committer.delta_root, fs, storage)
    with pytest.raises(StoreIntegrityError, match="Conflicting immutable"):
        reopened.recover(receipt.delivery.attempt.assignment)
    controls = pl.read_delta(
        f"{committer.delta_root}/{TablePath.LOGICAL_COMMITS.value}",
        storage_options=storage.delta_storage_options(),
    )
    assert controls.is_empty()


@pytest.mark.parametrize("mutation", ["carrier", "origin", "files-root"])
def test_accepted_retained_projection_rejects_changed_managed_evidence(
    raw_backend_fs, tmp_path: Path, mutation: str
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    _, receipt = admit_case(committer, tmp_path / "worker")
    plan = committer.accept(receipt)
    if mutation == "carrier":
        with fs.open(
            f"{committer.files_root}/{plan.carriers[0].relative_path}", "wb"
        ) as stream:
            stream.write(b"changed")
    elif mutation == "origin":
        path = f"{committer.delta_root}/{TablePath.ARTIFACT_INDEX.value}"
        frame = pl.read_delta(path, storage_options=storage.delta_storage_options())
        frame.with_columns(
            pl.lit(99, dtype=pl.Int32).alias("origin_step_number")
        ).write_delta(
            path, mode="overwrite", storage_options=storage.delta_storage_options()
        )
    else:
        committer.files_root = f"{root}/wrong-files"
    with pytest.raises(StoreIntegrityError, match="origin|carrier|files root"):
        committer.accepted_projection(receipt)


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
    committer.accept(receipt)
    assert committer.accepted_projection(receipt) == case.projection
    assert case.projection.exports[0].occurrences == (second, first, second)

    consuming = OccurrenceGraph(boundary_invocation="next-boundary")
    slots = [consuming.add_input("data", artifact) for _ in range(2)]
    attribution = tuple(
        BoundaryInputAttribution(
            boundary=slot,
            producer=AcceptedOccurrence(
                delivery_id=receipt.delivery.delivery_id,
                seal_digest=receipt.seal_digest,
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
    committer.accept(next_receipt)
    projected = committer.accepted_projection(next_receipt)
    assert projected == next_case.projection
    assert projected.input_attribution == attribution
    wrong = attribution[0].producer.model_copy(update={"seal_digest": "0" * 32})
    with pytest.raises(StoreIntegrityError, match="did not accept its result"):
        verify_each_producer(committer)(wrong, projected.occurrences[0])


def test_selected_producer_uses_fresh_controls_with_stale_directory_listing(
    raw_backend_fs, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    fs, storage, root = raw_backend_fs
    writer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    _, first = admit_case(writer, tmp_path / "first", kind="alias")
    writer.accept(first)
    worker = open_committer(writer.delta_root, fs, storage)
    pattern = f"{worker.delta_root}/_artisan/retained-commits/*/plan.json"
    cached_paths = fs.glob(pattern)
    fs_type = type(fs)
    original_glob = fs_type.glob

    def stale_glob(self: object, path: str, **kwargs: object) -> list[str]:
        return cached_paths if path == pattern else original_glob(self, path, **kwargs)

    with worker._read_snapshot() as old_read:
        case, second = admit_case(
            writer, tmp_path / "second", kind="alias", unit_index=1
        )
        writer.accept(second)
        occurrence = case.projection.occurrences[0]
        producer = AcceptedOccurrence(
            delivery_id=second.delivery.delivery_id,
            seal_digest=second.seal_digest,
            accepted_by=second.delivery.attempt.assignment,
            address=occurrence.address,
        )
        monkeypatch.setattr(fs_type, "glob", stale_glob)
        with pytest.raises(StoreIntegrityError, match="did not accept its result"):
            worker._verify_producer(producer, occurrence, _read=old_read)
        verify_each_producer(worker)(producer, occurrence)


@pytest.mark.parametrize("mutation", ["missing", "tampered"])
def test_selected_producer_rejects_changed_controller_plan(
    raw_backend_fs, tmp_path: Path, mutation: str
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    case, receipt = admit_case(committer, tmp_path / "worker", kind="alias")
    committer.accept(receipt)
    path = (
        retained_plan_directory(
            committer.delta_root, receipt.delivery.attempt.assignment
        )
        + "/plan.json"
    )
    if mutation == "missing":
        fs.rm(path)
    else:
        with fs.open(path, "rb") as stream:
            payload = json.load(stream)
        payload["step_number"] = 99
        payload["plan_digest"] = retained_plan_digest(
            {key: value for key, value in payload.items() if key != "plan_digest"}
        )
        with fs.open(path, "wb") as stream:
            stream.write(canonical_json_bytes(payload))
    occurrence = case.projection.occurrences[0]
    producer = AcceptedOccurrence(
        delivery_id=receipt.delivery.delivery_id,
        seal_digest=receipt.seal_digest,
        accepted_by=receipt.delivery.attempt.assignment,
        address=occurrence.address,
    )
    with pytest.raises((FileNotFoundError, StoreIntegrityError)):
        verify_each_producer(committer)(producer, occurrence)


_CRASHES = [
    ("claimed", None),
    ("plan", None),
    ("carrier", None),
    ("planned", None),
    ("table", "artifacts/csvs"),
    ("table", TablePath.ARTIFACT_INDEX.value),
    ("table", TablePath.ARTIFACT_LOCATIONS.value),
    *(("table", table.table_path) for table in PROJECTION_TABLES),
    ("complete", None),
    ("cleanup", None),
]


@pytest.mark.parametrize(("boundary", "table_path"), _CRASHES)
def test_controller_process_death_recovers_only_claimed_exact_effects(
    raw_backend_fs, tmp_path: Path, boundary: str, table_path: str | None
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    scratch = tmp_path / "worker"
    case, receipt = admit_case(committer, scratch)
    shutil.rmtree(scratch)
    stop_controller(committer, [receipt], storage, boundary, table_path)
    if boundary == "claimed":
        assert (
            read_retained_plan(
                committer.delta_root, receipt.delivery.attempt.assignment, fs
            )
            is None
        )
    reopened = open_committer(committer.delta_root, fs, storage)
    plan = reopened.recover(receipt.delivery.attempt.assignment)
    assert reopened.accepted_projection(receipt) == case.projection
    assert reopened.recover(receipt.delivery.attempt.assignment) == plan


def _interrupt_after(
    monkeypatch: pytest.MonkeyPatch,
    committer: RetainedCommitter,
    boundary: str,
    table_path: str | None,
) -> None:
    def stop(reached: str, _receipt: object, reached_table: str | None) -> None:
        if (reached, reached_table if boundary == "table" else None) == (
            boundary,
            table_path,
        ):
            msg = "interrupted controller"
            raise RuntimeError(msg)

    monkeypatch.setattr(committer, "_checkpoint", stop)


def _duplicate_artifact_rows(committer: RetainedCommitter) -> dict[str, int]:
    duplicates = {}
    for path, key in {
        "artifacts/csvs": ["artifact_id"],
        TablePath.ARTIFACT_INDEX.value: ["artifact_id"],
        TablePath.ARTIFACT_LOCATIONS.value: ["artifact_id", "uri"],
    }.items():
        rows = pl.read_delta(
            f"{committer.delta_root}/{path}",
            storage_options=committer.storage_options,
        )
        duplicates[path] = rows.height - rows.select(key).unique().height
    return duplicates


@pytest.mark.parametrize(
    ("boundary", "table_path"),
    [crash for crash in _CRASHES if crash[0] not in {"complete", "cleanup"}],
)
def test_interrupted_commit_recovers_after_equal_content_was_committed_again(
    raw_backend_fs,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    boundary: str,
    table_path: str | None,
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    case, interrupted = admit_case(committer, tmp_path / "worker")
    repeated = admit_prepared_case(committer, case, unit_index=1)
    with monkeypatch.context() as patch:
        _interrupt_after(patch, committer, boundary, table_path)
        with pytest.raises(RuntimeError, match="interrupted controller"):
            committer.accept(interrupted)

    controller = open_committer(committer.delta_root, fs, storage)
    controller.accept(repeated)
    assert controller.accepted_projection(repeated) == case.projection

    assignment = interrupted.delivery.attempt.assignment
    for stopped_table in [path for state, path in _CRASHES if state == "table"]:
        controller = open_committer(committer.delta_root, fs, storage)
        with monkeypatch.context() as patch:
            _interrupt_after(patch, controller, "table", stopped_table)
            with pytest.raises(RuntimeError, match="interrupted controller"):
                controller.recover(assignment)
    controller = open_committer(committer.delta_root, fs, storage)
    controller.recover(assignment)
    assert set(_duplicate_artifact_rows(controller).values()) == {0}
    for receipt in (interrupted, repeated):
        assert controller.accepted_projection(receipt) == case.projection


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
    last_artifact_table = [path for state, path in _CRASHES if state == "table"][-1]
    for receipt, table_path in zip(
        receipts,
        ("artifacts/csvs", TablePath.ARTIFACT_INDEX.value, last_artifact_table),
        strict=True,
    ):
        controller = open_committer(committer.delta_root, fs, storage)
        with monkeypatch.context() as patch:
            _interrupt_after(patch, controller, "table", table_path)
            with pytest.raises(RuntimeError, match="interrupted controller"):
                controller.accept(receipt)

    controller = open_committer(committer.delta_root, fs, storage)
    for position in order:
        controller.recover(receipts[position].delivery.attempt.assignment)
    assert set(_duplicate_artifact_rows(controller).values()) == {0}
    for receipt in receipts:
        assert controller.accepted_projection(receipt) == case.projection


@pytest.mark.parametrize("mutation", ["carrier", "table"])
def test_producer_changed_between_two_admissions_is_refused(
    raw_backend_fs, tmp_path: Path, mutation: str
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    case, receipt = admit_case(committer, tmp_path / "worker")
    plan = committer.accept(receipt)
    address, produced = next(
        (address, artifact)
        for address, artifact in case.artifacts.items()
        if artifact.artifact_type == "file_ref"
    )
    producer = AcceptedOccurrence(
        delivery_id=receipt.delivery.delivery_id,
        seal_digest=receipt.seal_digest,
        accepted_by=receipt.delivery.attempt.assignment,
        address=address,
    )

    def admit(unit_index: int) -> None:
        graph = OccurrenceGraph(boundary_invocation=f"consumer-{unit_index}")
        source = graph.add_input("data", produced)
        boundary = graph.project(
            {"data": [source]},
            {"data": OutputSpec()},
            input_attribution=(
                BoundaryInputAttribution(boundary=source, producer=producer),
            ),
        )
        consumer = RetainedCase(boundary, {source: produced}, {})
        publish_admission(
            consumer.completion().delivery.attempt.model_copy(
                update={
                    "assignment": AssignmentIdentity(
                        step_run_id="b" * 32, unit_index=unit_index
                    )
                }
            ),
            consumer.recipe,
            boundary_projection(consumer),
            consumer.boundary,
            step_number=8,
            delta_root=committer.delta_root,
            files_root=committer.files_root,
            fs=fs,
            verify_producer=committer.producer_verifier([producer]),
        )

    admit(0)
    if mutation == "carrier":
        with fs.open(
            f"{committer.files_root}/{plan.carriers[0].relative_path}", "wb"
        ) as stream:
            stream.write(b"changed")
    else:
        configs = ArtifactTypeDef.get("config").table_path
        table = f"{committer.delta_root}/{configs}"
        (data_file,) = fs.glob(f"{table}/**/*.parquet")
        with fs.open(data_file, "rb") as stream:
            stored = pq.read_table(stream)
        index = stored.schema.get_field_index("content")
        field = stored.schema.field(index)
        changed = pa.array([b"{}"] * stored.num_rows, field.type)
        with fs.open(data_file, "wb") as stream:
            pq.write_table(stored.set_column(index, field, changed), stream)
    with pytest.raises(StoreIntegrityError, match="carrier|conflicting"):
        admit(1)


def test_producer_verifier_refuses_a_producer_it_was_not_given(
    raw_backend_fs, tmp_path: Path
) -> None:
    fs, storage, root = raw_backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    case, receipt = admit_case(committer, tmp_path / "worker", kind="alias")
    committer.accept(receipt)
    occurrence = case.projection.occurrences[0]
    producer = AcceptedOccurrence(
        delivery_id=receipt.delivery.delivery_id,
        seal_digest=receipt.seal_digest,
        accepted_by=receipt.delivery.attempt.assignment,
        address=occurrence.address,
    )
    committer.producer_verifier([producer])(producer, occurrence)
    with pytest.raises(StoreIntegrityError, match="absent or disagrees"):
        committer.producer_verifier([])(producer, occurrence)


@pytest.mark.parametrize("payload", [b"{broken", b"{}"])
def test_read_retained_plan_wraps_malformed_json_as_store_integrity_error(
    tmp_path: Path, payload: bytes
) -> None:
    from fsspec.implementations.local import LocalFileSystem

    assignment_id = "a" * 32
    plan_path = tmp_path / "_artisan" / "retained-commits" / assignment_id / "plan.json"
    plan_path.parent.mkdir(parents=True)
    plan_path.write_bytes(payload)

    with pytest.raises(StoreIntegrityError, match="Retained plan is malformed"):
        read_retained_plan(str(tmp_path), assignment_id, LocalFileSystem())
