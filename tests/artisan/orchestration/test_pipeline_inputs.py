"""Submission snapshots preserve exact sources through delayed input resolution."""

from __future__ import annotations

import json
from concurrent.futures import CancelledError
from pathlib import Path

import pytest
from fixtures.candidate_outputs import (
    external_case,
    prepare_scientific,
    publish_prepared_step,
)
from fixtures.curator_steps import DynamicCurator, run_curator
from fixtures.output_references import SYNTHETIC_STORE, output_reference
from fixtures.retained_acceptance import commit_receipt
from fixtures.retained_results import retained_case

from artisan.errors import (
    ArtifactIntegrityError,
    PersistenceIntegrityError,
    StoreIntegrityError,
)
from artisan.execution.recording.commands import CommandRecorder
from artisan.orchestration.engine.current_outputs import read_current_step_outputs
from artisan.orchestration.engine.pipeline_inputs import (
    StoredInput,
    normalize_pipeline_inputs,
    resolve_step_inputs,
    resolve_stored_inputs,
)
from artisan.orchestration.engine.retained_step_results import StepUnitFailure
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.file_ref import FileRefArtifact
from artisan.schemas.artifact.metric import MetricArtifact
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.storage.core.retained_reader import AcceptedArtifact
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_store import create_retained_store


@pytest.fixture
def committer(tmp_path: Path) -> RetainedCommitter:
    storage = StorageConfig()
    return create_retained_store(
        str(tmp_path / "store"),
        str(tmp_path / "store" / "files"),
        fs=storage.filesystem(),
    )


def _record() -> StepStartRecord:
    return StepStartRecord(
        step_run_id="d" * 32,
        step_number=8,
        step_name="consume",
        operation_class="synthetic.Consume",
        params_json="{}",
        input_refs_json="{}",
        compute_backend="local",
        compute_options_json="{}",
        output_roles_json='["data"]',
        output_types_json='{"data":"any"}',
    )


def _pending(committer: RetainedCommitter) -> StepStartRecord:
    record = _record()
    RetainedStepTracker(committer, "synthetic-pipeline").create_attempt(record)
    return record


def _check() -> None:
    pass


def _source(
    committer: RetainedCommitter, tmp_path: Path
) -> tuple[AcceptedArtifact, ...]:
    results, prepared, receipts = prepare_scientific(
        committer, retained_case(tmp_path, kind="alias")
    )
    commit_receipt(committer, receipts[0])
    publish_prepared_step(results, prepared)
    return read_current_step_outputs(committer, prepared.step_run_id)[0].occurrences


def test_snapshot_binds_attempts_and_copies_all_caller_containers() -> None:
    reference = output_reference("a" * 32, artifact_type="csv")
    members = [reference, reference]
    inputs = {"data": members, "empty": []}
    frozen = normalize_pipeline_inputs(inputs, store_identity=SYNTHETIC_STORE)
    members.clear()
    inputs.clear()
    assert frozen.dependency_step_run_ids == ("a" * 32,)
    assert len(frozen.roles[0].members) == 2
    assert frozen.roles[1].members == ()
    assert (
        frozen.diagnostic_data()["data"]
        == [
            {
                "step_run_id": "a" * 32,
                "role": "data",
                "artifact_type": "csv",
            }
        ]
        * 2
    )


def test_explicit_empty_sequence_keeps_no_work_intent() -> None:
    absent = normalize_pipeline_inputs(None, store_identity=SYNTHETIC_STORE)
    assert normalize_pipeline_inputs({}, store_identity=SYNTHETIC_STORE) == absent
    empty = normalize_pipeline_inputs([], store_identity=SYNTHETIC_STORE)
    assert empty != absent
    assert empty.raw_paths == ()
    assert empty.diagnostic_data() == {"raw_paths": []}


def test_artifact_snapshot_and_diagnostics_never_include_content() -> None:
    artifact = MetricArtifact.draft(
        {"private_body": "do-not-record"}, "input.json"
    ).finalize()
    frozen = normalize_pipeline_inputs(
        {"data": [artifact]}, store_identity=SYNTHETIC_STORE
    )
    artifact.materialized_path = "later-mutation"
    copied = frozen.roles[0].members[0]
    assert isinstance(copied, Artifact)
    assert copied.materialized_path is None
    assert copied is not artifact
    assert "do-not-record" not in json.dumps(frozen.diagnostic_data())
    raw = normalize_pipeline_inputs(
        ["https://example.invalid/input?token=private-token"],
        store_identity=SYNTHETIC_STORE,
    )
    recorder = CommandRecorder()
    recorder.add_sensitive_data("private-token")
    assert "private-token" not in json.dumps(
        recorder.sanitize_json(raw.diagnostic_data())
    )


@pytest.mark.parametrize(
    "inputs", ["path.csv", ["file.csv", 1], {"data": "a" * 32}, {"data": ["not-an-id"]}]
)
def test_invalid_shapes_fail_without_storage_access(inputs: object) -> None:
    with pytest.raises(TypeError):
        normalize_pipeline_inputs(inputs, store_identity=SYNTHETIC_STORE)  # type: ignore[arg-type]


def test_reference_to_another_store_never_rebinds_to_local_attempt() -> None:
    other_store = SYNTHETIC_STORE.model_copy(update={"delta_root": "/other/delta"})
    with pytest.raises(ValueError, match="store"):
        normalize_pipeline_inputs(
            {"data": output_reference("a" * 32, store=other_store)},
            store_identity=SYNTHETIC_STORE,
        )


def test_exact_reference_expansion_preserves_duplicates_after_later_retry(
    committer: RetainedCommitter,
    tmp_path: Path,
) -> None:
    expected = _source(committer, tmp_path)
    reference = output_reference("a" * 32, store=committer.store_identity)
    frozen = normalize_pipeline_inputs(
        {"data": [reference, expected[0], reference], "empty": []},
        store_identity=committer.store_identity,
    )
    newer, new_prepared, _ = prepare_scientific(
        committer, retained_case(tmp_path, kind="alias"), step_run_id="b" * 32
    )
    publish_prepared_step(
        newer, new_prepared, failures={0: StepUnitFailure(error="failed retry")}
    )
    resolved = resolve_step_inputs(
        frozen,
        record=_pending(committer),
        committer=committer,
        storage=StorageConfig(),
        check_cancelled=_check,
    )
    assert [item.reference for item in resolved["data"]] == [
        item.reference for item in (*expected, expected[0], *expected)
    ]
    assert resolved["empty"] == ()


def test_failed_selected_attempt_does_not_fall_back_to_old_success(
    committer: RetainedCommitter,
    tmp_path: Path,
) -> None:
    _source(committer, tmp_path)
    failed, prepared, _ = prepare_scientific(
        committer, retained_case(tmp_path, kind="alias"), step_run_id="b" * 32
    )
    publish_prepared_step(
        failed, prepared, failures={0: StepUnitFailure(error="failure")}
    )
    frozen = normalize_pipeline_inputs(
        [output_reference(prepared.step_run_id, store=committer.store_identity)],
        store_identity=committer.store_identity,
    )
    resolved = resolve_stored_inputs(
        frozen,
        record=_pending(committer),
        committer=committer,
        storage=StorageConfig(),
        check_cancelled=_check,
    )
    assert resolved == {"_merged_streams": ()}


@pytest.mark.parametrize(("role", "kind"), [("missing", "any"), ("data", "metric")])
def test_exact_reference_rejects_wrong_role_or_type(
    committer: RetainedCommitter,
    tmp_path: Path,
    role: str,
    kind: str,
) -> None:
    _source(committer, tmp_path)
    frozen = normalize_pipeline_inputs(
        {
            "data": output_reference(
                "a" * 32, role=role, artifact_type=kind, store=committer.store_identity
            )
        },
        store_identity=committer.store_identity,
    )
    with pytest.raises((ValueError, StoreIntegrityError)):
        resolve_step_inputs(
            frozen,
            record=_pending(committer),
            committer=committer,
            storage=StorageConfig(),
            check_cancelled=_check,
        )


def test_registered_ids_remain_unscoped_while_typed_accepted_inputs_keep_producers(
    committer: RetainedCommitter,
    tmp_path: Path,
) -> None:
    accepted = _source(committer, tmp_path)[0]
    artifact_id = accepted.artifact.artifact_id
    assert artifact_id is not None
    frozen = normalize_pipeline_inputs(
        {"data": [artifact_id, accepted, artifact_id]},
        store_identity=committer.store_identity,
    )
    record = _pending(committer)
    scientific = resolve_step_inputs(
        frozen,
        record=record,
        committer=committer,
        storage=StorageConfig(),
        check_cancelled=_check,
    )["data"]
    assert isinstance(scientific[0], Artifact)
    assert isinstance(scientific[1], AcceptedArtifact)
    assert isinstance(scientific[2], Artifact)
    assert scientific[1].reference == accepted.reference
    curator = resolve_stored_inputs(
        frozen,
        record=record,
        committer=committer,
        storage=StorageConfig(),
        check_cancelled=_check,
    )["data"]
    assert [item.artifact_id for item in curator] == [artifact_id] * 3
    assert [item.producer for item in curator] == [None, accepted.reference, None]


def test_curator_bare_artifacts_require_matching_existing_registration(
    committer: RetainedCommitter,
    tmp_path: Path,
) -> None:
    accepted = _source(committer, tmp_path)[0]
    record = _pending(committer)
    frozen = normalize_pipeline_inputs(
        {"data": [accepted.artifact]}, store_identity=committer.store_identity
    )
    assert resolve_stored_inputs(
        frozen,
        record=record,
        committer=committer,
        storage=StorageConfig(),
        check_cancelled=_check,
    ) == {
        "data": (
            StoredInput(accepted.artifact.artifact_id, accepted.artifact.artifact_type),
        )
    }
    changed = type(accepted.artifact).from_row(
        {**accepted.artifact.to_row(), "origin_step_number": 99}
    )
    with pytest.raises(StoreIntegrityError, match="registered content"):
        resolve_stored_inputs(
            normalize_pipeline_inputs(
                {"data": [changed]}, store_identity=committer.store_identity
            ),
            record=record,
            committer=committer,
            storage=StorageConfig(),
            check_cancelled=_check,
        )
    absent = MetricArtifact.draft({"new": 1}, "new.json").finalize()
    snapshot = normalize_pipeline_inputs(
        {"data": [absent]}, store_identity=committer.store_identity
    )
    with pytest.raises(StoreIntegrityError, match="not found in store"):
        resolve_stored_inputs(
            snapshot,
            record=record,
            committer=committer,
            storage=StorageConfig(),
            check_cancelled=_check,
        )
    assert isinstance(
        resolve_step_inputs(
            snapshot,
            record=record,
            committer=committer,
            storage=StorageConfig(),
            check_cancelled=_check,
        )["data"][0],
        Artifact,
    )


def test_raw_paths_register_once_preserve_repeats_and_survive_source_deletion(
    committer: RetainedCommitter,
    tmp_path: Path,
) -> None:
    path = tmp_path / "raw.csv"
    path.write_bytes(b"value\n1\n")
    paths = [str(path), str(path)]
    frozen = normalize_pipeline_inputs(paths, store_identity=committer.store_identity)
    paths.clear()
    record = _pending(committer)

    def delete_after_registration() -> None:
        if not committer.scan_table(TablePath.ARTIFACT_INDEX).collect().is_empty():
            path.unlink(missing_ok=True)

    resolved = resolve_step_inputs(
        frozen,
        record=record,
        committer=committer,
        storage=StorageConfig(),
        check_cancelled=delete_after_registration,
    )
    assert len(resolved["file"]) == 2
    first, second = resolved["file"]
    assert isinstance(first, FileRefArtifact)
    assert isinstance(second, FileRefArtifact)
    assert first.artifact_id == second.artifact_id
    assert first.read_content() == b"value\n1\n"
    assert not path.exists()


def test_post_registration_cancellation_stops_before_input_admission(
    committer: RetainedCommitter,
    tmp_path: Path,
) -> None:
    path = tmp_path / "raw.csv"
    path.write_bytes(b"x\n1\n")
    frozen = normalize_pipeline_inputs(
        [str(path)], store_identity=committer.store_identity
    )
    record = _pending(committer)

    def stop() -> None:
        if not committer.scan_table(TablePath.ARTIFACT_INDEX).collect().is_empty():
            raise CancelledError()

    with pytest.raises(CancelledError):
        resolve_stored_inputs(
            frozen,
            record=record,
            committer=committer,
            storage=StorageConfig(),
            check_cancelled=stop,
        )
    assert (
        RetainedStepTracker(committer, "").current_state(record.step_run_id).status
        == StepStatus.PENDING
    )
    assert not committer.scan_table(TablePath.ARTIFACT_INDEX).collect().is_empty()


def test_resolution_requires_durable_pending_before_raw_file_access(
    committer: RetainedCommitter,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def forbidden(*args: object, **kwargs: object) -> None:
        pytest.fail("Raw input read before pending")

    monkeypatch.setattr(
        "artisan.orchestration.engine.pipeline_inputs.register_raw_inputs", forbidden
    )
    with pytest.raises(PersistenceIntegrityError, match="Unknown step"):
        resolve_step_inputs(
            normalize_pipeline_inputs(
                ["missing.csv"], store_identity=committer.store_identity
            ),
            record=_record(),
            committer=committer,
            storage=StorageConfig(),
            check_cancelled=_check,
        )


def test_registered_external_creator_input_checks_the_entire_selected_carrier(
    committer: RetainedCommitter,
    tmp_path: Path,
) -> None:
    results, prepared, receipts = prepare_scientific(
        committer, external_case(tmp_path / "source", appendable=True)
    )
    commit_receipt(committer, receipts[0])
    publish_prepared_step(results, prepared)
    accepted = read_current_step_outputs(committer, prepared.step_run_id)[
        0
    ].occurrences[0]
    artifact_id = accepted.artifact.artifact_id
    assert artifact_id is not None
    carrier = Path(accepted.artifact.external_path)
    carrier.write_bytes(carrier.read_bytes().replace(b'"value": 2', b'"value": 9'))
    frozen = normalize_pipeline_inputs(
        {"data": [artifact_id]}, store_identity=committer.store_identity
    )
    record = _pending(committer)
    assert resolve_stored_inputs(
        frozen,
        record=record,
        committer=committer,
        storage=StorageConfig(),
        check_cancelled=_check,
    ) == {"data": (StoredInput(artifact_id, accepted.artifact.artifact_type),)}
    with pytest.raises(ArtifactIntegrityError):
        resolve_step_inputs(
            frozen,
            record=record,
            committer=committer,
            storage=StorageConfig(),
            check_cancelled=_check,
        )


def test_successful_dynamic_empty_source_does_not_invent_a_missing_role(
    committer: RetainedCommitter,
) -> None:
    source = run_curator(
        committer, DynamicCurator, params={"empty": True}, step_number=7
    )
    frozen = normalize_pipeline_inputs(
        {
            "data": output_reference(
                source.step_run_id, role="invented", store=committer.store_identity
            )
        },
        store_identity=committer.store_identity,
    )
    with pytest.raises(ValueError, match="no output role"):
        resolve_stored_inputs(
            frozen,
            record=_pending(committer),
            committer=committer,
            storage=StorageConfig(),
            check_cancelled=_check,
        )


def test_repeated_attempt_references_each_check_their_declared_type(
    committer: RetainedCommitter,
    tmp_path: Path,
) -> None:
    _source(committer, tmp_path)
    frozen = normalize_pipeline_inputs(
        {
            "data": [
                output_reference("a" * 32, store=committer.store_identity),
                output_reference(
                    "a" * 32, artifact_type="metric", store=committer.store_identity
                ),
            ]
        },
        store_identity=committer.store_identity,
    )
    with pytest.raises(StoreIntegrityError, match="type"):
        resolve_step_inputs(
            frozen,
            record=_pending(committer),
            committer=committer,
            storage=StorageConfig(),
            check_cancelled=_check,
        )


def test_ingest_dict_raw_paths_and_pathlike_normalize_equivalently(
    tmp_path: Path,
) -> None:
    from typing import ClassVar

    from artisan.operations.base import OperationDefinition
    from artisan.operations.curator import IngestCSV, IngestFiles, Merge
    from artisan.orchestration.engine.pipeline_inputs import (
        complete_pipeline_inputs,
        raw_path_input_role,
        validate_pipeline_input_contract,
    )
    from artisan.schemas import ArtifactTypes, InputSpec

    class _CustomFileRefCurator(OperationDefinition):
        name: ClassVar[str] = "_test_custom_file_ref_curator"
        inputs: ClassVar[dict[str, InputSpec]] = {
            "source": InputSpec(artifact_type=ArtifactTypes.FILE_REF, required=True)
        }
        outputs: ClassVar[dict] = {}

        def execute_curator(self, inputs, step_number, artifact_store):
            raise NotImplementedError

    class _SubIngest(IngestFiles):
        name: ClassVar[str] = "_test_sub_ingest"
        outputs: ClassVar[dict] = {}

        def execute_curator(self, inputs, step_number, artifact_store):
            raise NotImplementedError

    class _BytesPath:
        def __fspath__(self) -> bytes:
            return b"/tmp/bad.csv"

    try:
        assert raw_path_input_role(IngestCSV) == "file"
        assert raw_path_input_role(_SubIngest) == "file"
        assert raw_path_input_role(_CustomFileRefCurator) == "source"
        assert raw_path_input_role(Merge) is None

        p1 = tmp_path / "a.csv"
        p2 = tmp_path / "b.csv"
        seq_frozen = normalize_pipeline_inputs(
            [str(p1), p2], store_identity=SYNTHETIC_STORE, raw_path_role="file"
        )
        dict_frozen = normalize_pipeline_inputs(
            {"file": [str(p1), p2]},
            store_identity=SYNTHETIC_STORE,
            raw_path_role="file",
        )
        assert dict_frozen == seq_frozen
        assert dict_frozen.raw_paths == (str(p1), str(p2))
        assert dict_frozen.raw_path_role == "file"
        assert dict_frozen.diagnostic_data() == {"raw_paths": [str(p1), str(p2)]}

        # Custom role preserved through complete_pipeline_inputs and top-level sequences
        custom_dict = normalize_pipeline_inputs(
            {"source": [p1]},
            store_identity=SYNTHETIC_STORE,
            raw_path_role="source",
        )
        custom_seq = normalize_pipeline_inputs(
            [p1],
            store_identity=SYNTHETIC_STORE,
            raw_path_role="source",
        )
        assert custom_dict == custom_seq
        assert custom_dict.raw_path_role == "source"
        completed = complete_pipeline_inputs(
            custom_dict,
            {"source": InputSpec(artifact_type=ArtifactTypes.FILE_REF, required=True)},
        )
        assert completed.raw_path_role == "source"
        assert completed.raw_paths == (str(p1),)

        # Empty list under dict role produces empty raw_paths (skip intent)
        empty_dict = normalize_pipeline_inputs(
            {"file": []}, store_identity=SYNTHETIC_STORE, raw_path_role="file"
        )
        assert empty_dict.raw_paths == ()
        assert empty_dict.raw_path_role == "file"

        # Registered hex IDs and OutputReference remain role inputs (not raw paths)
        hex_id = "a" * 32
        hex_frozen = normalize_pipeline_inputs(
            {"file": [hex_id]}, store_identity=SYNTHETIC_STORE, raw_path_role="file"
        )
        assert hex_frozen.raw_paths is None
        assert hex_frozen.roles[0].members == (hex_id,)

        ref = output_reference("b" * 32, role="files", artifact_type="file_ref")
        ref_frozen = normalize_pipeline_inputs(
            {"file": ref}, store_identity=SYNTHETIC_STORE, raw_path_role="file"
        )
        assert ref_frozen.raw_paths is None
        assert ref_frozen.roles[0].members == (ref,)

        # Reject bare string/Path, PathLike[bytes], mixed raw+ref/id, wrong role
        with pytest.raises(TypeError, match="Wrap single file paths in a list"):
            normalize_pipeline_inputs(
                {"file": str(p1)}, store_identity=SYNTHETIC_STORE, raw_path_role="file"
            )
        with pytest.raises(TypeError, match="Wrap single file paths in a list"):
            normalize_pipeline_inputs(
                {"file": p1}, store_identity=SYNTHETIC_STORE, raw_path_role="file"
            )
        with pytest.raises(TypeError):
            normalize_pipeline_inputs(
                p1,
                store_identity=SYNTHETIC_STORE,
                raw_path_role="file",  # type: ignore[arg-type]
            )
        with pytest.raises(TypeError):
            normalize_pipeline_inputs(
                {"file": [_BytesPath()]},  # type: ignore[list-item]
                store_identity=SYNTHETIC_STORE,
                raw_path_role="file",
            )
        with pytest.raises(TypeError):
            normalize_pipeline_inputs(
                [_BytesPath()],  # type: ignore[list-item]
                store_identity=SYNTHETIC_STORE,
                raw_path_role="file",
            )
        with pytest.raises(TypeError, match="cannot mix raw file paths"):
            normalize_pipeline_inputs(
                {"file": [str(p1), ref]},
                store_identity=SYNTHETIC_STORE,
                raw_path_role="file",
            )
        with pytest.raises(TypeError, match="cannot mix raw file paths"):
            normalize_pipeline_inputs(
                {"file": [str(p1), hex_id]},
                store_identity=SYNTHETIC_STORE,
                raw_path_role="file",
            )
        with pytest.raises(TypeError):
            normalize_pipeline_inputs(
                {"wrong": [str(p1)]},
                store_identity=SYNTHETIC_STORE,
                raw_path_role="file",
            )

        # Dynamic-input curators (Merge) never raise KeyError on raw-path contracts
        # and reject dict raw-path inputs; non-FILE_REF declared roles reject raw paths
        validate_pipeline_input_contract(seq_frozen, {}, runtime_defined_inputs=True)
        with pytest.raises(TypeError):
            normalize_pipeline_inputs(
                {"file": [str(p1)]},
                store_identity=SYNTHETIC_STORE,
                raw_path_role=raw_path_input_role(Merge),
            )
        with pytest.raises(ValueError, match="Raw file paths are not accepted"):
            validate_pipeline_input_contract(
                seq_frozen,
                {"file": InputSpec(artifact_type=ArtifactTypes.CSV)},
                runtime_defined_inputs=False,
            )
    finally:
        OperationDefinition._registry.pop("_test_custom_file_ref_curator", None)
        OperationDefinition._registry.pop("_test_sub_ingest", None)
