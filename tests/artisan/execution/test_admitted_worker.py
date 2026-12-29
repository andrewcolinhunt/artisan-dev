"""Workers consume immutable admissions and localize complete managed carriers."""

from __future__ import annotations

import shutil
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, replace
from enum import StrEnum
from pathlib import Path
from typing import Any, ClassVar, Literal

import polars as pl
import pytest
from fixtures.retained_acceptance import open_committer, verify_each_producer
from fixtures.retained_inspection import commit_inspection_attempt
from fixtures.retained_results import retained_case
from fsspec import AbstractFileSystem
from fsspec.implementations.local import LocalFileSystem

from artisan.composites.base.compiled import CompiledPlan
from artisan.composites.base.compiler import compile_definition
from artisan.errors import ArtifactIntegrityError, StoreIntegrityError
from artisan.execution.admission_localization import localize_admission
from artisan.execution.admitted_worker import execute_staged_assignment
from artisan.execution.assignment import Assignment
from artisan.execution.assignment_transport import (
    AdmittedAssignment,
    AssignmentDispatch,
    WorkerExecutionContext,
)
from artisan.execution.composition import ExecuteAdapter
from artisan.execution.compute.local import LocalExecuteRouter
from artisan.execution.exceptions import AssignmentExecutionError
from artisan.execution.lineage.graph import OccurrenceGraph
from artisan.execution.recording.delivery_diagnostics import (
    publish_delivery_diagnostics,
    read_delivery_diagnostics,
)
from artisan.execution.recording.retained_replay import (
    read_replay_configuration,
    record_replay_configuration,
)
from artisan.execution.worker_reply import capture_delivery_diagnostics_slot
from artisan.operations.base import OperationDefinition
from artisan.schemas import (
    Artifact,
    ArtifactResult,
    ArtifactTypeDef,
    ArtifactTypes,
    FileRefArtifact,
    InputSpec,
    OutputSpec,
)
from artisan.schemas.artifact.external import copy_verified_file, verify_complete_file
from artisan.schemas.execution.assignment import AssignmentAttempt, AssignmentIdentity
from artisan.schemas.execution.delivery_diagnostics import DeliveryDiagnostics
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.specs.input_models import (
    ExecuteInput,
    PostprocessInput,
    PreprocessInput,
)
from artisan.storage import ArtifactStore
from artisan.storage.io.admission import (
    CapturedAdmission,
    capture_admission,
    load_staged_admission,
    publish_admission,
)
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_store import create_retained_store
from artisan.utils.command_supervisor import CommandOwnershipError
from artisan.utils.hashing import compute_content_digest
from artisan.utils.log_paths import failure_log_relative_path
from artisan.utils.path import uri_join, uri_parent

type Backend = tuple[AbstractFileSystem, StorageConfig, str]


@pytest.fixture
def backend_fs(tmp_path: Path) -> Backend:
    return LocalFileSystem(), StorageConfig(), str(tmp_path)


def _path(artifact: Artifact) -> Path:
    return Path(getattr(artifact, next(iter(artifact.LOCATOR_FIELDS))))


class _CopyCarrier(OperationDefinition):
    name = "admitted_copy_carrier"

    class InputRole(StrEnum):
        items = "items"

    class OutputRole(StrEnum):
        files = "files"

    inputs: ClassVar = {"items": InputSpec(artifact_type="any", materialize=False)}
    outputs: ClassVar = {
        "files": OutputSpec(
            artifact_type="file_ref", derives_from={"inputs": ["items"]}
        )
    }
    per_artifact_dispatch = False
    observed: ClassVar[list[Path]] = []

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        paths = [_path(artifact) for artifact in inputs.input_artifacts["items"]]
        self.observed.extend(paths)
        assert len(set(paths)) == 1
        return {"content": paths[0].read_bytes()}

    def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
        assert inputs.files_dir is not None
        path = Path(inputs.files_dir) / "copied.bin"
        path.write_bytes(inputs.inputs["content"])
        return {"path": str(path)}

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        path = Path(inputs.memory_outputs["path"][0])
        content = path.read_bytes()
        result = ArtifactResult()
        result.add_artifact(
            "files",
            FileRefArtifact.draft(
                str(path), compute_content_digest(content), len(content)
            ),
            sources={
                "items": [
                    inputs.ref("items", index=index)
                    for index in range(len(inputs.input_artifacts["items"]))
                ]
            },
        )
        return result


@dataclass(frozen=True)
class _DirectSoftware:
    """Exercise real worker admission and storage without pretending to test transport."""

    software_digest: str = "c" * 64
    software_cacheable: bool = True
    application_modules: tuple[str, ...] = ()

    def verify(self, plan: CompiledPlan) -> None:
        plan.instantiate()

    def create_adapter(
        self,
        assignment: Assignment,
        *,
        working_root: Path,
        runtime_env: Mapping[str, str],
        public_runtime_env: tuple[str, ...] = (),
    ) -> ExecuteAdapter:
        return lambda _operation, _path: LocalExecuteRouter()


class _ExtensionArtifact(Artifact):
    artifact_type: str = "test_extension_carrier"
    payload_uri: str | None = None
    content_digest: str | None = None
    size_bytes: int | None = None
    POLARS_SCHEMA: ClassVar[dict[str, type[pl.DataType]]] = {
        "artifact_id": pl.String,
        "origin_step_number": pl.Int32,
        "content_digest": pl.String,
        "size_bytes": pl.Int64,
        "metadata": pl.String,
    }
    EXTERNALLY_BACKED: ClassVar[bool] = True
    LOCATOR_FIELDS: ClassVar[frozenset[str]] = frozenset({"payload_uri"})

    def _identity_payload(self) -> bytes | None:
        if self.content_digest is None or self.size_bytes is None:
            return None
        return f"{self.content_digest}:{self.size_bytes}".encode()

    def verify_external_content(self, *, fs: Any = None) -> None:
        super().verify_external_content(fs=fs)
        if self.payload_uri is None:
            msg = "Extension artifact has no source location"
            raise ValueError(msg)
        verify_complete_file(
            artifact_id=self.artifact_id,
            artifact_type=self.artifact_type,
            uri=self.payload_uri,
            expected_digest=self.content_digest,
            expected_size=self.size_bytes,
            fs=fs,
        )

    def _materialize_content(self, directory: str, *, fs: Any = None) -> str:
        assert self.payload_uri is not None
        path = str(Path(directory) / "extension.bin")
        copy_verified_file(
            artifact_id=self.artifact_id,
            artifact_type=self.artifact_type,
            uri=self.payload_uri,
            destination=path,
            expected_digest=self.content_digest,
            expected_size=self.size_bytes,
            fs=fs,
        )
        self.materialized_path = path
        return path


@pytest.fixture
def extension_artifact(monkeypatch: pytest.MonkeyPatch) -> type[_ExtensionArtifact]:
    monkeypatch.setattr(ArtifactTypeDef, "_registry", dict(ArtifactTypeDef._registry))
    monkeypatch.setattr(ArtifactTypes, "_registry", dict(ArtifactTypes._registry))
    monkeypatch.setattr(ArtifactTypes, "TEST_EXTENSION_CARRIER", "", raising=False)

    class _ExtensionType(ArtifactTypeDef):
        key = "test_extension_carrier"
        table_path = "artifacts/test_extension_carriers"
        model = _ExtensionArtifact
        required_references = None

    return _ExtensionArtifact


def _admitted(
    backend_fs: Backend, tmp_path: Path, kind: str
) -> tuple[AdmittedAssignment, AssignmentDispatch | None, RetainedCommitter, bytes]:
    fs, storage, root = backend_fs
    committer = open_committer(f"{root}/candidate", fs, storage, initialize=True)
    scratch = tmp_path / "original"
    case = retained_case(scratch, kind=kind)
    artifacts = [
        artifact for artifact in case.artifacts.values() if artifact.EXTERNALLY_BACKED
    ]
    content = _path(artifacts[0]).read_bytes()
    admitted = _admit_carriers(committer, artifacts)
    shutil.rmtree(scratch)
    dispatch = (
        AssignmentDispatch(
            Path(committer.delta_root) / "_artisan" / "admissions",
            Path(committer.files_root),
            Path(root) / "staging",
            tmp_path / "worker",
        )
        if storage.is_local
        else None
    )
    return admitted, dispatch, committer, content


def _local_admitted(
    tmp_path: Path, kind: str
) -> tuple[AdmittedAssignment, AssignmentDispatch, RetainedCommitter, bytes]:
    backend = LocalFileSystem(), StorageConfig(), str(tmp_path)
    admitted, dispatch, committer, content = _admitted(backend, tmp_path, kind)
    assert dispatch is not None
    return admitted, dispatch, committer, content


def _admit_carriers(
    committer: RetainedCommitter, artifacts: Sequence[Artifact]
) -> AdmittedAssignment:
    plan = compile_definition(_CopyCarrier)
    identity = AssignmentIdentity(step_run_id="a" * 32, unit_index=0)
    graph = OccurrenceGraph(boundary_invocation=identity.assignment_id)
    for artifact in artifacts:
        graph.add_input("items", artifact)
    boundary = graph.project({}, {})
    attempt = AssignmentAttempt(
        assignment=identity,
        attempt=0,
        generation=0,
        recipe_digest=plan.recipe.digest,
        software_digest="c" * 64,
        input_context_digest=boundary.input_context_digest,
    )
    reference = publish_admission(
        attempt,
        plan.recipe,
        boundary,
        {
            address: graph.nodes[address].artifact
            for address in boundary.boundary_addresses()
        },
        step_number=7,
        delta_root=committer.delta_root,
        files_root=committer.files_root,
        fs=committer.fs,
    )
    committer.journal.admit(attempt, admission_digest=reference.record_digest)
    return AdmittedAssignment(plan, reference)


def test_registered_extension_carrier_preserves_identity_through_localization(
    tmp_path: Path, extension_artifact: type[_ExtensionArtifact]
) -> None:
    fs = LocalFileSystem()
    root = tmp_path / "destination"
    committer = create_retained_store(str(root), str(tmp_path / "files"), fs=fs)
    content = b"extension payload"
    source = tmp_path / "extension.bin"
    source.write_bytes(content)
    draft = extension_artifact(
        payload_uri=str(source),
        content_digest=compute_content_digest(content),
        size_bytes=len(content),
        origin_step_number=0,
    )
    draft.finalize()
    commit_inspection_attempt(root, committer=committer, outputs={"files": [draft]})
    assert draft.payload_uri == str(source)
    source.unlink()

    store = ArtifactStore(str(root), fs=fs, files_root=committer.files_root)
    destination_id = draft.artifact_id
    assert destination_id is not None
    loaded = store.get_artifact(destination_id)
    assert isinstance(loaded, extension_artifact)
    destination_row = loaded.to_row()
    assert destination_row == draft.to_row()
    managed_uri = loaded.payload_uri
    assert managed_uri is not None
    assert Path(managed_uri).is_relative_to(committer.files_root)
    assert Path(managed_uri).read_bytes() == content
    unbound = extension_artifact.from_row(destination_row)
    assert unbound.payload_uri is None
    with pytest.raises(ValueError, match="no source location"):
        _admit_carriers(committer, [unbound])

    admitted = _admit_carriers(committer, [loaded])
    worker_dir = tmp_path / "worker"
    with capture_admission(
        admitted.admission,
        delta_root=committer.delta_root,
        files_root=committer.files_root,
        fs=fs,
        verify_producer=verify_each_producer(committer),
    ) as captured:
        (address,) = captured.record.boundary.input_roles()["items"]
        bound = captured.artifacts[address]
        assignment = localize_admission(
            admitted,
            captured,
            files_root=committer.files_root,
            directory=worker_dir,
            fs=fs,
        )
        (localized,) = assignment.inputs["items"]
        assert isinstance(localized, extension_artifact)
        assert localized.artifact_id == bound.artifact_id == destination_id
        assert bound.to_row() == destination_row
        assert localized.to_row() == {**destination_row, "origin_step_number": None}
        assert localized.payload_uri is not None
        assert Path(localized.payload_uri).is_relative_to(worker_dir)
        assert Path(localized.payload_uri).read_bytes() == content
        assert isinstance(bound, extension_artifact)
        assert bound.payload_uri == loaded.payload_uri == managed_uri

    Path(managed_uri).write_bytes(b"changed payload!!")
    with pytest.raises(ArtifactIntegrityError, match="integrity|carrier|digest"):
        store.get_artifact(destination_id)

    source.write_bytes(content)
    locations = pl.DataFrame(
        {
            "artifact_id": [destination_id, destination_id],
            "uri": [str(source), managed_uri],
        }
    )
    rows = pl.DataFrame([destination_row], schema=extension_artifact.POLARS_SCHEMA)
    with pytest.raises(ArtifactIntegrityError, match="failed integrity"):
        store._hydrate_rows(draft.artifact_type, rows, locations)

    Path(managed_uri).unlink()
    fallback = store._hydrate_rows(draft.artifact_type, rows, locations)[destination_id]
    assert isinstance(fallback, extension_artifact)
    assert fallback.payload_uri == str(source)
    assert fallback.to_row() == destination_row


@pytest.mark.parametrize("kind", ["file", "appendable"])
def test_localized_carriers_preserve_protected_rows_and_full_shared_bytes(
    backend_fs: Backend, tmp_path: Path, kind: str
) -> None:
    admitted, _dispatch, committer, content = _admitted(backend_fs, tmp_path, kind)
    fs = committer.fs
    with capture_admission(
        admitted.admission,
        delta_root=committer.delta_root,
        files_root=committer.files_root,
        fs=fs,
        verify_producer=verify_each_producer(committer),
    ) as captured:
        rows = {
            address: artifact.to_row()
            for address, artifact in captured.artifacts.items()
        }
        locators = {
            address: str(_path(artifact))
            for address, artifact in captured.artifacts.items()
        }
        assignment = localize_admission(
            admitted,
            captured,
            files_root=committer.files_root,
            directory=tmp_path / "localized",
            fs=fs,
        )
        paths = {_path(artifact) for artifact in assignment.inputs["items"]}
        assert len(paths) == 1
        assert paths.pop().read_bytes() == content
        assert [artifact.to_row() for artifact in assignment.inputs["items"]] == [
            {**rows[address], "origin_step_number": None}
            for address in captured.record.boundary.input_roles()["items"]
        ]
        assert locators == {
            address: str(_path(artifact))
            for address, artifact in captured.artifacts.items()
        }


@pytest.mark.parametrize("kind", ["file", "appendable"])
@pytest.mark.parametrize("preserve", [False, True])
def test_admitted_worker_seals_before_scratch_cleanup_and_accepts_after_exit(
    tmp_path: Path, kind: str, preserve: bool
) -> None:
    admitted, dispatch, committer, content = _local_admitted(tmp_path, kind)
    dispatch = replace(dispatch, preserve_working=preserve)
    context = WorkerExecutionContext.from_dispatch(admitted, dispatch)
    _CopyCarrier.observed.clear()
    with capture_delivery_diagnostics_slot() as slot:
        receipt = execute_staged_assignment(
            admitted, _DirectSoftware(), context, working_root=dispatch.working_root
        )
    assert len(slot) == 1
    assert (
        read_delivery_diagnostics(
            receipt.delivery, delta_root=committer.delta_root, fs=committer.fs
        )
        is None
    )
    publish_delivery_diagnostics(
        slot[0], delta_root=committer.delta_root, fs=committer.fs
    )
    record_replay_configuration(
        receipt,
        dispatch.runtime_env,
        admission=admitted.admission,
        delta_root=committer.delta_root,
        fs=committer.fs,
    )
    configuration = read_replay_configuration(
        receipt,
        admission=admitted.admission,
        delta_root=committer.delta_root,
        fs=committer.fs,
    )
    assert configuration.status == "available"
    assert configuration.required_runtime_keys == ()
    diagnostic = read_delivery_diagnostics(
        receipt.delivery,
        delta_root=committer.delta_root,
        fs=committer.fs,
        expected_seal_digest=receipt.seal_digest,
    )
    assert diagnostic is not None
    assert diagnostic.outcome == "success"
    assert len(diagnostic.invocations) == 1
    assert diagnostic.invocations[0].command_recording.status == "complete"
    assert diagnostic.invocations[0].command_recording.commands == []
    assert all(path.exists() == preserve for path in _CopyCarrier.observed)
    assert bool(list(dispatch.working_root.glob("admitted-inputs-*"))) == preserve
    assert bool(list(dispatch.working_root.rglob("copied.bin"))) == preserve
    plan = committer.accept(receipt)
    assert len(plan.carriers) == 1
    with committer.fs.open(
        f"{committer.files_root}/{plan.carriers[0].relative_path}", "rb"
    ) as stream:
        assert stream.read() == content
    assert committer.accepted_projection(receipt).exports[0].role == "files"


@pytest.mark.parametrize("failure", ["none", "storage", "logger", "connection"])
def test_optional_replay_capture_keeps_private_values_out_of_persistent_results(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    failure: Literal["none", "storage", "logger", "connection"],
) -> None:
    admitted, dispatch, committer, _ = _local_admitted(tmp_path, "file")
    secret = "synthetic-runtime-value"
    dispatch = replace(dispatch, runtime_env={"SYNTHETIC_RUNTIME": secret})
    context = WorkerExecutionContext.from_dispatch(admitted, dispatch)
    if failure != "none":

        def fail_publication(*args: object, **kwargs: object) -> None:
            if failure == "connection":
                raise ConnectionError(secret)
            raise OSError(secret)

        monkeypatch.setattr(
            "artisan.execution.recording.retained_replay.publish_replay_configuration",
            fail_publication,
        )
        if failure == "logger":
            monkeypatch.setattr(
                "artisan.execution.recording.retained_replay._LOGGER.warning",
                fail_publication,
            )
    receipt = execute_staged_assignment(
        admitted, _DirectSoftware(), context, working_root=dispatch.working_root
    )
    record_replay_configuration(
        receipt,
        dispatch.runtime_env,
        admission=admitted.admission,
        delta_root=committer.delta_root,
        fs=committer.fs,
    )
    committer.accept(receipt)
    configuration = read_replay_configuration(
        receipt,
        admission=admitted.admission,
        delta_root=committer.delta_root,
        fs=committer.fs,
    )
    assert configuration.status == ("available" if failure == "none" else "unavailable")
    assert configuration.required_runtime_keys == (
        ("SYNTHETIC_RUNTIME",) if failure == "none" else ()
    )
    assert secret not in configuration.model_dump_json()
    assert secret not in caplog.text
    assert not list(dispatch.working_root.glob("admitted-inputs-*"))
    assert committer.accepted_projection(receipt).exports[0].role == "files"


@pytest.mark.parametrize("unavailable", [False, True])
def test_authored_failure_captures_runtime_keys_without_a_seal_or_acceptance(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    unavailable: bool,
) -> None:
    admitted, dispatch, committer, _ = _local_admitted(tmp_path, "file")
    secret = "synthetic-failure-private-value"
    dispatch = replace(dispatch, runtime_env={"SYNTHETIC_RUNTIME": secret})
    context = WorkerExecutionContext.from_dispatch(admitted, dispatch)

    def fail_science(*args: object) -> None:
        raise ValueError(secret)

    def fail_capture(*args: object, **kwargs: object) -> None:
        raise OSError(secret)

    monkeypatch.setattr(_CopyCarrier, "preprocess", fail_science)
    if unavailable:
        monkeypatch.setattr(
            "artisan.execution.recording.retained_replay.publish_replay_configuration",
            fail_capture,
        )
    with (
        capture_delivery_diagnostics_slot() as slot,
        pytest.raises(AssignmentExecutionError) as caught,
    ):
        execute_staged_assignment(
            admitted, _DirectSoftware(), context, working_root=dispatch.working_root
        )
    assert caught.value.delivery is not None
    assert len(slot) == 1
    publish_delivery_diagnostics(
        slot[0], delta_root=committer.delta_root, fs=committer.fs
    )
    record_replay_configuration(
        caught.value.delivery,
        dispatch.runtime_env,
        admission=admitted.admission,
        delta_root=committer.delta_root,
        fs=committer.fs,
    )
    configuration = read_replay_configuration(
        caught.value.delivery,
        admission=admitted.admission,
        delta_root=committer.delta_root,
        fs=committer.fs,
    )
    assert configuration.delivery == caught.value.delivery
    assert configuration.admission_digest == admitted.admission.record_digest
    assert configuration.seal_digest is None
    assert configuration.status == ("unavailable" if unavailable else "available")
    assert configuration.required_runtime_keys == (
        () if unavailable else ("SYNTHETIC_RUNTIME",)
    )
    assert secret not in configuration.model_dump_json()
    assert secret not in str(caught.value)
    diagnostic = read_delivery_diagnostics(
        caught.value.delivery, delta_root=committer.delta_root, fs=committer.fs
    )
    assert diagnostic is not None
    log = uri_join(
        uri_parent(committer.delta_root),
        "logs",
        "failures",
        failure_log_relative_path(
            caught.value.delivery.delivery_id, diagnostic.timestamp_start
        ),
    )
    content = committer.fs.cat_file(log).decode("utf-8")
    assert secret not in content
    assert "<redacted>" in content
    assert caught.value.delivery.delivery_id in content
    assert "Phase: preprocess" in content
    state = committer.journal.state(admitted.attempt.assignment)
    assert state is not None
    assert state.winner is None
    assert state.reuse is None
    assert not list(dispatch.working_root.glob("admitted-inputs-*"))


def test_optional_delivery_diagnostic_publication_failure_preserves_acceptance(
    tmp_path: Path,
) -> None:
    admitted, dispatch, committer, _ = _local_admitted(tmp_path, "file")
    context = WorkerExecutionContext.from_dispatch(admitted, dispatch)
    receipt = execute_staged_assignment(
        admitted, _DirectSoftware(), context, working_root=dispatch.working_root
    )
    assert committer.accept(receipt).receipt == receipt
    assert (
        read_delivery_diagnostics(
            receipt.delivery, delta_root=committer.delta_root, fs=committer.fs
        )
        is None
    )


def test_direct_staged_diagnostics_redact_runtime_values_without_transport(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    admitted, dispatch, committer, _ = _local_admitted(tmp_path, "file")
    secret = "synthetic-runtime-secret-value"
    dispatch = replace(dispatch, runtime_env={"NEUTRAL_SECRET": secret})
    context = WorkerExecutionContext.from_dispatch(admitted, dispatch)

    def fail_sealing(*args: object, **kwargs: object) -> None:
        raise OSError(secret)

    monkeypatch.setattr(
        "artisan.execution.admitted_worker.stage_retained_result", fail_sealing
    )
    with (
        capture_delivery_diagnostics_slot() as slot,
        pytest.raises(OSError, match=secret),
    ):
        execute_staged_assignment(
            admitted, _DirectSoftware(), context, working_root=dispatch.working_root
        )
    assert len(slot) == 1
    encoded = slot[0].model_dump_json().encode()
    assert secret.encode() not in encoded
    diagnostic = DeliveryDiagnostics.model_validate_json(encoded)
    assert diagnostic.outcome == "infrastructure"
    assert diagnostic.seal_digest is None
    assert diagnostic.error is not None
    assert "<redacted>" in diagnostic.error
    assert not list(dispatch.working_root.glob("admitted-inputs-*"))
    assert not committer.fs.glob(
        f"{committer.delta_root}/_artisan/diagnostics/*/*/*/*/execution.json"
    )


@pytest.mark.parametrize("unresolved", [False, True])
def test_admitted_worker_retains_input_carriers_only_for_unresolved_ownership(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, unresolved: bool
) -> None:
    admitted, dispatch, _, content = _local_admitted(tmp_path, "file")
    context = WorkerExecutionContext.from_dispatch(admitted, dispatch)
    observed: list[Path] = []
    failure = CommandOwnershipError() if unresolved else RuntimeError("closed failure")

    def fail(assignment: Assignment, *args: object, **kwargs: object) -> None:
        observed.extend(_path(artifact) for artifact in assignment.inputs["items"])
        assert all(path.read_bytes() == content for path in observed)
        raise failure

    monkeypatch.setattr("artisan.execution.admitted_worker.execute_assignment", fail)
    with pytest.raises(type(failure)) as raised:
        execute_staged_assignment(
            admitted, _DirectSoftware(), context, working_root=dispatch.working_root
        )
    assert raised.value is failure
    assert observed
    assert all(path.exists() == unresolved for path in observed)
    if unresolved:
        assert all(path.read_bytes() == content for path in observed)
    else:
        assert not list(dispatch.working_root.glob("admitted-inputs-*"))


def test_admitted_worker_closes_metadata_capture_before_scientific_entry(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    admitted, dispatch, _, _ = _local_admitted(tmp_path, "file")
    context = WorkerExecutionContext.from_dispatch(admitted, dispatch)

    @contextmanager
    def failing_capture(*args: Any, **kwargs: Any) -> Iterator[CapturedAdmission]:
        with load_staged_admission(*args, **kwargs) as captured:
            yield captured
            message = "metadata cleanup failed"
            raise OSError(message)

    def unexpected_execution(*args: object, **kwargs: object) -> None:
        pytest.fail("Scientific execution began before metadata capture closed")

    monkeypatch.setattr(
        "artisan.execution.admitted_worker.load_staged_admission", failing_capture
    )
    monkeypatch.setattr(
        "artisan.execution.admitted_worker.execute_assignment", unexpected_execution
    )
    with pytest.raises(OSError, match="metadata cleanup failed"):
        execute_staged_assignment(
            admitted, _DirectSoftware(), context, working_root=dispatch.working_root
        )
    assert not list(dispatch.working_root.glob("admitted-inputs-*"))


@pytest.mark.parametrize("change", ["admission", "carrier"])
def test_worker_rejects_corrupt_staged_admission_before_science(
    tmp_path: Path, change: str
) -> None:
    admitted, dispatch, _, _ = _local_admitted(tmp_path, "file")
    context = WorkerExecutionContext.from_dispatch(admitted, dispatch)
    if change == "admission":
        admitted = AdmittedAssignment(
            admitted.plan,
            admitted.admission.model_copy(update={"record_digest": "b" * 32}),
        )
    else:
        with load_staged_admission(
            admitted.admission,
            admission_dir=context.admission_dir,
            carriers_root=context.carriers_root,
        ) as captured:
            path = dispatch.files_root / captured.record.carriers[0].relative_path
        path.write_bytes(b"changed")
    _CopyCarrier.observed.clear()
    with pytest.raises(StoreIntegrityError):
        execute_staged_assignment(
            admitted, _DirectSoftware(), context, working_root=dispatch.working_root
        )
    assert _CopyCarrier.observed == []


@pytest.mark.parametrize("change", ["cancel", "generation"])
def test_controller_acceptance_rejects_obsolete_attempt_from_store_blind_worker(
    tmp_path: Path, change: str
) -> None:
    admitted, dispatch, committer, _ = _local_admitted(tmp_path, "file")
    context = WorkerExecutionContext.from_dispatch(admitted, dispatch)
    receipt = execute_staged_assignment(
        admitted, _DirectSoftware(), context, working_root=dispatch.working_root
    )
    if change == "cancel":
        committer.journal.cancel(
            admitted.attempt, reason="test cancellation", kind="failure"
        )
    else:
        committer.journal.admit(
            admitted.attempt.model_copy(update={"generation": 1, "attempt": 1}),
            admission_digest="b" * 32,
        )
    with pytest.raises(StoreIntegrityError):
        committer.accept(receipt)
