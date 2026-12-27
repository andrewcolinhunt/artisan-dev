"""Store-blind worker execution, inline diagnostics, receipt confinement, and curator confinement."""

from __future__ import annotations

import hashlib
import shutil
import subprocess
import sys
import threading
from collections.abc import Sequence
from concurrent.futures import CancelledError, ThreadPoolExecutor
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import Mock
from uuid import uuid4

import pytest
from fixtures.composition_operations import PredictMeasure, Transform, structure
from fixtures.pipeline_store import pipeline_store
from fixtures.public_environment import PUBLIC_RUNTIME_ENV, RUNTIME_ENV
from fixtures.retained_acceptance import open_committer
from fixtures.retained_execution import NativeRunner, NativeSoftware
from fixtures.retained_pipeline import NativePipelineRunner
from fixtures.retained_results import RetainedCase, retained_case
from fsspec.implementations.local import LocalFileSystem
from pydantic import ValidationError

from artisan.composites.base.compiled import CompiledPlan
from artisan.composites.base.compiler import compile_definition
from artisan.composites.examples import GenerateAndScore
from artisan.errors import StoreIntegrityError
from artisan.execution import inert_worker
from artisan.execution.admitted_worker import execute_staged_assignment
from artisan.execution.assignment_reply import AssignmentReply, AssignmentReplyContext
from artisan.execution.assignment_transport import (
    AdmittedAssignment,
    AssignmentDispatch,
    CuratorDispatch,
    WorkerExecutionContext,
)
from artisan.execution.exceptions import AssignmentExecutionError
from artisan.execution.inert_worker import InertCallResult, execute_inert_call
from artisan.execution.lineage.graph import OccurrenceGraph
from artisan.execution.local_call import InertWorkerCall
from artisan.execution.recording.delivery_diagnostics import (
    read_delivery_diagnostics,
)
from artisan.execution.recording.retained_replay import read_replay_configuration
from artisan.execution.worker_bootstrap import serialize_worker_call
from artisan.operations.base import OperationDefinition
from artisan.operations.curator import Filter, Merge
from artisan.operations.examples import DataGenerator
from artisan.orchestration import PipelineManager, replay_execution
from artisan.orchestration._creator_step import CreatorStep
from artisan.orchestration._step_queue import RunSteps
from artisan.orchestration.engine.pipeline_inputs import normalize_pipeline_inputs
from artisan.orchestration.engine.pipeline_submission import freeze_submission
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.orchestration.runners.assignment import (
    AssignmentHandle,
    AssignmentRunner,
    AssignmentSoftware,
)
from artisan.orchestration.runners.curator import CuratorHandle, CuratorRunner
from artisan.orchestration.runners.local import LocalRunner
from artisan.schemas.artifact.external_descriptor import (
    ExternalFile,
    ExternalFilesDescriptor,
    PreparedExternalFiles,
    expected_receipt_digest,
)
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.admission import AdmissionReference
from artisan.schemas.execution.assignment import (
    AssignmentAttempt,
    AssignmentIdentity,
    DeliveryIdentity,
    SealedDelivery,
)
from artisan.schemas.execution.command_record import CommandRecording
from artisan.schemas.execution.delivery_diagnostics import (
    DeliveryDiagnostics,
    DiagnosticOutcome,
    InvocationDiagnostic,
)
from artisan.schemas.execution.external_access import (
    ExternalAccessBinding,
    ExternalAccessRecord,
)
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.execution.worker_ownership import OwnershipState, WorkerOwner
from artisan.schemas.execution.worker_transport import (
    TRANSPORT_PACKAGES,
    RuntimeCompatibility,
    WorkerTransportHeader,
)
from artisan.schemas.operation_config.runner_resources import RunnerResources
from artisan.schemas.orchestration.step_lifecycle import (
    CancellationAcknowledgement,
    CancellationStatus,
    StepStatus,
)
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.storage.core.store_format import initialize_retained_store
from artisan.storage.io.admission import (
    admission_directory,
    load_staged_admission,
    publish_admission,
)
from artisan.storage.io.curator_plan import CuratorCommitPlan, read_curator_plan
from artisan.storage.io.retained_seal import RETAINED_SEAL_FILENAME
from artisan.storage.io.retained_store import create_retained_store
from artisan.utils.command_supervisor import (
    CommandOwnershipError,
    CommandSupervisor,
    OwnershipOutcome,
)
from artisan.utils.hashing import compute_content_digest
from artisan.utils.log_paths import failure_log_relative_path
from artisan.utils.path import uri_join, uri_parent


def _attempt(plan: CompiledPlan, *, step_run_id: str = "a" * 32) -> AssignmentAttempt:
    return AssignmentAttempt(
        assignment=AssignmentIdentity(step_run_id=step_run_id, unit_index=0),
        attempt=0,
        generation=0,
        recipe_digest=plan.recipe.digest,
        software_digest="c" * 64,
        input_context_digest="b" * 32,
    )


def _sample_diagnostics(
    attempt: AssignmentAttempt,
    *,
    outcome: DiagnosticOutcome = "science",
    delivery: DeliveryIdentity | None = None,
    cleanup: str = "closed",
    payload_bytes: int = 0,
    seal_digest: str | None = None,
) -> DeliveryDiagnostics:
    target = delivery or DeliveryIdentity.new(attempt)
    invocations: list[InvocationDiagnostic] = []
    if payload_bytes > 0:
        chunk_size = 450_000
        remaining = payload_bytes
        index = 0
        while remaining > 0:
            size = min(chunk_size, remaining)
            invocations.append(
                InvocationDiagnostic(
                    invocation_id=f"inv-{index}",
                    call_path=(f"step_{index}",),
                    operation_name="composite_child",
                    operation_version="1.0",
                    succeeded=remaining > size,
                    cleanup="closed",
                    duration_seconds=0.05,
                    timings={},
                    command_recording=CommandRecording.unavailable(),
                    tool_output="x" * size,
                    phase="execute" if remaining <= size else None,
                    error="child failed" if remaining <= size else None,
                )
            )
            remaining -= size
            index += 1
    else:
        invocations.append(
            InvocationDiagnostic(
                invocation_id="inv-0",
                call_path=(),
                operation_name="test_op",
                operation_version="1.0",
                succeeded=outcome == "success",
                cleanup="closed" if cleanup == "closed" else "unknown",
                duration_seconds=0.01,
                timings={},
                command_recording=CommandRecording.unavailable(),
                tool_output="sample tool output" if cleanup == "closed" else None,
                phase="execute" if outcome == "science" else None,
                error=None if outcome == "success" else f"{outcome} failure",
            )
        )
    return DeliveryDiagnostics(
        delivery=target,
        timestamp_start=datetime.now(UTC),
        seal_digest=seal_digest,
        outcome=outcome,
        cleanup="closed" if cleanup == "closed" else "unknown",
        duration_seconds=0.1,
        invocations=tuple(invocations),
        omitted_invocations=0,
        phase="execute" if outcome == "science" else None,
        call_path=("root",) if outcome == "science" else (),
        error=None if outcome == "success" else f"{outcome} diagnostic message",
    )


def test_load_staged_admission_verifies_without_store_root_or_deltalake_imports(
    tmp_path: Path,
) -> None:
    fs = LocalFileSystem()
    committer = open_committer(
        str(tmp_path / "store"), fs, StorageConfig(), initialize=True
    )
    scratch = tmp_path / "source"
    case = retained_case(scratch, kind="file")
    carriers = [
        artifact for artifact in case.artifacts.values() if artifact.EXTERNALLY_BACKED
    ]
    assert carriers
    identity = AssignmentIdentity(step_run_id="a" * 32, unit_index=0)
    graph = OccurrenceGraph(boundary_invocation=identity.assignment_id)
    for artifact in carriers:
        graph.add_input("files", artifact)
    boundary = graph.project({}, {})
    boundary_artifacts = {
        address: graph.nodes[address].artifact
        for address in boundary.boundary_addresses()
    }
    recipe = RetainedCase(boundary, boundary_artifacts, {}).recipe
    attempt = AssignmentAttempt(
        assignment=identity,
        attempt=0,
        generation=0,
        recipe_digest=recipe.digest,
        software_digest="c" * 64,
        input_context_digest=boundary.input_context_digest,
    )
    reference = publish_admission(
        attempt,
        recipe,
        boundary,
        boundary_artifacts,
        step_number=1,
        delta_root=committer.delta_root,
        files_root=committer.files_root,
        fs=fs,
    )
    isolated = tmp_path / "isolated"
    staged_admission = isolated / "admission"
    staged_carriers = isolated / "carriers"
    shutil.copytree(
        Path(admission_directory(committer.delta_root, attempt)), staged_admission
    )
    shutil.copytree(Path(committer.files_root), staged_carriers)
    assert list(staged_carriers.rglob("*.bin"))
    assert not (isolated / "_artisan" / "store.json").exists()
    shutil.rmtree(scratch)

    script = "\n".join(
        [
            "import sys",
            "from pathlib import Path",
            "from artisan.schemas.execution.admission import AdmissionReference",
            "from artisan.storage.io.admission import load_staged_admission",
            "ref = AdmissionReference.model_validate_json(sys.argv[1])",
            "with load_staged_admission(",
            "    ref, admission_dir=Path(sys.argv[2]), carriers_root=Path(sys.argv[3])",
            ") as captured:",
            "    assert len(captured.record.carriers) >= 1",
            "    assert len(captured.artifacts) >= 1",
            "for forbidden in (",
            "    'deltalake',",
            "    'artisan.storage.io.assignment_journal',",
            "    'artisan.storage.io.retained_commit',",
            "):",
            "    assert forbidden not in sys.modules, f'unexpected import: {forbidden}'",
        ]
    )
    completed = subprocess.run(
        [
            sys.executable,
            "-I",
            "-c",
            script,
            reference.model_dump_json(),
            str(staged_admission),
            str(staged_carriers),
        ],
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert completed.returncode == 0, completed.stdout + completed.stderr


@pytest.mark.parametrize("definition", [DataGenerator, GenerateAndScore])
def test_execute_call_directory_staged_assignment_imports_no_store_modules(
    tmp_path: Path, definition: type[DataGenerator] | type[GenerateAndScore]
) -> None:
    runner = LocalRunner(cache_root=tmp_path / "cache")
    plan = compile_definition(definition)
    software = runner.resolve(plan, RunnerResources(cpus=1, memory_gb=4, gpus=0))
    committer = create_retained_store(
        str(tmp_path / "delta"), str(tmp_path / "files"), fs=LocalFileSystem()
    )
    identity = AssignmentIdentity(step_run_id="f" * 32, unit_index=0)
    graph = OccurrenceGraph(boundary_invocation=identity.assignment_id)
    boundary = graph.project({}, {})
    attempt = AssignmentAttempt(
        assignment=identity,
        attempt=0,
        generation=0,
        recipe_digest=plan.recipe.digest,
        software_digest=software.software_digest,
        software_cacheable=software.software_cacheable,
        input_context_digest=boundary.input_context_digest,
    )
    reference = publish_admission(
        attempt,
        plan.recipe,
        boundary,
        {},
        step_number=0,
        delta_root=committer.delta_root,
        files_root=committer.files_root,
        fs=committer.fs,
    )
    admitted = AdmittedAssignment(plan, reference)
    isolated = tmp_path / "worker-only"
    staged_admission = isolated / "admission"
    staged_carriers = isolated / "carriers"
    staged_output = isolated / "staging"
    staged_work = isolated / "work"
    shutil.copytree(
        Path(admission_directory(committer.delta_root, attempt)), staged_admission
    )
    staged_carriers.mkdir(parents=True)
    if Path(committer.files_root).exists():
        shutil.copytree(Path(committer.files_root), staged_carriers, dirs_exist_ok=True)
    staged_output.mkdir(parents=True)
    staged_work.mkdir(parents=True)
    context = WorkerExecutionContext(
        admission_dir=staged_admission,
        carriers_root=staged_carriers,
        output_staging_root=staged_output,
        working_root=staged_work,
    )
    call_dir = isolated / "call"
    call_dir.mkdir(parents=True)
    call = serialize_worker_call(
        execute_staged_assignment,
        compatibility=software.compatibility,
        args=(admitted, software, context),
        kwargs={"working_root": staged_work / "unit"},
        application_modules=software.application_modules,
    )
    reply_context = AssignmentReplyContext(
        attempt=attempt,
        payload_sha256=call.header.payload_sha256,
        sensitive_values=(),
    )
    InertWorkerCall(
        call.header, call.payload, reply_context.model_dump_json().encode()
    ).write(call_dir)

    script = "\n".join(
        [
            "import sys",
            "from pathlib import Path",
            "from artisan.execution.assignment_reply import AssignmentReply",
            "from artisan.execution.worker_reply import execute_call_directory",
            "encoded = execute_call_directory(Path(sys.argv[1]))",
            "reply = AssignmentReply.model_validate_json(encoded)",
            "assert reply.kind == 'success', reply.message",
            "assert reply.receipt is not None",
            "assert reply.diagnostics is not None",
            "assert reply.diagnostics.outcome == 'success'",
            "for forbidden in (",
            "    'deltalake',",
            "    'artisan.storage.io.assignment_journal',",
            "    'artisan.storage.io.retained_commit',",
            "):",
            "    assert forbidden not in sys.modules, f'unexpected import: {forbidden}'",
        ]
    )
    completed = subprocess.run(
        [sys.executable, "-I", "-c", script, str(call_dir)],
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert completed.returncode == 0, completed.stdout + completed.stderr


@pytest.mark.usefixtures("external_artifact_types")
def test_load_staged_admission_external_access_parity_and_tamper_rejection(
    tmp_path: Path,
) -> None:
    from artisan.schemas.external_artifacts import ExternalFilesArtifact

    external_root = tmp_path / "external-files"
    external_root.mkdir()
    (external_root / "index.bin").write_bytes(b"index")
    descriptor = ExternalFilesDescriptor(
        files=(
            ExternalFile(
                path="index.bin",
                content_hash=compute_content_digest(b"index"),
                size_bytes=5,
            ),
        )
    )
    artifact = ExternalFilesArtifact.draft(descriptor=descriptor).finalize()
    graph = OccurrenceGraph()
    address = graph.add_input("database", artifact)
    boundary = graph.project({}, {})
    artifacts = {address: artifact}
    recipe = RetainedCase(boundary, artifacts, {}).recipe
    attempt = AssignmentAttempt(
        assignment=AssignmentIdentity(step_run_id="a" * 32, unit_index=0),
        attempt=0,
        generation=0,
        recipe_digest=recipe.digest,
        software_digest="c" * 64,
        input_context_digest=boundary.input_context_digest,
    )
    prepared = PreparedExternalFiles(
        root=external_root,
        descriptor=descriptor,
        receipt_digest=expected_receipt_digest(descriptor),
    )
    assert artifact.artifact_id is not None
    access = ExternalAccessRecord(
        attempt=attempt,
        provider="local",
        bindings=(
            ExternalAccessBinding(artifact_id=artifact.artifact_id, prepared=prepared),
        ),
    )
    store_root = str(tmp_path / "store")
    files_root = tmp_path / "managed"
    files_root.mkdir()
    initialize_retained_store(store_root, LocalFileSystem())
    reference = publish_admission(
        attempt,
        recipe,
        boundary,
        artifacts,
        step_number=0,
        delta_root=store_root,
        files_root=str(files_root),
        fs=LocalFileSystem(),
        external_access=access,
    )
    staged_dir = tmp_path / "staged-admission"
    shutil.copytree(Path(admission_directory(store_root, attempt)), staged_dir)
    assert (staged_dir / "external-access.json").is_file()

    with load_staged_admission(
        reference, admission_dir=staged_dir, carriers_root=files_root
    ) as captured:
        assert captured.external_access == access
        assert captured.artifacts[address].artifact_id == artifact.artifact_id

    (staged_dir / "external-access.json").write_bytes(b'{"tampered": true}')
    with (
        pytest.raises(StoreIntegrityError, match="external access record digest"),
        load_staged_admission(
            reference, admission_dir=staged_dir, carriers_root=files_root
        ),
    ):
        pass

    (staged_dir / "external-access.json").unlink()
    with (
        pytest.raises(FileNotFoundError),
        load_staged_admission(
            reference, admission_dir=staged_dir, carriers_root=files_root
        ),
    ):
        pass


def test_inert_call_result_preserves_ownership_diagnostics_without_exposing_reply(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(inert_worker, "_lease", threading.Lock())
    monkeypatch.setattr(inert_worker, "_retained", [])
    owner = Mock(spec=CommandSupervisor)
    owner.attachment = {
        "socket": "owned",
        "secret": "synthetic-owner",
        "scope": "root",
        "parent": "",
    }
    owner.finish.return_value = OwnershipOutcome("closed")
    monkeypatch.setattr(CommandSupervisor, "start", lambda *, secret: owner)

    plan = compile_definition(Transform)
    attempt = _attempt(plan)
    payload = b"opaque-payload"
    compatibility = RuntimeCompatibility.model_validate(
        {
            "python_implementation": "CPython",
            "python_version": "3.12.12",
            "cache_tag": "cpython-312",
            "packages": [
                {"name": name, "version": "1"} for name in sorted(TRANSPORT_PACKAGES)
            ],
        }
    )
    header = WorkerTransportHeader(
        compatibility=compatibility, payload_sha256=hashlib.sha256(payload).hexdigest()
    )
    context = AssignmentReplyContext(
        attempt=attempt,
        payload_sha256=header.payload_sha256,
        sensitive_values=(),
    )
    call = InertWorkerCall(header, payload, context.model_dump_json().encode())
    expected_diagnostics = _sample_diagnostics(
        attempt, outcome="ownership", cleanup="unknown"
    )
    ownership_reply = AssignmentReply.failed(
        attempt,
        CommandOwnershipError("still running"),
        diagnostics=expected_diagnostics,
    )

    monkeypatch.setattr(
        inert_worker,
        "execute_call_directory",
        lambda *_args, **_kwargs: ownership_reply.model_dump_json().encode(),
    )
    result = execute_inert_call(call, working_root=tmp_path)
    assert result.ownership == OwnershipState.UNKNOWN
    assert result.reply is None
    assert result.diagnostics == expected_diagnostics

    with pytest.raises(ValidationError, match="typed reply"):
        InertCallResult(
            entry_id=uuid4(),
            ownership=OwnershipState.CLOSED,
            reply=b"{}",
            retained_working=False,
            diagnostics=expected_diagnostics,
        )


@pytest.mark.parametrize(
    "spoof",
    [
        "outside_dir",
        "symlink_delivery_dir",
        "symlink_seal_file",
        "traversal",
        "file_scheme",
        "trailing_slash",
    ],
)
def test_creator_step_rejects_seal_uri_outside_staging_root(
    tmp_path: Path, spoof: str
) -> None:
    storage = StorageConfig()
    committer = create_retained_store(
        str(tmp_path / "store"), str(tmp_path / "files"), fs=storage.filesystem()
    )
    accept_calls: list[SealedDelivery] = []
    original_accept = committer.accept

    def spy_accept(receipt: SealedDelivery, **kwargs: Any) -> Any:
        accept_calls.append(receipt)
        return original_accept(receipt, **kwargs)

    committer.accept = spy_accept  # type: ignore[method-assign]

    class _SpoofedSealRunner(NativeRunner):
        def _invoke(
            self, assignment: AdmittedAssignment, dispatch: AssignmentDispatch
        ) -> SealedDelivery:
            real = super()._invoke(assignment, dispatch)
            real_dir = Path(real.seal_uri).parent
            elsewhere = tmp_path / "outside-staging" / real.delivery.delivery_id
            if spoof == "outside_dir":
                shutil.copytree(real_dir, elsewhere)
                seal_uri = uri_join(str(elsewhere), RETAINED_SEAL_FILENAME)
            elif spoof == "symlink_delivery_dir":
                shutil.move(str(real_dir), str(elsewhere))
                real_dir.symlink_to(elsewhere, target_is_directory=True)
                seal_uri = real.seal_uri
            elif spoof == "symlink_seal_file":
                elsewhere.mkdir(parents=True)
                outside_seal = elsewhere / RETAINED_SEAL_FILENAME
                real_seal = real_dir / RETAINED_SEAL_FILENAME
                shutil.move(str(real_seal), str(outside_seal))
                real_seal.symlink_to(outside_seal)
                seal_uri = real.seal_uri
            elif spoof == "traversal":
                seal_uri = (
                    f"{dispatch.staging_root}/sub/../"
                    f"{real.delivery.delivery_id}/{RETAINED_SEAL_FILENAME}"
                )
            elif spoof == "file_scheme":
                seal_uri = f"file://{real.seal_uri}"
            else:
                seal_uri = f"{real.seal_uri}/"
            return SealedDelivery(
                delivery=real.delivery,
                seal_uri=seal_uri,
                seal_digest=real.seal_digest,
            )

    runner = _SpoofedSealRunner(committer)
    plan = compile_definition(Transform)
    record = StepStartRecord(
        step_run_id="e" * 32,
        step_number=0,
        step_name=Transform.name,
        operation_class=f"{Transform.__module__}.{Transform.__qualname__}",
        params_json=plan.recipe.params_json,
        input_refs_json="{}",
        compute_backend=runner.name,
        compute_options_json="{}",
        output_roles_json='["structure"]',
        output_types_json='{"structure":"csv"}',
    )
    step = CreatorStep(
        record,
        source=freeze_submission(
            Transform,
            inputs=normalize_pipeline_inputs(
                {"structure": [structure(0)]}, store_identity=committer.store_identity
            ),
        ),
        tracker=RetainedStepTracker(committer, "seal-confinement-run"),
        runner=runner,
        dispatch=AssignmentDispatch(
            Path(committer.delta_root) / "_artisan" / "admissions",
            Path(committer.files_root),
            tmp_path / "staging",
            tmp_path / "workers",
        ),
        storage=storage,
    )
    with ThreadPoolExecutor() as pool:
        result = RunSteps().submit(step, pool).result(timeout=30)
    assert result.status == StepStatus.FAILED
    assert "outside the configured staging root" in (result.error or "")
    assert accept_calls == []
    receipt = step.handles[0].result()
    assert not committer.fs.exists(
        f"{committer.delta_root}/_artisan/replay/{receipt.delivery.delivery_id}/configuration.json"
    )


@pytest.mark.parametrize(
    "outcome", ["science", "infrastructure", "ownership", "cancelled"]
)
def test_creator_step_publishes_inline_diagnostics_before_progress_failure_for_all_outcomes(
    tmp_path: Path, outcome: str
) -> None:
    storage = StorageConfig()
    committer = create_retained_store(
        str(tmp_path / "store"), str(tmp_path / "files"), fs=storage.filesystem()
    )
    events: list[str] = []
    published_delivery: list[DeliveryIdentity] = []

    @dataclass
    class _DiagnosticHandle:
        attempt: AssignmentAttempt
        diagnostics: DeliveryDiagnostics | None
        error: Exception
        worker_owner: WorkerOwner | None = None

        def result(self, timeout: float | None = None) -> SealedDelivery:
            raise self.error

        def delivery_diagnostics(self) -> DeliveryDiagnostics | None:
            return self.diagnostics

        def done(self) -> bool:
            return True

        def ownership_state(self) -> OwnershipState:
            return (
                OwnershipState.UNKNOWN
                if outcome == "ownership"
                else OwnershipState.CLOSED
            )

        def cancel(self) -> CancellationAcknowledgement:
            return CancellationAcknowledgement(
                CancellationStatus.UNKNOWN
                if outcome == "ownership"
                else CancellationStatus.CONFIRMED
            )

    class _OutcomeRunner:
        name = "outcome-test"

        def resolve(
            self,
            plan: CompiledPlan,
            runner_resources: RunnerResources,
            *,
            application_modules: tuple[str, ...] = (),
        ) -> NativeSoftware:
            return NativeSoftware()

        def launch(
            self,
            assignments: Sequence[AdmittedAssignment],
            *,
            software: AssignmentSoftware,
            dispatch: AssignmentDispatch,
        ) -> tuple[AssignmentHandle, ...]:
            unit = assignments[0]
            delivery = DeliveryIdentity.new(unit.attempt)
            published_delivery.append(delivery)
            if outcome == "science":
                diagnostics = _sample_diagnostics(
                    unit.attempt,
                    outcome="science",
                    delivery=delivery,
                    payload_bytes=2_400_000,
                )
                assert len(diagnostics.model_dump_json().encode()) > 2 * 1024 * 1024
                error: Exception = AssignmentExecutionError(
                    "scientific error",
                    phase="execute",
                    call_path=("root",),
                    delivery=delivery,
                )
            elif outcome == "infrastructure":
                diagnostics = _sample_diagnostics(
                    unit.attempt, outcome="infrastructure", delivery=delivery
                )
                error = RuntimeError("infrastructure failure")
            elif outcome == "ownership":
                diagnostics = _sample_diagnostics(
                    unit.attempt,
                    outcome="ownership",
                    delivery=delivery,
                    cleanup="unknown",
                )
                error = CommandOwnershipError("ownership unresolved")
            else:
                diagnostics = _sample_diagnostics(
                    unit.attempt, outcome="cancelled", delivery=delivery
                )
                error = CancelledError()
            return (_DiagnosticHandle(unit.attempt, diagnostics, error),)

    class _ProgressProbe:
        total = 0
        activity = ""
        cancelling = False

        def start(self) -> None:
            pass

        def observe(self, index: int, status: str) -> None:
            pass

        def failure(
            self,
            message: str,
            unit_index: int | None = None,
            delivery: DeliveryIdentity | None = None,
            *,
            step_error: bool = False,
        ) -> None:
            assert published_delivery
            persisted = read_delivery_diagnostics(
                published_delivery[0], delta_root=committer.delta_root, fs=committer.fs
            )
            assert persisted is not None
            events.append("progress_failure_saw_diagnostics")

        def settle(self, *args: object) -> None:
            events.append("settle")

        def unsettled(self) -> None:
            pass

    plan = compile_definition(PredictMeasure)
    record = StepStartRecord(
        step_run_id="d" * 32,
        step_number=0,
        step_name=PredictMeasure.name,
        operation_class=f"{PredictMeasure.__module__}.{PredictMeasure.__qualname__}",
        params_json=plan.recipe.params_json,
        input_refs_json="{}",
        compute_backend="outcome-test",
        compute_options_json="{}",
        output_roles_json='["metrics","structure"]',
        output_types_json='{"metrics":"metric","structure":"csv"}',
    )
    step = CreatorStep(
        record,
        source=freeze_submission(
            PredictMeasure,
            inputs=normalize_pipeline_inputs(
                {"structure": [structure(0)]}, store_identity=committer.store_identity
            ),
        ),
        tracker=RetainedStepTracker(committer, "diagnostics-order-run"),
        runner=_OutcomeRunner(),
        dispatch=AssignmentDispatch(
            Path(committer.delta_root) / "_artisan" / "admissions",
            Path(committer.files_root),
            tmp_path / "staging",
            tmp_path / "workers",
            runtime_env={"SYNTHETIC_KEY": "synthetic-secret", "SLURM_PROCID": "0"},
            public_runtime_env=("SLURM_PROCID",),
        ),
        storage=storage,
    )
    step.progress = _ProgressProbe()  # type: ignore[assignment]
    with ThreadPoolExecutor() as pool:
        result = RunSteps().submit(step, pool).result(timeout=30)

    assert result.status == StepStatus.FAILED
    assert published_delivery
    delivery = published_delivery[0]
    persisted = read_delivery_diagnostics(
        delivery, delta_root=committer.delta_root, fs=committer.fs
    )
    assert persisted is not None
    assert persisted.outcome == outcome
    assert "progress_failure_saw_diagnostics" in events
    if outcome == "science":
        assert len(persisted.model_dump_json().encode()) > 2 * 1024 * 1024
        log = uri_join(
            uri_parent(committer.delta_root),
            "logs",
            "failures",
            failure_log_relative_path(delivery.delivery_id, persisted.timestamp_start),
        )
        assert committer.fs.exists(log)
        admission_ref = step.tracker.read_admission(record.step_run_id).assignments[0]
        replay_cfg = read_replay_configuration(
            delivery,
            admission=admission_ref,
            delta_root=committer.delta_root,
            fs=committer.fs,
        )
        assert replay_cfg.status == "available"
        assert replay_cfg.required_runtime_keys == ("SYNTHETIC_KEY",)
        assert "synthetic-secret" not in replay_cfg.model_dump_json()


def test_curator_and_creator_runner_confinement(tmp_path: Path) -> None:
    class _AssignmentOnlyRunner:
        name = "assignment-only"

        def __init__(self) -> None:
            self.calls = 0

        def resolve(
            self,
            plan: CompiledPlan,
            runner_resources: RunnerResources,
            *,
            application_modules: tuple[str, ...] = (),
        ) -> AssignmentSoftware:
            self.calls += 1
            return NativeSoftware()

        def launch(
            self,
            assignments: Sequence[AdmittedAssignment],
            *,
            software: AssignmentSoftware,
            dispatch: AssignmentDispatch,
        ) -> tuple[AssignmentHandle, ...]:
            self.calls += 1
            return ()

    class _CuratorOnlyRunner:
        name = "curator-only"

        def __init__(self) -> None:
            self.calls = 0

        def resolve_curator(
            self,
            operation: OperationDefinition,
            runner_resources: RunnerResources,
            *,
            application_modules: tuple[str, ...] = (),
        ) -> AssignmentSoftware:
            self.calls += 1
            return NativeSoftware()

        def launch_curator(
            self,
            curator: Any,
            *,
            software: AssignmentSoftware,
            dispatch: CuratorDispatch,
        ) -> CuratorHandle:
            self.calls += 1
            msg = "should not launch"
            raise AssertionError(msg)

    assignment_only = _AssignmentOnlyRunner()
    curator_only = _CuratorOnlyRunner()
    assert isinstance(assignment_only, AssignmentRunner)
    assert not isinstance(assignment_only, CuratorRunner)
    assert isinstance(curator_only, CuratorRunner)
    assert not isinstance(curator_only, AssignmentRunner)
    assert isinstance(LocalRunner(), AssignmentRunner)
    assert isinstance(LocalRunner(), CuratorRunner)

    with PipelineManager.create(
        "confinement",
        str(tmp_path / "delta"),
        str(tmp_path / "staging"),
        working_root=str(tmp_path / "work"),
    ) as pipeline:
        native = NativePipelineRunner(pipeline_store(pipeline))
        generated = pipeline.run(
            Transform, inputs={"structure": [structure(0)]}, step_runner=native
        )
        assert generated.status == StepStatus.SUCCEEDED
        merged = pipeline.run(
            Merge, inputs=[generated.output("structure")], step_runner=native
        )
        assert merged.status == StepStatus.SUCCEEDED
        filtered = pipeline.run(
            Filter,
            inputs={"passthrough": generated.output("structure")},
            step_runner=native,
        )
        assert filtered.status == StepStatus.SUCCEEDED, filtered.error

        before_steps = len(pipeline)
        for curator_op, inputs in (
            (Merge, [generated.output("structure")]),
            (Filter, {"passthrough": generated.output("structure")}),
        ):
            with pytest.raises(TypeError, match="CuratorRunner"):
                pipeline.submit(curator_op, inputs=inputs, step_runner=assignment_only)
            with pytest.raises(TypeError, match="CuratorRunner"):
                pipeline.run(curator_op, inputs=inputs, step_runner=assignment_only)
        assert assignment_only.calls == 0
        assert len(pipeline) == before_steps

        with pytest.raises(TypeError, match="AssignmentRunner"):
            pipeline.submit(
                Transform,
                inputs={"structure": generated.output("structure")},
                step_runner=curator_only,
            )
        assert curator_only.calls == 0
        assert len(pipeline) == before_steps

        committer = pipeline_store(pipeline)
        plan = read_curator_plan(
            committer.delta_root, filtered.step_run_id, committer.fs
        )
        assert isinstance(plan, CuratorCommitPlan)
        execution_table = plan.effects.table(TablePath.EXECUTIONS.value)
        assert execution_table is not None
        ((filter_exec_id,),) = execution_table.row_keys
        creator_exec_id, merge_exec_id = (
            pipeline._steps.attempts[step.step_run_id]
            .handles[0]
            .result()
            .delivery.delivery_id
            for step in (generated, merged)
        )

    for curator_op, exec_id in ((Filter, filter_exec_id), (Merge, merge_exec_id)):
        with pytest.raises(TypeError, match="CuratorRunner"):
            replay_execution(
                exec_id,
                delta_root=str(tmp_path / "delta"),
                operation=curator_op,
                step_runner=assignment_only,
                working_root=tmp_path / "replay-work-curator",
                staging_root=str(tmp_path / "replay-staging-curator"),
            )
    assert assignment_only.calls == 0

    with pytest.raises(TypeError, match="AssignmentRunner"):
        replay_execution(
            creator_exec_id,
            delta_root=str(tmp_path / "delta"),
            operation=Transform,
            step_runner=curator_only,
            working_root=tmp_path / "replay-work-creator",
            staging_root=str(tmp_path / "replay-staging-creator"),
        )
    assert curator_only.calls == 0

    with pytest.raises(TypeError, match="AssignmentRunner or CuratorRunner"):
        PipelineManager.create(
            "bad-runner",
            str(tmp_path / "bad-delta"),
            str(tmp_path / "bad-staging"),
            working_root=str(tmp_path / "bad-work"),
            default_step_runner=object(),  # type: ignore[arg-type]
        )


def test_assignment_reply_rejects_inconsistent_diagnostics() -> None:
    plan = compile_definition(Transform)
    attempt = _attempt(plan)
    delivery = DeliveryIdentity.new(attempt)
    other_delivery = DeliveryIdentity.new(attempt)
    receipt = SealedDelivery(
        delivery=delivery,
        seal_uri="/staging/delivery/retained-result.json",
        seal_digest="a" * 32,
    )
    success_diag = _sample_diagnostics(
        attempt, outcome="success", delivery=delivery, seal_digest="a" * 32
    )
    science_diag = _sample_diagnostics(attempt, outcome="science", delivery=delivery)
    ownership_diag = _sample_diagnostics(
        attempt, outcome="ownership", delivery=delivery, cleanup="unknown"
    )
    infra_diag = _sample_diagnostics(
        attempt, outcome="infrastructure", delivery=delivery
    )

    AssignmentReply(
        attempt=attempt, kind="success", receipt=receipt, diagnostics=success_diag
    )
    with pytest.raises(ValidationError, match="diagnostics disagree with its receipt"):
        AssignmentReply(
            attempt=attempt, kind="success", receipt=receipt, diagnostics=science_diag
        )
    with pytest.raises(ValidationError, match="diagnostics disagree with its receipt"):
        AssignmentReply(
            attempt=attempt,
            kind="success",
            receipt=receipt,
            diagnostics=success_diag.model_copy(update={"seal_digest": "b" * 32}),
        )
    with pytest.raises(ValidationError, match="diagnostics disagree with its receipt"):
        AssignmentReply(
            attempt=attempt,
            kind="success",
            receipt=receipt,
            diagnostics=success_diag.model_copy(update={"delivery": other_delivery}),
        )

    AssignmentReply.failed(
        attempt,
        AssignmentExecutionError("boom", phase="execute", delivery=delivery),
        diagnostics=science_diag,
    )
    with pytest.raises(ValidationError, match="closed delivery"):
        AssignmentReply.failed(
            attempt,
            AssignmentExecutionError("boom", phase="execute", delivery=delivery),
            diagnostics=success_diag,
        )
    with pytest.raises(ValidationError, match="closed delivery"):
        AssignmentReply.failed(
            attempt,
            AssignmentExecutionError("boom", phase="execute", delivery=other_delivery),
            diagnostics=science_diag,
        )

    AssignmentReply.failed(
        attempt, CommandOwnershipError("still running"), diagnostics=ownership_diag
    )
    with pytest.raises(ValidationError, match="unknown ownership"):
        AssignmentReply.failed(
            attempt, CommandOwnershipError("still running"), diagnostics=success_diag
        )

    AssignmentReply.failed(attempt, RuntimeError("crash"), diagnostics=infra_diag)
    with pytest.raises(ValidationError, match="reply outcome"):
        AssignmentReply.failed(attempt, RuntimeError("crash"), diagnostics=success_diag)


@pytest.mark.parametrize("post_error", ["ownership_exit", "invalid_receipt"])
def test_execute_call_directory_drops_stale_success_diagnostics_on_post_science_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, post_error: str
) -> None:
    from contextlib import contextmanager

    from artisan.execution import worker_reply

    plan = compile_definition(Transform)
    attempt = _attempt(plan)
    delivery = DeliveryIdentity.new(attempt)
    payload = b"opaque-payload"
    compatibility = RuntimeCompatibility.model_validate(
        {
            "python_implementation": "CPython",
            "python_version": "3.12.12",
            "cache_tag": "cpython-312",
            "packages": [
                {"name": name, "version": "1"} for name in sorted(TRANSPORT_PACKAGES)
            ],
        }
    )
    header = WorkerTransportHeader(
        compatibility=compatibility, payload_sha256=hashlib.sha256(payload).hexdigest()
    )
    context = AssignmentReplyContext(
        attempt=attempt,
        payload_sha256=header.payload_sha256,
        sensitive_values=(),
    )
    call_dir = tmp_path / "call"
    call_dir.mkdir()
    InertWorkerCall(header, payload, context.model_dump_json().encode()).write(call_dir)
    stale_success = _sample_diagnostics(
        attempt, outcome="success", delivery=delivery, seal_digest="a" * 32
    )

    def fake_worker_call(_prepared: object) -> object:
        worker_reply.record_worker_diagnostics(stale_success)
        if post_error == "invalid_receipt":
            return {"not": "a-sealed-delivery"}
        return SealedDelivery(
            delivery=delivery,
            seal_uri="/staging/delivery/retained-result.json",
            seal_digest="a" * 32,
        )

    @contextmanager
    def failing_attachment(_attachment: object):
        yield
        if post_error == "ownership_exit":
            msg = "command owner failed on exit"
            raise CommandOwnershipError(msg)

    monkeypatch.setattr(worker_reply, "execute_worker_call", fake_worker_call)
    monkeypatch.setattr(worker_reply, "attached_worker_unit", failing_attachment)

    encoded = worker_reply.execute_call_directory(
        call_dir,
        attachment={"socket": "owned"} if post_error == "ownership_exit" else None,
    )
    decoded = AssignmentReply.model_validate_json(encoded)
    assert decoded.kind == (
        "ownership" if post_error == "ownership_exit" else "infrastructure"
    )
    assert decoded.diagnostics is None


def test_dispatch_and_context_carry_public_names_and_refuse_credentials(
    tmp_path: Path,
) -> None:
    root = str(tmp_path)
    curator = CuratorDispatch(
        root,
        root,
        root,
        StorageConfig(),
        tmp_path,
        runtime_env=RUNTIME_ENV,
        public_runtime_env=PUBLIC_RUNTIME_ENV,
    )
    dispatch = curator.for_assignments()
    unit = AdmittedAssignment(
        compile_definition(Transform),
        AdmissionReference(
            attempt=_attempt(compile_definition(Transform)), record_digest="d" * 32
        ),
    )
    context = WorkerExecutionContext.from_dispatch(unit, dispatch)
    for carrier in (curator, dispatch, context):
        assert carrier.public_runtime_env == PUBLIC_RUNTIME_ENV
        with pytest.raises(ValueError, match="recognized credential") as error:
            replace(carrier, public_runtime_env=("API_KEY",))
        assert RUNTIME_ENV["API_KEY"] not in str(error.value)


def test_dispatch_context_and_staged_admission_reject_parent_traversal(
    tmp_path: Path,
) -> None:
    traversal = tmp_path / "a" / ".." / "b"
    valid = tmp_path / "clean"
    with pytest.raises(ValueError, match="normalized absolute path"):
        AssignmentDispatch(traversal, valid, valid, valid)
    with pytest.raises(ValueError, match="normalized absolute path"):
        WorkerExecutionContext(valid, traversal, valid, valid)
    with pytest.raises(ValueError, match="normalized absolute path"):
        CuratorDispatch(str(valid), str(valid), str(valid), StorageConfig(), traversal)
    ref = AdmissionReference(
        attempt=_attempt(compile_definition(Transform)), record_digest="d" * 32
    )
    with (
        pytest.raises(ValueError, match="normalized absolute local path"),
        load_staged_admission(ref, admission_dir=traversal, carriers_root=valid),
    ):
        pass
    with (
        pytest.raises(ValueError, match="normalized absolute local path"),
        load_staged_admission(ref, admission_dir=valid, carriers_root=traversal),
    ):
        pass
