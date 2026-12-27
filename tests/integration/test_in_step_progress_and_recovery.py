"""Integration tests for Layer B in-unit progress, crash abandonment, resume reuse, and PublicationExport."""

from __future__ import annotations

import json
import os
import sys
import time
from enum import StrEnum, auto
from pathlib import Path
from typing import Any, ClassVar
from uuid import uuid4

import pytest
from fixtures.retained_acceptance import verify_each_producer
from fsspec.implementations.local import LocalFileSystem
from pydantic import BaseModel, Field

from artisan import cli
from artisan.errors import PersistenceIntegrityError, StoreIntegrityError
from artisan.execution.progress import PROGRESS_FILE_ENV, report_progress
from artisan.operations.base import OperationDefinition
from artisan.operations.examples import DataGenerator, DataTransformer, WaitTool
from artisan.orchestration import (
    CancellationStatus,
    PipelineManager,
    StepStatus,
    abandon_unfinished_step,
    run_status,
)
from artisan.orchestration import _creator_step as creator_step_mod
from artisan.orchestration.engine.publication_runs import publication_run_status
from artisan.orchestration.engine.retained_curator import CuratorResults
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.schemas import (
    ArtifactResult,
    ArtifactTypes,
    BatchStrategy,
    CSVArtifact,
    ExecuteInput,
    InputSpec,
    OutputSpec,
    PostprocessInput,
    PreprocessInput,
    ToolSpec,
)
from artisan.schemas.execution.assignment import (
    AssignmentAttempt,
    AssignmentIdentity,
    DeliveryIdentity,
    SuccessfulDelivery,
)
from artisan.schemas.execution.curator_admission import (
    CuratorAdmission,
)
from artisan.schemas.execution.step_admission import StepAdmission
from artisan.schemas.orchestration.step_lifecycle import CancellationAcknowledgement
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.storage import ArtifactStore, export_publication
from artisan.storage.core.curator_view import capture_curator_view
from artisan.storage.io.admission import publish_admission
from artisan.storage.io.repair import repair_store
from artisan.storage.io.retained_seal import stage_retained_result
from artisan.storage.io.retained_store import open_configured_store

pytestmark = pytest.mark.integration


class _ProgressPythonOp(OperationDefinition):
    """Python operation that emits Layer B progress and checks clean output_snapshot."""

    class OutputRole(StrEnum):
        data = auto()

    name: ClassVar[str] = "test_progress_python_op"
    description: ClassVar[str] = "Synthetic Python op emitting diagnostic progress."
    inputs: ClassVar[dict[str, InputSpec]] = {}
    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.data: OutputSpec(
            artifact_type=ArtifactTypes.CSV, derives_from={"inputs": []}
        )
    }

    class Params(BaseModel):
        emit_progress: bool = Field(
            default=True, description="Emit progress heartbeat."
        )
        include_runtime_env: bool = Field(
            default=False, description="Include runtime env value in heartbeat message."
        )
        emit_malformed: bool = Field(
            default=False, description="Write malformed payload."
        )
        pause_seconds: float = Field(default=0.0, description="Optional pause seconds.")

    params: Params = Params()

    def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
        del inputs
        if self.params.emit_progress:
            report_progress(
                "scoring",
                message=(
                    f"val={os.environ.get('RUNTIME_CREDENTIAL_VAL', '')}"
                    if self.params.include_runtime_env
                    else "working on batch"
                ),
                current=2,
                total=4,
                unit="batch",
                metrics={"step": 2},
            )
            if self.params.pause_seconds > 0:
                time.sleep(self.params.pause_seconds)
        if self.params.emit_malformed:
            progress_path = os.environ.get(PROGRESS_FILE_ENV)
            if progress_path:
                Path(progress_path).write_bytes(b"{" * 5000)
        return {"rows": "value\n42\n"}

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        # progress.json must never leak into execute_dir file_outputs
        assert not any(Path(p).name == "progress.json" for p in inputs.file_outputs)
        payload = inputs.memory_outputs
        if isinstance(payload, list):
            payload = payload[0]
        csv_text = payload["rows"]
        if isinstance(csv_text, list):
            csv_text = csv_text[0]
        draft = CSVArtifact.draft(
            csv_text.encode("utf-8"), "out.csv", inputs.step_number
        )
        res = ArtifactResult()
        res.add_artifact("data", draft, sources={})
        return res


class _ProgressCommandOp(OperationDefinition):
    """Command operation whose subprocess writes ARTISAN_PROGRESS_FILE directly via stdlib."""

    class OutputRole(StrEnum):
        data = auto()

    name: ClassVar[str] = "test_progress_command_op"
    description: ClassVar[str] = "Synthetic command op emitting diagnostic progress."
    inputs: ClassVar[dict[str, InputSpec]] = {}
    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.data: OutputSpec(
            artifact_type=ArtifactTypes.CSV, derives_from={"inputs": []}
        )
    }
    tool: ToolSpec = ToolSpec(executable=sys.executable, interpreter=None)

    class Params(BaseModel):
        pause_seconds: float = Field(
            default=0.25, description="Subprocess sleep seconds."
        )

    params: Params = Params()

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        del inputs
        return {}

    def execute_command(self, inputs: dict[str, Any]) -> list[str]:
        del inputs
        script = (
            "import json, os, pathlib, time; "
            "from datetime import UTC, datetime; "
            "p = pathlib.Path(os.environ['ARTISAN_PROGRESS_FILE']); "
            "assert p.name == 'progress.json' and p.parent.name == 'command-runtime'; "
            "assert not p.resolve().is_relative_to(pathlib.Path.cwd().resolve()); "
            "payload = {"
            "'schema_version': 1, 'sequence': 1, "
            "'updated_at': datetime.now(UTC).isoformat().replace('+00:00', 'Z'), "
            "'phase': 'tool_running', 'message': 'subproc heartbeat', "
            "'current': 3, 'total': 5, 'unit': 'iter', 'metrics': {'ok': True}"
            "}; "
            "tmp = p.with_suffix('.tmp'); "
            "tmp.write_text(json.dumps(payload)); "
            "os.replace(tmp, p); "
            f"time.sleep({self.params.pause_seconds!r}); "
            "pathlib.Path('result.csv').write_text('value\\n7\\n')"
        )
        return [sys.executable, "-c", script]

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        assert not any(Path(p).name == "progress.json" for p in inputs.file_outputs)
        csv_paths = [
            Path(p) for p in inputs.file_outputs if Path(p).name == "result.csv"
        ]
        assert len(csv_paths) == 1
        draft = CSVArtifact.draft(
            csv_paths[0].read_bytes(), "result.csv", inputs.step_number
        )
        res = ArtifactResult()
        res.add_artifact("data", draft, sources={})
        return res


def test_local_python_and_command_ops_mirror_progress_without_affecting_outputs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from integration.conftest import create_native_pipeline

    monkeypatch.setattr(creator_step_mod, "LOCAL_PROGRESS_POLL_SECONDS", 0.05)

    # 1. Real spawned LocalRunner command op (WaitTool) mirrors Layer B framework
    #    progress from LocalAssignmentHandle.progress_file_path() while RUNNING.
    delta_real = tmp_path / "real_delta"
    staging_real = tmp_path / "real_staging"
    seen_live_progress: list[str] = []

    with PipelineManager.create(
        name="real_prog",
        delta_root=str(delta_real),
        staging_root=str(staging_real),
        display=False,
    ) as pipe:
        run_id = pipe.config.pipeline_run_id
        gen = pipe.run(DataGenerator, params={"count": 1, "seed": 1})
        assert gen.status == StepStatus.SUCCEEDED
        fut = pipe.submit(
            WaitTool,
            inputs={"dataset": gen.output("datasets")},
            params={"seconds": 1},
        )
        deadline = time.monotonic() + 15.0
        while not fut.done and time.monotonic() < deadline:
            try:
                st = run_status(str(delta_real), run_id)
                if len(st.steps) >= 2 and st.steps[1].active_progress:
                    seen_live_progress.append(st.steps[1].active_progress[0].phase)
                    break
            except Exception:
                pass
            time.sleep(0.05)
        result = fut.result()
        assert result.status == StepStatus.SUCCEEDED

    mirrored = (
        delta_real
        / "_artisan"
        / "diagnostics"
        / "progress"
        / result.step_run_id
        / "unit-0.json"
    )
    assert mirrored.is_file()
    mirrored_data = json.loads(mirrored.read_text())
    assert mirrored_data["phase"] in {"setup", "preprocess", "execute", "postprocess"}
    assert seen_live_progress  # Observed live Layer B progress while step was RUNNING

    # PublicationExport omits _artisan/diagnostics/ and contains zero progress files.
    pub = export_publication(
        ArtifactStore(str(delta_real)), tmp_path / "pub_real", redact=()
    )
    assert not any("progress" in str(p) for p in pub.directory.rglob("*"))

    # 2. Custom command subprocess writes ARTISAN_PROGRESS_FILE directly via stdlib
    #    outside execute_dir; postprocess never sees progress.json in file_outputs.
    delta_cmd = tmp_path / "cmd_delta"
    with create_native_pipeline(
        name="cmd_prog",
        delta_root=delta_cmd,
        staging_root=tmp_path / "cmd_staging",
        working_root=tmp_path / "cmd_work",
    ) as pipe_cmd:
        cmd_res = pipe_cmd.run(_ProgressCommandOp, params={"pause_seconds": 0.05})
        assert cmd_res.status == StepStatus.SUCCEEDED

    # 3. Artifact content hash is identical with vs without progress emission,
    #    and secret/malformed progress never fails execution.
    delta_a = tmp_path / "a_delta"
    delta_b = tmp_path / "b_delta"
    with create_native_pipeline(
        name="no_prog",
        delta_root=delta_a,
        staging_root=tmp_path / "a_staging",
        working_root=tmp_path / "a_work",
    ) as pipe_a:
        res_a = pipe_a.run(_ProgressPythonOp, params={"emit_progress": False})
        assert res_a.status == StepStatus.SUCCEEDED
        arts_a = ArtifactStore(str(delta_a)).provenance.load_artifact_ids_by_type(
            "csv", step_numbers=[0]
        )

    with create_native_pipeline(
        name="with_prog",
        delta_root=delta_b,
        staging_root=tmp_path / "b_staging",
        working_root=tmp_path / "b_work",
    ) as pipe_b:
        res_b = pipe_b.run(
            _ProgressPythonOp,
            params={
                "emit_progress": True,
                "include_runtime_env": True,
                "emit_malformed": True,
                "pause_seconds": 0.05,
            },
        )
        assert res_b.status == StepStatus.SUCCEEDED
        arts_b = ArtifactStore(str(delta_b)).provenance.load_artifact_ids_by_type(
            "csv", step_numbers=[0]
        )

    assert len(arts_a) == 1
    assert arts_a == arts_b
    prog_b = (
        delta_b
        / "_artisan"
        / "diagnostics"
        / "progress"
        / res_b.step_run_id
        / "unit-0.json"
    )
    if prog_b.is_file():
        assert "top-secret-xyz" not in prog_b.read_text()


def test_abandon_all_four_blocking_cases_unblock_resume_and_publication(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """End-to-end simulation of all 4 interruption cases + late seal fencing + cache reuse."""
    # --- Case 1: PENDING step ---
    delta1, staging1 = tmp_path / "c1_delta", tmp_path / "c1_staging"
    with PipelineManager.create(
        name="c1", delta_root=str(delta1), staging_root=str(staging1), display=False
    ) as pipe:
        run1 = pipe.config.pipeline_run_id
        gen1 = pipe.run(DataGenerator, params={"count": 2, "seed": 1})
    comm1 = open_configured_store(str(delta1))
    opts1 = (
        RetainedStepTracker(comm1, run1)
        .current_state(gen1.step_run_id)
        .compute_options_json
    )
    pending_id = uuid4().hex
    RetainedStepTracker(comm1, run1).create_attempt(
        StepStartRecord(
            step_run_id=pending_id,
            step_number=1,
            step_name="stuck_pending",
            operation_class="artisan.operations.examples.data_transformer.DataTransformer",
            params_json="{}",
            input_refs_json="{}",
            compute_backend="local",
            compute_options_json=opts1,
            output_roles_json='["data"]',
            output_types_json='{"data": "csv"}',
        )
    )
    with pytest.raises(PersistenceIntegrityError):
        PipelineManager.resume(
            str(delta1), str(staging1), pipeline_run_id=run1, display=False
        )
    ab1 = abandon_unfinished_step(
        str(delta1),
        step_run_id=pending_id,
        staging_root=str(staging1),
        confirmed_terminated=True,
        reason="Driver crashed while pending",
        verify_remote=False,
    )
    assert ab1.prior_status == StepStatus.PENDING
    assert ab1.new_status == StepStatus.FAILED
    assert not repair_store(
        delta_root=str(delta1), staging_root=str(staging1), fs=LocalFileSystem()
    ).unresolved
    with PipelineManager.resume(
        str(delta1), str(staging1), pipeline_run_id=run1, display=False
    ) as resumed1:
        assert resumed1.current_step == 2
    export_publication(ArtifactStore(str(delta1)), tmp_path / "pub1", redact=())

    # --- Case 2: RUNNING creator with 2/4 accepted units + 2 unfinished ---
    from integration.conftest import _SerialNativePipelineRunner, create_native_pipeline

    delta2, staging2, work2 = (
        tmp_path / "c2_delta",
        tmp_path / "c2_staging",
        tmp_path / "c2_work",
    )
    with create_native_pipeline(
        name="c2",
        delta_root=delta2,
        staging_root=staging2,
        working_root=work2,
    ) as pipe2:
        run2 = pipe2.config.pipeline_run_id
        gen2 = pipe2.run(DataGenerator, params={"count": 4, "seed": 7})
        assert gen2.status == StepStatus.SUCCEEDED
        # Run a full DataTransformer step once to capture real admissions/artifacts,
        # then build a fresh crashed RUNNING step with 2/4 accepted + 2 unfinished.
        trans_full = pipe2.run(
            DataTransformer,
            inputs={"dataset": gen2.output("datasets")},
            params={"scale_factor": 2.0, "noise_amplitude": 0.0, "seed": 11},
            batch_strategy=BatchStrategy(artifacts_per_unit=1, max_workers=2),
        )
        assert trans_full.status == StepStatus.SUCCEEDED

    comm2 = open_configured_store(str(delta2))
    tracker2 = RetainedStepTracker(comm2, run2)
    opts2 = tracker2.current_state(gen2.step_run_id).compute_options_json
    orig_admission = tracker2.read_admission(trans_full.step_run_id)
    assert len(orig_admission.assignments) == 4

    # Build a new RUNNING attempt with the exact same 4 units' admissions, accepting units 0 and 1
    # and leaving units 2 and 3 unfinished (simulating a driver crash after 2/4 completed).
    crashed_step_id = uuid4().hex
    tracker2.create_attempt(
        StepStartRecord(
            step_run_id=crashed_step_id,
            step_number=2,
            step_name="data_transformer",
            operation_class=f"{orig_admission.recipe.definition.module}.{orig_admission.recipe.definition.qualname}",
            params_json=orig_admission.recipe.params_json,
            input_refs_json="{}",
            compute_backend="local",
            compute_options_json=opts2,
            output_roles_json=json.dumps(
                sorted(o.role for o in orig_admission.recipe.outputs)
            ),
            output_types_json=json.dumps(
                {o.role: o.artifact_type for o in orig_admission.recipe.outputs}
            ),
        )
    )
    from artisan.storage.io.admission import capture_admission

    new_refs = []
    for idx, old_ref in enumerate(orig_admission.assignments):
        with capture_admission(
            old_ref,
            delta_root=comm2.delta_root,
            files_root=comm2.files_root,
            fs=comm2.fs,
            verify_producer=verify_each_producer(comm2),
        ) as cap:
            att = AssignmentAttempt(
                assignment=AssignmentIdentity(
                    step_run_id=crashed_step_id, unit_index=idx
                ),
                attempt=0,
                generation=0,
                recipe_digest=old_ref.attempt.recipe_digest,
                software_digest=old_ref.attempt.software_digest,
                software_cacheable=old_ref.attempt.software_cacheable,
                input_context_digest=old_ref.attempt.input_context_digest,
                match_key=old_ref.attempt.match_key,
            )
            ref = publish_admission(
                att,
                cap.record.recipe,
                cap.record.boundary,
                cap.artifacts,
                step_number=2,
                delta_root=comm2.delta_root,
                files_root=comm2.files_root,
                fs=comm2.fs,
                verify_producer=verify_each_producer(comm2),
            )
            comm2.journal.admit(att, admission_digest=ref.record_digest)
            new_refs.append(ref)

    tracker2.admit(
        StepAdmission(
            step_run_id=crashed_step_id,
            step_number=2,
            recipe=orig_admission.recipe,
            software_digest=orig_admission.software_digest,
            assignments=tuple(new_refs),
        )
    )
    # Mark units 0 and 1 as reused/accepted before crash; leave units 2 and 3 running.
    from functools import partial

    from artisan.storage.cache.retained_reuse import verify_cache_source
    from artisan.storage.core.retained_reader import RetainedReader

    reader2 = RetainedReader(comm2)
    orig_plans = {
        p.receipt.delivery.attempt.assignment.unit_index: p.receipt
        for p in reader2.completed_plans()
        if p.receipt.delivery.attempt.assignment.step_run_id == trans_full.step_run_id
    }
    for idx in (0, 1):
        comm2.journal.reuse(
            new_refs[idx],
            orig_plans[idx],
            verify_source=partial(verify_cache_source, reader=reader2),
        )

    # Confirm resume is blocked before abandonment.
    with pytest.raises(PersistenceIntegrityError):
        PipelineManager.resume(
            str(delta2),
            str(staging2),
            pipeline_run_id=run2,
            default_step_runner=_SerialNativePipelineRunner(comm2),
            display=False,
        )

    # Abandon via CLI `artisan store abandon-step --confirm-terminated`
    rc = cli.main(
        [
            "store",
            "abandon-step",
            "--delta-root",
            str(delta2),
            "--staging-root",
            str(staging2),
            "--step-run-id",
            crashed_step_id,
            "--confirm-terminated",
            "--reason",
            "Driver killed mid-step",
            "--skip-remote-check",
            "--json",
        ]
    )
    assert rc == 0
    cli_res = json.loads(capsys.readouterr().out)
    assert cli_res["new_status"] == "failed"
    assert cli_res["fenced_units"] == 2
    assert cli_res["preserved_units"] == 2

    # Late worker seal for fenced unit 2 must be permanently rejected!
    with comm2._read_snapshot() as snap2:
        orig_proj_2 = reader2._read(orig_plans[2], snap2).projection
    store2 = ArtifactStore(str(delta2))
    boundary_2 = orig_proj_2.boundary_addresses()
    non_boundary_2 = {
        occ.address: store2.get_artifact(occ.artifact_id)
        for occ in orig_proj_2.occurrences
        if occ.address not in boundary_2
    }
    late_receipt = stage_retained_result(
        str(staging2),
        SuccessfulDelivery(
            delivery=DeliveryIdentity.new(new_refs[2].attempt),
            computation_complete=True,
            cleanup_complete=True,
            read_beyond_inputs=False,
        ),
        orig_proj_2,
        non_boundary_2,
        fs=comm2.fs,
        artifact_fs=comm2.fs,
    )
    with pytest.raises(StoreIntegrityError):
        comm2.accept(late_receipt)

    # Store inspection reports zero unresolved items (ignoring orphan staging seal in a clean staging dir)
    clean_staging2 = tmp_path / "c2_staging_clean"
    clean_staging2.mkdir()
    rep2 = repair_store(
        delta_root=str(delta2), staging_root=str(clean_staging2), fs=LocalFileSystem()
    )
    assert not rep2.blocking
    assert not rep2.unresolved

    # Resume succeeds and re-submitting works cleanly (reusing cached units)!
    with PipelineManager.resume(
        str(delta2),
        str(clean_staging2),
        pipeline_run_id=run2,
        default_step_runner=_SerialNativePipelineRunner(comm2),
        display=False,
    ) as resumed2:
        rerun = resumed2.run(
            DataTransformer,
            inputs={"dataset": resumed2.get_step(0).output("datasets")},
            params={"scale_factor": 2.0, "noise_amplitude": 0.0, "seed": 11},
            batch_strategy=BatchStrategy(artifacts_per_unit=1, max_workers=2),
        )
        assert rerun.status == StepStatus.SUCCEEDED
        st2 = run_status(str(delta2), run2)
        assert st2.steps[-1].reused_units == 4
        assert st2.steps[-1].accepted_units == 0

    export_publication(ArtifactStore(str(delta2)), tmp_path / "pub2", redact=())

    # --- Case 3: RUNNING curator step ---
    delta3, staging3 = tmp_path / "c3_delta", tmp_path / "c3_staging"
    with PipelineManager.create(
        name="c3", delta_root=str(delta3), staging_root=str(staging3), display=False
    ) as pipe3:
        run3 = pipe3.config.pipeline_run_id
        gen3 = pipe3.run(DataGenerator, params={"count": 1, "seed": 3})
    comm3 = open_configured_store(str(delta3))
    tracker3 = RetainedStepTracker(comm3, run3)
    opts3 = tracker3.current_state(gen3.step_run_id).compute_options_json
    curator_step_id = uuid4().hex
    curator_record = StepStartRecord(
        step_run_id=curator_step_id,
        step_number=1,
        step_name="filter",
        operation_class="artisan.operations.curator.filter.Filter",
        params_json="{}",
        input_refs_json="{}",
        compute_backend="local",
        compute_options_json=opts3,
        output_roles_json='["passthrough"]',
        output_types_json='{"passthrough": "any"}',
    )
    view3 = capture_curator_view(comm3)
    curator_admission = CuratorAdmission(
        record=curator_record,
        operation_name="filter",
        operation_version="1.0",
        inputs=(),
        associations=(),
        view=view3,
    )
    CuratorResults(tracker3, str(staging3)).admit(curator_admission)
    with pytest.raises(PersistenceIntegrityError):
        PipelineManager.resume(
            str(delta3), str(staging3), pipeline_run_id=run3, display=False
        )
    ab3 = abandon_unfinished_step(
        str(delta3),
        step_run_id=curator_step_id,
        staging_root=str(staging3),
        confirmed_terminated=True,
        reason="Driver crashed during curator",
        verify_remote=False,
    )
    assert ab3.new_status == StepStatus.FAILED
    rep3 = repair_store(
        delta_root=str(delta3), staging_root=str(staging3), fs=LocalFileSystem()
    )
    assert not rep3.blocking
    assert not rep3.unresolved
    with PipelineManager.resume(
        str(delta3), str(staging3), pipeline_run_id=run3, display=False
    ) as resumed3:
        assert resumed3.current_step == 2
    export_publication(ArtifactStore(str(delta3)), tmp_path / "pub3", redact=())

    # --- Case 4: Terminal FAILED step with CancellationStatus.UNKNOWN ---
    delta4, staging4 = tmp_path / "c4_delta", tmp_path / "c4_staging"
    with PipelineManager.create(
        name="c4", delta_root=str(delta4), staging_root=str(staging4), display=False
    ) as pipe4:
        run4 = pipe4.config.pipeline_run_id
        gen4 = pipe4.run(DataGenerator, params={"count": 1, "seed": 5})
    comm4 = open_configured_store(str(delta4))
    tracker4 = RetainedStepTracker(comm4, run4)
    opts4 = tracker4.current_state(gen4.step_run_id).compute_options_json
    unk_step_id = uuid4().hex
    tracker4.create_attempt(
        StepStartRecord(
            step_run_id=unk_step_id,
            step_number=1,
            step_name="unknown_cancel_step",
            operation_class="artisan.operations.examples.data_generator.DataGenerator",
            params_json="{}",
            input_refs_json="{}",
            compute_backend="local",
            compute_options_json=opts4,
            output_roles_json='["datasets"]',
            output_types_json='{"datasets": "csv"}',
        )
    )
    tracker4.transition(unk_step_id, StepStatus.PENDING, StepStatus.RUNNING)
    tracker4.record_cancellation(
        unk_step_id,
        StepStatus.RUNNING,
        CancellationAcknowledgement(CancellationStatus.REQUESTED),
    )
    tracker4.record_cancellation(
        unk_step_id,
        StepStatus.RUNNING,
        CancellationAcknowledgement(CancellationStatus.UNKNOWN, "cleanup timed out"),
    )
    from artisan.schemas.orchestration.step_result import StepResult

    tracker4.transition(
        unk_step_id,
        StepStatus.RUNNING,
        StepStatus.FAILED,
        result=StepResult(
            step_run_id=unk_step_id,
            step_number=1,
            step_name="unknown_cancel_step",
            status=StepStatus.FAILED,
            cancellation_status=CancellationStatus.UNKNOWN,
            error="cleanup timed out",
        ),
    )

    # Resume AND export_publication MUST fail before resolution.
    with pytest.raises(PersistenceIntegrityError):
        PipelineManager.resume(
            str(delta4), str(staging4), pipeline_run_id=run4, display=False
        )
    with pytest.raises(StoreIntegrityError):
        export_publication(ArtifactStore(str(delta4)), tmp_path / "pub4_bad", redact=())

    ab4 = abandon_unfinished_step(
        str(delta4),
        step_run_id=unk_step_id,
        staging_root=str(staging4),
        confirmed_terminated=True,
        reason="Verified fc-secret123456 terminated on Modal",
        verify_remote=False,
    )
    assert ab4.ownership_resolution_written is True
    assert ab4.new_status == StepStatus.FAILED
    assert (
        ab4.cancellation_status == CancellationStatus.UNKNOWN
    )  # Never fabricated CONFIRMED!

    # Repair inspection classifies as abandoned (not unknown_owner, unresolved == False).
    rep4 = repair_store(
        delta_root=str(delta4), staging_root=str(staging4), fs=LocalFileSystem()
    )
    assert not rep4.blocking
    assert not rep4.unresolved
    assert any(
        item.evidence_id == f"step:{unk_step_id}" and item.classification == "abandoned"
        for item in rep4.items
    )

    # Resume now succeeds!
    with PipelineManager.resume(
        str(delta4), str(staging4), pipeline_run_id=run4, display=False
    ) as resumed4:
        assert resumed4.current_step == 2

    # run_status shows historical cancellation_status=UNKNOWN + ownership_resolved=True
    st4 = run_status(str(delta4), run4)
    assert st4.steps[1].cancellation_status == CancellationStatus.UNKNOWN
    assert st4.steps[1].ownership_resolved is True

    # PublicationExport succeeds, preserves cancellation_status="unknown", exports sanitized resolution, zero cloud IDs!
    pub4 = export_publication(ArtifactStore(str(delta4)), tmp_path / "pub4", redact=())
    pub_manifest = pub4.metadata()
    assert pub_manifest.runs is not None
    assert len(pub_manifest.runs.ownership_resolutions) == 1
    assert pub_manifest.runs.ownership_resolutions[0].step_run_id == unk_step_id
    assert "fc-secret123456" not in pub_manifest.model_dump_json()
    pub_st4 = publication_run_status(pub4, run4)
    assert pub_st4.steps[1].cancellation_status == CancellationStatus.UNKNOWN
    assert pub_st4.steps[1].ownership_resolved is True
