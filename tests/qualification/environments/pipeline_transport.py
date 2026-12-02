"""Qualify the public pipeline factory through real observed local child workers.

Run with PYTHONDONTWRITEBYTECODE=1 and TMPDIR pointing to an owned local scratch
root. The report measures code from the editable checkout. The runner uses the
current interpreter.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import shutil
from pathlib import Path
from tempfile import mkdtemp

from observed_launches import ObservedLaunches

from artisan.execution.curator_worker import LocalCuratorHandle
from artisan.execution.environments.observed_worker import ObservedWorker
from artisan.execution.local_worker import LocalAssignmentHandle
from artisan.execution.worker_requirements import observed_definition_sources
from artisan.operations.curator.ingest_csv import IngestCSV
from artisan.operations.curator.merge import Merge
from artisan.operations.examples.data_transformer import DataTransformer
from artisan.orchestration import PipelineManager
from artisan.orchestration.engine.current_outputs import read_current_step_outputs
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.orchestration.runner_api import AssignmentHandle, CuratorHandle
from artisan.orchestration.runners.local import LocalRunner
from artisan.schemas.execution.worker_ownership import OwnershipState
from artisan.schemas.orchestration.step_lifecycle import StepDisposition, StepStatus
from artisan.schemas.orchestration.step_result import StepResult
from artisan.storage.core.retained_reader import AcceptedArtifact
from artisan.storage.io.admission import read_admission_record
from artisan.storage.io.curator_admission import read_curator_admission
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_store import open_configured_store
from artisan.utils.hashing import canonical_json_bytes


def _source_hashes() -> dict[str, str]:
    _, sources = observed_definition_sources(
        (IngestCSV, DataTransformer, Merge), (LocalRunner,)
    )
    return {
        f"{name}/{logical}": hashlib.sha256(path.read_bytes()).hexdigest()
        for name, files in sources.items()
        for logical, path in files.items()
    }


def _output(
    store: RetainedCommitter, result: StepResult, role: str
) -> tuple[AcceptedArtifact, ...]:
    assert result.status == StepStatus.SUCCEEDED, result.error
    assert result.disposition == StepDisposition.EXECUTED
    assert result.step_run_id is not None
    groups = read_current_step_outputs(store, result.step_run_id)
    return next(group.occurrences for group in groups if group.role == role)


def _execution_report(
    store: RetainedCommitter,
    tracker: RetainedStepTracker,
    result: StepResult,
    pack: tuple[AssignmentHandle | CuratorHandle, ...],
) -> dict[str, object]:
    (handle,) = pack
    assert result.step_run_id is not None
    assert isinstance(handle, (LocalCuratorHandle, LocalAssignmentHandle))
    assert handle.done()
    assert handle.ownership_state() == OwnershipState.CLOSED
    worker = handle._profile.worker
    assert isinstance(worker, ObservedWorker)
    if isinstance(handle, LocalCuratorHandle):
        admission = read_curator_admission(
            handle.admission,
            delta_root=store.delta_root,
            fs=store.fs,
        )
        cacheable, digest = admission.software_cacheable, admission.software_digest
        admission_digest = admission.digest
    else:
        assert isinstance(handle, LocalAssignmentHandle)
        cacheable, digest = (
            handle.attempt.software_cacheable,
            handle.attempt.software_digest,
        )
        admission_digest = tracker.read_admission(result.step_run_id).digest
    assert not cacheable
    owner = handle.worker_owner
    if owner is not None:
        assert owner.ownership_state() == OwnershipState.CLOSED
    state = tracker.current_state(result.step_run_id)
    return {
        "step_run_id": state.step_run_id,
        "operation": state.step_name,
        "status": state.status.value,
        "disposition": state.disposition.value
        if state.disposition is not None
        else None,
        "software_digest": digest,
        "software_cacheable": cacheable,
        "admission_digest": admission_digest,
        "worker_interpreter": str(worker.executable),
        "worker_executable_sha256": worker.executable_sha256,
        "worker_packages": [
            {"name": package.name, "version": package.version, "digest": package.digest}
            for package in worker.compatibility.packages
        ],
        "handle_type": type(handle).__name__,
        "handles": 1,
        "owner_states": [owner.ownership_state().value] if owner is not None else [],
        "accepted_outputs": [
            {
                "role": group.role,
                "occurrences": [
                    {
                        "artifact_id": item.artifact.artifact_id,
                        "artifact_type": item.artifact.artifact_type,
                        "producer": item.reference.model_dump(mode="json"),
                    }
                    for item in group.occurrences
                ],
            }
            for group in read_current_step_outputs(store, state.step_run_id)
        ],
        "closed": True,
    }


def run() -> dict[str, object]:
    before = _source_hashes()
    root = Path(mkdtemp(prefix="artisan-pipeline-transport-"))
    pipeline: PipelineManager | None = None
    try:
        observed = ObservedLaunches(
            LocalRunner(cache_root=root / "no-install-cache"),
            environment={"SYNTHETIC_LITERAL": "literal $HOME with spaces"},
        )
        pipeline = PipelineManager.create(
            "qualification-pipeline",
            str(root / "delta"),
            str(root / "staging"),
            files_root=str(root / "files"),
            working_root=str(root / "working"),
            default_step_runner=observed,
        )
        store = open_configured_store(
            pipeline.config.delta_root, files_root=pipeline.config.files_root
        )
        tracker = RetainedStepTracker(store, pipeline.config.pipeline_run_id)
        source = root / "input.csv"
        original = b"id,x,y,z,score\nsample,1,2,3,4\n"
        source.write_bytes(original)
        params = {"scale_factor": 2.0, "noise_amplitude": 0.0, "seed": 1}
        with pipeline:
            ingested = pipeline.run(IngestCSV, inputs=[str(source)])
            imported = _output(store, ingested, "csv")
            assert len(imported) == 1
            assert imported[0].artifact.content == original
            source.unlink()
            transformed_future = pipeline.submit(
                DataTransformer,
                inputs={"dataset": ingested.output("csv")},
                params=params,
            )
            merged_future = pipeline.submit(
                Merge,
                inputs={
                    "original": ingested.output("csv"),
                    "transformed": transformed_future.output("dataset"),
                },
            )
            transformed = transformed_future.result(timeout=120)
            merged = merged_future.result(timeout=120)
            outputs = _output(store, transformed, "dataset")
            assert len(outputs) == 1
            content = outputs[0].artifact.content
            assert content is not None
            row = next(csv.DictReader(io.StringIO(content.decode())))
            assert row["id"] == "sample"
            assert [float(row[key]) for key in ("x", "y", "z", "score")] == [2, 4, 6, 8]
            combined = _output(store, merged, "merged")
            assert {item.artifact.artifact_id for item in combined} == {
                imported[0].artifact.artifact_id,
                outputs[0].artifact.artifact_id,
            }
            _verify_inputs(
                store,
                tracker,
                transformed,
                observed.packs[2][0],
                imported[0],
                outputs[0],
            )
            repeated = pipeline.run(
                DataTransformer,
                inputs={"dataset": ingested.output("csv")},
                params=params,
            )
            assert _output(store, repeated, "dataset")[0].artifact.content == content
            reports = [
                _execution_report(store, tracker, result, pack)
                for result, pack in zip(
                    (ingested, transformed, merged, repeated),
                    observed.packs,
                    strict=True,
                )
            ]
            assert len(reports) == 4
            assert not source.exists()
            assert not list(Path(pipeline.config.working_root).iterdir())
            assert not (root / "no-install-cache").exists()
        assert pipeline.ownership_state() == OwnershipState.CLOSED
        after = _source_hashes()
        assert before == after
        report = {
            "runtime_kind": "observed-current-interpreter",
            "installed_build": False,
            "public_pipeline_factory": True,
            "steps": reports,
            "source_inventory_before": before,
            "source_inventory_after": after,
            "source_digest": hashlib.sha256(canonical_json_bytes(before)).hexdigest(),
            "source_unchanged": True,
            "original_removed_after_ingestion": True,
            "exact_upstream_references": True,
            "transformed_values": [2, 4, 6, 8],
            "sync_async_verified": True,
            "observed_repeat_executed": True,
            "no_environment_preparation": True,
            "workers_closed": True,
        }
    finally:
        if pipeline is not None and pipeline.ownership_state() == OwnershipState.CLOSED:
            shutil.rmtree(root)
    assert not root.exists()
    return {**report, "scratch_closed": True}


def _verify_inputs(
    store: RetainedCommitter,
    tracker: RetainedStepTracker,
    result: StepResult,
    handle: AssignmentHandle | CuratorHandle,
    imported: AcceptedArtifact,
    transformed: AcceptedArtifact,
) -> None:
    assert result.step_run_id is not None
    admission = tracker.read_admission(result.step_run_id)
    assert len(admission.assignments) == 1
    record = read_admission_record(
        admission.assignments[0],
        delta_root=store.delta_root,
        fs=store.fs,
    )
    assert [item.producer for item in record.boundary.input_attribution] == [
        imported.reference
    ]
    assert isinstance(handle, LocalCuratorHandle)
    selected = read_curator_admission(
        handle.admission,
        delta_root=store.delta_root,
        fs=store.fs,
    )
    assert {
        role.role: tuple(member.producers for member in role.members)
        for role in selected.inputs
    } == {
        "original": ((imported.reference,),),
        "transformed": ((transformed.reference,),),
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    args.report.write_text(json.dumps(run(), indent=2) + "\n")


if __name__ == "__main__":
    main()
