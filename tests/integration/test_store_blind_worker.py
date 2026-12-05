"""Real LocalRunner integration proof for store-blind creator and composite execution."""

from __future__ import annotations

import shutil
from collections.abc import Sequence
from dataclasses import dataclass, replace
from pathlib import Path

import pytest
from fixtures.pipeline_store import pipeline_store

from artisan.composites.base.compiled import CompiledPlan
from artisan.composites.examples import GenerateAndScore
from artisan.execution.assignment_transport import (
    AdmittedAssignment,
    AssignmentDispatch,
)
from artisan.execution.recording.delivery_diagnostics import read_delivery_diagnostics
from artisan.execution.recording.retained_replay import read_replay_configuration
from artisan.operations.examples import DataGenerator, DataTransformer, FileGenerator
from artisan.orchestration import PipelineManager
from artisan.orchestration.runners.assignment import (
    AssignmentHandle,
    AssignmentSoftware,
)
from artisan.orchestration.runners.local import LocalRunner
from artisan.schemas.artifact.csv import CSVArtifact
from artisan.schemas.execution.assignment import AssignmentAttempt, SealedDelivery
from artisan.schemas.execution.delivery_diagnostics import DeliveryDiagnostics
from artisan.schemas.execution.worker_ownership import OwnershipState, WorkerOwner
from artisan.schemas.operation_config.runner_resources import RunnerResources
from artisan.schemas.orchestration.step_lifecycle import (
    CancellationAcknowledgement,
    StepStatus,
)
from artisan.storage import ArtifactStore
from artisan.storage.io.retained_seal import RETAINED_SEAL_FILENAME
from artisan.utils.hashing import compute_content_digest
from artisan.utils.log_paths import failure_log_relative_path
from artisan.utils.path import uri_join, uri_parent

pytestmark = pytest.mark.integration


@dataclass
class _LandingHandle:
    """Rebind a worker-local staged delivery into the controller's staging root."""

    inner: AssignmentHandle
    controller_staging_root: Path
    _landed: SealedDelivery | None = None

    @property
    def attempt(self) -> AssignmentAttempt:
        return self.inner.attempt

    @property
    def worker_owner(self) -> WorkerOwner | None:
        return self.inner.worker_owner

    def result(self, timeout: float | None = None) -> SealedDelivery:
        if self._landed is not None:
            return self._landed
        receipt = self.inner.result(timeout=timeout)
        source_dir = Path(receipt.seal_uri).parent
        target_dir = self.controller_staging_root / receipt.delivery.delivery_id
        if not target_dir.exists():
            shutil.copytree(source_dir, target_dir)
        landed_seal = uri_join(
            str(self.controller_staging_root),
            receipt.delivery.delivery_id,
            RETAINED_SEAL_FILENAME,
        )
        self._landed = SealedDelivery(
            delivery=receipt.delivery,
            seal_uri=landed_seal,
            seal_digest=receipt.seal_digest,
        )
        return self._landed

    def delivery_diagnostics(self) -> DeliveryDiagnostics | None:
        return self.inner.delivery_diagnostics()

    def done(self) -> bool:
        return self.inner.done()

    def ownership_state(self) -> OwnershipState:
        return self.inner.ownership_state()

    def cancel(self) -> CancellationAcknowledgement:
        return self.inner.cancel()


class _StoreBlindLocalRunner:
    """Launch real LocalRunner workers against a store-free copy of admission and carriers."""

    name = "local"

    def __init__(self, isolated_root: Path, cache_root: Path) -> None:
        self._runner = LocalRunner(cache_root=cache_root)
        self._isolated_root = isolated_root
        self._launch_counter = 0

    def resolve(
        self,
        plan: CompiledPlan,
        runner_resources: RunnerResources,
        *,
        application_modules: tuple[str, ...] = (),
    ) -> AssignmentSoftware:
        return self._runner.resolve(
            plan, runner_resources, application_modules=application_modules
        )

    def launch(
        self,
        assignments: Sequence[AdmittedAssignment],
        *,
        software: AssignmentSoftware,
        dispatch: AssignmentDispatch,
    ) -> tuple[AssignmentHandle, ...]:
        self._launch_counter += 1
        sandbox = self._isolated_root / f"pack-{self._launch_counter}"
        admissions = sandbox / "admissions"
        carriers = sandbox / "carriers"
        staging = sandbox / "staging"
        working = sandbox / "working"
        admissions.mkdir(parents=True)
        carriers.mkdir(parents=True)
        staging.mkdir(parents=True)
        working.mkdir(parents=True)

        for unit in assignments:
            rel = Path(unit.attempt.assignment.assignment_id) / str(
                unit.attempt.generation
            )
            shutil.copytree(dispatch.admissions_root / rel, admissions / rel)
        if dispatch.files_root.exists():
            shutil.copytree(dispatch.files_root, carriers, dirs_exist_ok=True)
        assert not (sandbox / "_artisan" / "store.json").exists()

        worker_dispatch = replace(
            dispatch,
            admissions_root=admissions,
            files_root=carriers,
            staging_root=staging,
            working_root=working,
        )
        handles = self._runner.launch(
            assignments, software=software, dispatch=worker_dispatch
        )
        return tuple(
            _LandingHandle(handle, dispatch.staging_root) for handle in handles
        )


def test_real_local_runner_creator_and_composite_execute_store_blind(
    tmp_path: Path,
) -> None:
    delta_root = tmp_path / "store" / "delta"
    staging_root = tmp_path / "store" / "staging"
    working_root = tmp_path / "store" / "working"
    runner = _StoreBlindLocalRunner(
        tmp_path / "isolated-worker-roots", tmp_path / "cache"
    )
    with PipelineManager.create(
        "store-blind-integration",
        str(delta_root),
        str(staging_root),
        working_root=str(working_root),
        default_step_runner=runner,
        display=False,
    ) as pipeline:
        files_step = pipeline.run(
            FileGenerator,
            params={"count": 2, "seed": 7},
            name="generate_files",
        )
        assert files_step.status == StepStatus.SUCCEEDED, files_step.error
        assert files_step.succeeded_count == 1

        data_step = pipeline.run(
            DataGenerator,
            params={"count": 2, "seed": 11},
            name="generate_data",
        )
        assert data_step.status == StepStatus.SUCCEEDED, data_step.error

        transformed = pipeline.run(
            DataTransformer,
            inputs={"dataset": data_step.output("datasets")},
            params={"scale_factor": 2.0, "variants": 1, "seed": 13},
            name="transform_data",
        )
        assert transformed.status == StepStatus.SUCCEEDED, transformed.error

        composite = pipeline.run(
            GenerateAndScore,
            params={"count": 2, "seed": 17},
            name="generate_and_score",
        )
        assert composite.status == StepStatus.SUCCEEDED, composite.error

        committer = pipeline_store(pipeline)
        store = ArtifactStore(
            committer.delta_root, fs=committer.fs, files_root=committer.files_root
        )
        for step_result in (files_step, data_step, transformed, composite):
            step_exec = pipeline._steps.attempts[step_result.step_run_id]
            for handle in step_exec.handles:
                receipt = handle.result()
                diagnostic = read_delivery_diagnostics(
                    receipt.delivery,
                    delta_root=committer.delta_root,
                    fs=committer.fs,
                    expected_seal_digest=receipt.seal_digest,
                )
                assert diagnostic is not None
                assert diagnostic.outcome == "success"
                admission_ref = step_exec.tracker.read_admission(
                    step_result.step_run_id
                ).assignments[receipt.delivery.attempt.assignment.unit_index]
                replay_cfg = read_replay_configuration(
                    receipt,
                    admission=admission_ref,
                    delta_root=committer.delta_root,
                    fs=committer.fs,
                )
                assert replay_cfg.status == "available"

        files_by_step = store.provenance.load_accepted_artifact_ids_by_step("file_ref")
        generated_file_ids = files_by_step[files_step.step_number]
        assert len(generated_file_ids) == 2
        for artifact_id in generated_file_ids:
            artifact = store.get_artifact(artifact_id)
            raw = artifact.read_content()
            assert artifact.content_hash == compute_content_digest(raw)

        csv_by_step = store.provenance.load_accepted_artifact_ids_by_step("csv")
        transformed_ids = set(csv_by_step[transformed.step_number])
        source_ids = set(csv_by_step[data_step.step_number])
        edges = store.provenance.load_edges_df(
            data_step.step_number, transformed.step_number
        )
        assert set(edges["target_artifact_id"].to_list()) == transformed_ids
        assert set(edges["source_artifact_id"].to_list()) <= source_ids


def test_real_local_runner_scientific_failure_publishes_controller_diagnostics_and_log(
    tmp_path: Path,
) -> None:
    delta_root = tmp_path / "store" / "delta"
    staging_root = tmp_path / "store" / "staging"
    working_root = tmp_path / "store" / "working"
    runner = _StoreBlindLocalRunner(
        tmp_path / "isolated-worker-roots", tmp_path / "cache"
    )
    malformed = CSVArtifact.draft(
        b"x,y\nnot_a_number,1.0\n", "malformed.csv"
    ).finalize()
    with PipelineManager.create(
        "store-blind-failure",
        str(delta_root),
        str(staging_root),
        working_root=str(working_root),
        default_step_runner=runner,
        display=False,
    ) as pipeline:
        failed = pipeline.run(
            DataTransformer,
            inputs={"dataset": [malformed]},
            params={"scale_factor": 2.0, "variants": 1, "seed": 5},
            name="failing_transform",
        )
        assert failed.status == StepStatus.FAILED
        assert failed.failed_count == 1

        committer = pipeline_store(pipeline)
        step_exec = pipeline._steps.attempts[failed.step_run_id]
        handle = step_exec.handles[0]
        inline = handle.delivery_diagnostics()
        assert inline is not None
        assert inline.outcome == "science"
        persisted = read_delivery_diagnostics(
            inline.delivery, delta_root=committer.delta_root, fs=committer.fs
        )
        assert persisted == inline
        failure_log = uri_join(
            uri_parent(committer.delta_root),
            "logs",
            "failures",
            failure_log_relative_path(
                inline.delivery.delivery_id, persisted.timestamp_start
            ),
        )
        assert committer.fs.exists(failure_log)
        admission_ref = step_exec.tracker.read_admission(
            failed.step_run_id
        ).assignments[0]
        replay_cfg = read_replay_configuration(
            inline.delivery,
            admission=admission_ref,
            delta_root=committer.delta_root,
            fs=committer.fs,
        )
        assert replay_cfg.status == "available"
