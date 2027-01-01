"""Execute locally staged admissions, without the pipeline store unless they view it."""

from __future__ import annotations

import shutil
from dataclasses import replace
from pathlib import Path
from tempfile import mkdtemp
from typing import TYPE_CHECKING

from fsspec.implementations.local import LocalFileSystem

from artisan.errors import StoreIntegrityError
from artisan.execution.admission_localization import localize_admission
from artisan.execution.application_bootstrap import bootstrap_worker_applications
from artisan.execution.assignment import (
    PreparedAssignmentSoftware,
    execute_assignment,
    verify_assignment,
)
from artisan.execution.assignment_transport import (
    AdmittedAssignment,
    WorkerExecutionContext,
)
from artisan.execution.composition import PlanExecution
from artisan.execution.environments.observed_worker import ObservedWorker
from artisan.execution.worker_directory import resolve_worker_directory
from artisan.execution.worker_reply import record_worker_diagnostics
from artisan.schemas.execution.admission import AdmissionRecord
from artisan.schemas.execution.assignment import StagedDelivery, SuccessfulDelivery
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.storage.io.admission import load_staged_admission
from artisan.storage.io.retained_seal import stage_retained_result
from artisan.storage.io.streamed_seal import StreamedResult, stage_streamed_result
from artisan.utils.command_supervisor import CommandOwnershipError

if TYPE_CHECKING:
    from artisan.storage.core.artifact_store import ArtifactStore


def open_view(
    record: AdmissionRecord, context: WorkerExecutionContext
) -> ArtifactStore | None:
    """Open the store for a unit that was admitted with a view of it, and no other."""
    if record.view is None and context.store_root is None:
        return None
    if record.view is None or context.store_root is None:
        msg = "A worker can reach the store only for a unit admitted with a view of it"
        raise StoreIntegrityError(msg)
    from artisan.storage.core.admitted_store import open_admitted_store

    return open_admitted_store(
        record,
        delta_root=str(context.store_root),
        files_root=str(context.carriers_root),
    )


def execute_staged_assignment(
    admitted: AdmittedAssignment,
    software: PreparedAssignmentSoftware,
    context: WorkerExecutionContext,
    *,
    working_root: Path | None = None,
) -> StagedDelivery:
    """Verify locally staged inputs, run science, and return a staged receipt.

    Reads only the local admission directory and managed carriers, and the store
    if the unit was admitted with a view of it. Writes only to local scratch and
    output staging, and records delivery diagnostics in the active worker reply slot. Preserves input scratch when command closure
    is unknown or working preservation is enabled.
    """
    working_root = resolve_worker_directory(
        working_root, preserve_working=context.preserve_working
    )
    verify_assignment(admitted, software)
    bootstrap_worker_applications(
        context.application_modules,
        qualified_modules=software.application_modules,
        compatibility=software.compatibility if context.application_modules else None,
        allow_unpackaged=isinstance(getattr(software, "worker", None), ObservedWorker),
    )
    local_fs = LocalFileSystem()
    working_root.mkdir(parents=True, exist_ok=True)
    temporary = Path(mkdtemp(prefix="admitted-inputs-", dir=working_root))
    preserve_inputs = context.preserve_working
    try:
        with load_staged_admission(
            admitted.admission,
            admission_dir=context.admission_dir,
            carriers_root=context.carriers_root,
        ) as captured:
            pipeline_run_id = captured.record.pipeline_run_id
            step_number = captured.record.step_number
            assignment = localize_admission(
                admitted,
                captured,
                files_root=str(context.carriers_root),
                directory=temporary / "carriers",
                fs=local_fs,
            )
            assignment = replace(
                assignment, artifact_store=open_view(captured.record, context)
            )
        runtime_keys = tuple(sorted(context.runtime_env))

        def seal(
            successful: SuccessfulDelivery, result: PlanExecution | StreamedResult
        ) -> StagedDelivery:
            if isinstance(result, StreamedResult):
                return stage_streamed_result(
                    str(context.output_staging_root),
                    successful,
                    result,
                    pipeline_run_id=pipeline_run_id,
                    step_number=step_number,
                    fs=local_fs,
                    required_runtime_keys=runtime_keys,
                )
            return stage_retained_result(
                str(context.output_staging_root),
                successful,
                result.projection,
                result.retained_artifacts,
                pipeline_run_id=pipeline_run_id,
                step_number=step_number,
                fs=local_fs,
                artifact_fs=local_fs,
                metadata=result.metadata,
                required_runtime_keys=runtime_keys,
            )

        return execute_assignment(
            assignment,
            software,
            seal,
            working_root=working_root,
            runtime_env=context.runtime_env,
            public_runtime_env=context.public_runtime_env,
            preserve_working=context.preserve_working,
            diagnostic_sink=record_worker_diagnostics,
            diagnostic_storage=StorageConfig(),
        )
    except CommandOwnershipError:
        preserve_inputs = True
        raise
    finally:
        if not preserve_inputs:
            shutil.rmtree(temporary)
