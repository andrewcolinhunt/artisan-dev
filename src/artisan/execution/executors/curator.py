"""Execute curator operations via the single-phase execute_curator lifecycle.

Curator operations receive DataFrames of artifact IDs and return an artifact
collection, an artifact stream, or a passthrough result containing existing IDs.
Routing is decided by ``is_curator_operation``, which checks whether the
operation class overrides ``execute_curator``.
"""

from __future__ import annotations

import logging
import time
from contextlib import nullcontext
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any

import polars as pl

from artisan.execution.context.builder import build_execution_context
from artisan.execution.curator_definition import verify_curator_definition
from artisan.execution.curator_resources import curator_resources
from artisan.execution.executors.curator_stream import handle_artifact_stream
from artisan.execution.inputs.instantiation import hydrate_associated
from artisan.execution.lineage.builder import build_edges
from artisan.execution.lineage.enrich import (
    build_artifact_edges_from_types,
    require_artifact_type,
)
from artisan.execution.lineage.validation import (
    validate_artifacts_match_specs,
    validate_lineage_completeness,
    validate_lineage_integrity,
)
from artisan.execution.models.execution_unit import ExecutionUnit
from artisan.execution.recording.commands import (
    capture_commands,
    command_snapshot,
    sanitize_diagnostic,
)
from artisan.execution.recording.durable import configuration_recorder
from artisan.execution.recording.parquet_writer import StagingResult
from artisan.execution.recording.recorder import (
    error_envelope_dict,
    execution_is_sealed,
    record_execution_failure,
    record_execution_success,
    record_passthrough,
)
from artisan.execution.recording.replay_snapshot import (
    ReplayRecordingFields,
    replay_recording_fields,
    verify_replay_worker,
)
from artisan.execution.utils import (
    finalize_artifacts,
    generate_execution_run_id,
    validate_curator_metadata,
    validate_passthrough_result,
)
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.registry.discovery import bootstrap_applications
from artisan.schemas.execution.command_record import CommandRecording
from artisan.schemas.execution.curator_result import (
    ArtifactResult,
    ArtifactStreamResult,
    PassthroughResult,
)
from artisan.schemas.execution.execution_context import ExecutionContext
from artisan.schemas.execution.replay import ReplaySnapshot
from artisan.schemas.execution.worker_config import WorkerConfig
from artisan.schemas.specs.input_models import CuratorInput
from artisan.storage.cache.curator_dependencies import CuratorReadRecorder
from artisan.storage.core.artifact_store import ArtifactStore
from artisan.storage.core.curator_view import CuratorView
from artisan.utils.command_supervisor import (
    check_command_scope,
    close_command_scope,
    managed_invocation,
)
from artisan.utils.hashing import serialize_params
from artisan.utils.timing import phase_timer
from artisan.utils.traceback import format_error

logger = logging.getLogger(__name__)


def is_curator_operation(op: type[OperationDefinition] | OperationDefinition) -> bool:
    """Return True if the operation overrides execute_curator."""
    op_class = op if isinstance(op, type) else type(op)
    return (
        hasattr(op_class, "execute_curator")
        and op_class.execute_curator is not OperationDefinition.execute_curator
    )


def _handle_artifact_result(
    result: ArtifactResult,
    operation: OperationDefinition,
    artifact_store: ArtifactStore,
    execution_context: ExecutionContext,
    inputs: dict[str, list[str]],
    timestamp_end: datetime,
    command_recording: CommandRecording,
    replay_snapshot: ReplaySnapshot,
    replay_of_execution_run_id: str | None,
    user_overrides: dict[str, Any] | None = None,
) -> StagingResult:
    """Finalize, validate, and stage new artifacts from a curator result."""
    validate_artifacts_match_specs(
        result.artifacts, operation.outputs, allow_dynamic_outputs=True
    )
    validate_lineage_integrity(
        result.lineage, inputs, result.artifacts, operation.outputs
    )
    validate_lineage_completeness(result.artifacts, operation.outputs, result.lineage)
    for artifacts in result.artifacts.values():
        for artifact in artifacts:
            if artifact.is_draft:
                artifact.origin_step_number = execution_context.step_number
    finalized = finalize_artifacts(result.artifacts)
    source_ids = {
        mapping.source_artifact_id
        for mappings in result.lineage.values()
        for mapping in mappings
        if mapping.source_artifact_id is not None
    }
    artifact_types = (
        artifact_store.provenance.load_type_map(sorted(source_ids))
        if source_ids
        else {}
    )
    for source_id in source_ids:
        require_artifact_type(source_id, artifact_types)
    artifact_types.update(
        {
            artifact.artifact_id: artifact.artifact_type
            for artifacts in finalized.values()
            for artifact in artifacts
            if artifact.artifact_id is not None
        }
    )
    pairs = build_edges(result.lineage, finalized, artifact_types)
    artifact_edges = build_artifact_edges_from_types(
        pairs, execution_context.execution_run_id, artifact_types
    )

    params_dict = serialize_params(operation)
    close_command_scope()
    return record_execution_success(
        replay_snapshot=replay_snapshot,
        replay_of_execution_run_id=replay_of_execution_run_id,
        command_recording=command_recording,
        execution_context=execution_context,
        artifacts=dict(finalized),
        lineage_edges=artifact_edges,
        inputs=inputs,
        timestamp_end=timestamp_end,
        params=params_dict,
        result_metadata=result.metadata if result.metadata else None,
        user_overrides=user_overrides,
    )


def _handle_passthrough_result(
    result: PassthroughResult,
    operation: OperationDefinition,
    execution_context: ExecutionContext,
    inputs: dict[str, Any],
    timestamp_end: datetime,
    command_recording: CommandRecording,
    replay_snapshot: ReplaySnapshot,
    replay_of_execution_run_id: str | None,
    user_overrides: dict[str, Any] | None = None,
) -> StagingResult:
    """Validate and stage a passthrough result (no new artifacts created).

    Validation needs the operation instance (which the recorder never sees),
    so it stays here; the staging body — including edge run-id stamping —
    lives in ``record_passthrough``.
    """
    validate_passthrough_result(result, operation.outputs)
    close_command_scope()
    return record_passthrough(
        replay_snapshot=replay_snapshot,
        replay_of_execution_run_id=replay_of_execution_run_id,
        command_recording=command_recording,
        execution_context=execution_context,
        passthrough=result.passthrough,
        lineage_edges=result.lineage_edges,
        inputs=inputs,
        timestamp_end=timestamp_end,
        params=serialize_params(operation),
        result_metadata=result.metadata if result.metadata else None,
        user_overrides=user_overrides,
    )


def run_curator_flow(
    unit: ExecutionUnit,
    worker_config: WorkerConfig,
    *,
    curator_view: CuratorView | None = None,
    read_recorder: CuratorReadRecorder | None = None,
    replay_snapshot: ReplaySnapshot | None = None,
) -> StagingResult:
    """Execute a curator and stage its result with command and replay evidence.

    Args:
        unit: Configured operation and concrete input batch.
        worker_config: Resolved worker identity, runtime paths and storage.
        curator_view: Verified fixed store view supplied by admitted worker entry.
        read_recorder: Qualified observation of authored reads in that same view.
        replay_snapshot: Optional replay evidence captured from the exact admission.

    Returns:
        Staged success or failure, or an unstaged failure if setup prevents
        recording.
    """
    _validate_observation(unit, curator_view, read_recorder)
    with (
        managed_invocation(),
        curator_resources(
            worker_config.working_root, preserve_working=worker_config.preserve_working
        ),
        capture_commands(unit.operation) as commands,
    ):
        bootstrap_applications(
            worker_config.application_modules, purpose="curator worker"
        )
        configuration_recorder(
            unit.operation, params=unit.user_overrides, recorder=commands
        )
        commands.add_environment(
            {str(i): value for i, value in enumerate(unit.replay_sensitive_values)}
        )
        replay = replay_recording_fields(replay_snapshot, unit.associated_inputs)
        return _run_curator_flow(
            unit,
            worker_config,
            replay=replay,
            curator_view=curator_view,
            read_recorder=read_recorder,
        )


def _validate_observation(
    unit: ExecutionUnit,
    view: CuratorView | None,
    recorder: CuratorReadRecorder | None,
) -> None:
    """Bind observed reads to the exact invocation whose proof will be sealed."""
    if recorder is None:
        return
    admission = recorder._admission
    if admission.definition is None:
        msg = "Curator observation requires a closed admitted definition"
        raise ValueError(msg)
    verify_curator_definition(unit.operation, admission.definition)
    associations = tuple(
        sorted(
            (item.primary_id, item.artifact_type, tuple(item.artifact_ids))
            for item in unit.associated_inputs
        )
    )
    if (
        recorder._view is not view
        or (unit.step_run_id, unit.step_number, unit.execution_spec_id)
        != (
            admission.record.step_run_id,
            admission.record.step_number,
            admission.digest,
        )
        or unit.operation.cacheable != admission.cacheable
        or (unit.operation.name, unit.operation.version)
        != (admission.operation_name, admission.operation_version)
        or unit.inputs
        != {
            role.role: [item.artifact_id for item in role.members]
            for role in admission.inputs
        }
        or associations
        != tuple(
            (item.primary_id, item.artifact_type, item.artifact_ids)
            for item in admission.associations
        )
    ):
        msg = "Curator read observation differs from its exact admitted invocation"
        raise ValueError(msg)


def _run_curator_flow(
    unit: ExecutionUnit,
    worker_config: WorkerConfig,
    *,
    replay: ReplayRecordingFields,
    curator_view: CuratorView | None = None,
    read_recorder: CuratorReadRecorder | None = None,
) -> StagingResult:
    """Run setup, execution and recording for one curator unit."""
    timings: dict[str, Any] = {}
    total_start = time.perf_counter()
    operation = unit.operation
    inputs = unit.inputs
    timestamp_start = datetime.now(UTC)
    execution_run_id = generate_execution_run_id(
        unit.execution_spec_id,
        timestamp_start,
        worker_config.worker_id,
    )
    params_dict = serialize_params(operation)
    execution_context = None

    try:
        check_command_scope()
        with phase_timer("setup", timings):
            execution_context = build_execution_context(
                execution_run_id=execution_run_id,
                execution_spec_id=unit.execution_spec_id,
                step_number=unit.step_number,
                timestamp_start=timestamp_start,
                worker_config=worker_config,
                operation=operation,
                step_run_id=unit.step_run_id,
                curator_view=curator_view,
            )
            artifact_store = execution_context.artifact_store
            verify_replay_worker(operation, replay["replay_snapshot"])

            input_dfs = {
                role: pl.DataFrame(
                    {"artifact_id": ids}, schema={"artifact_id": pl.String}
                )
                for role, ids in inputs.items()
            }
            associated = hydrate_associated(
                inputs,
                artifact_store,
                operation.inputs,
                unit.associated_inputs,
            )
            if read_recorder is not None and any(
                artifact.EXTERNALLY_BACKED
                for artifacts in associated.values()
                for artifact in artifacts
            ):
                read_recorder.exclusions.add("untracked_external_content")
            curator_inputs = CuratorInput(
                input_dfs,
                {key: tuple(artifacts) for key, artifacts in associated.items()},
            )

        with phase_timer("execute", timings):
            execute_start = time.perf_counter()
            with (
                read_recorder.authored() if read_recorder is not None else nullcontext()
            ):
                result = operation.execute_curator(
                    inputs=curator_inputs,
                    step_number=unit.step_number,
                    artifact_store=artifact_store,
                )
            if not isinstance(result, ArtifactStreamResult):
                close_command_scope()
    except Exception as exc:
        if execution_context is None:
            close_command_scope(exc)
            error = sanitize_diagnostic(format_error(exc))
            logger.error("Curator setup failed: %s", error)
            return StagingResult(success=False, error=error)
        staged = _record_eager_exception(
            exc,
            execution_context,
            unit,
            params_dict,
            worker_config.failure_logs_root,
            replay=replay,
        )
    else:
        if isinstance(result, ArtifactStreamResult):
            try:
                return handle_artifact_stream(
                    result,
                    execution_context,
                    inputs,
                    timings,
                    execute_start,
                    total_start,
                    params_dict,
                    unit.user_overrides,
                    worker_config.failure_logs_root,
                    replay=replay,
                    read_recorder=read_recorder,
                )
            except Exception as exc:
                error = format_error(exc)
                try:
                    close_command_scope(exc)
                except Exception as cleanup:
                    error += f" | Command scope close failed: {format_error(cleanup)}"
                return StagingResult(
                    success=False,
                    error=sanitize_diagnostic(
                        f"{error} | Original stream shard: {execution_run_id}"
                    ),
                )
        staged = _complete_eager_result(
            result,
            execution_context,
            unit,
            params_dict,
            timings,
            worker_config.failure_logs_root,
            replay=replay,
            read_recorder=read_recorder,
        )

    timings["total"] = round(time.perf_counter() - total_start, 4)
    logger.debug("Execution %s timings: %s", execution_run_id, timings)
    return staged


def _complete_eager_result(
    result: ArtifactResult | PassthroughResult,
    context: ExecutionContext,
    unit: ExecutionUnit,
    params: dict[str, Any],
    timings: dict[str, Any],
    failure_logs_root: str | None,
    *,
    replay: ReplayRecordingFields,
    read_recorder: CuratorReadRecorder | None,
) -> StagingResult:
    try:
        validate_curator_metadata(result.metadata)
        with phase_timer("record", timings):
            timestamp_end = datetime.now(UTC)
            if not result.success:
                return _record_eager_failure(
                    context,
                    unit,
                    params,
                    failure_logs_root,
                    result.error or "Unknown error",
                    replay=replay,
                    timestamp_end=timestamp_end,
                )
            if read_recorder is not None:
                context = replace(context, curator_cache_proof=read_recorder.finish())
            result = result.model_copy(
                update={"metadata": {"timings": timings, **result.metadata}}
            )
            match result:
                case ArtifactResult():
                    return _handle_artifact_result(
                        **replay,
                        command_recording=command_snapshot(),
                        result=result,
                        operation=unit.operation,
                        artifact_store=context.artifact_store,
                        execution_context=context,
                        inputs=unit.inputs,
                        timestamp_end=timestamp_end,
                        user_overrides=unit.user_overrides,
                    )
                case PassthroughResult():
                    return _handle_passthrough_result(
                        **replay,
                        command_recording=command_snapshot(),
                        result=result,
                        operation=unit.operation,
                        execution_context=context,
                        inputs=unit.inputs,
                        timestamp_end=timestamp_end,
                        user_overrides=unit.user_overrides,
                    )
                case _:
                    error = (  # type: ignore[unreachable]
                        f"Unexpected result type from curator operation: "
                        f"{type(result).__name__}. "
                        f"Expected ArtifactResult or PassthroughResult."
                    )
                    return _record_eager_failure(
                        context, unit, params, failure_logs_root, error, replay=replay
                    )
    except Exception as exc:
        return _record_eager_exception(
            exc, context, unit, params, failure_logs_root, replay=replay
        )


def _record_eager_exception(
    error: Exception,
    context: ExecutionContext,
    unit: ExecutionUnit,
    params: dict[str, Any],
    failure_logs_root: str | None,
    *,
    replay: ReplayRecordingFields,
) -> StagingResult:
    close_command_scope(error)
    if execution_is_sealed(context):
        raise error
    return _record_eager_failure(
        context,
        unit,
        params,
        failure_logs_root,
        format_error(error),
        replay=replay,
        error_envelope=error_envelope_dict(error),
    )


def _record_eager_failure(
    context: ExecutionContext,
    unit: ExecutionUnit,
    params: dict[str, Any],
    failure_logs_root: str | None,
    error: str,
    *,
    replay: ReplayRecordingFields,
    error_envelope: dict[str, Any] | None = None,
    timestamp_end: datetime | None = None,
) -> StagingResult:
    try:
        return record_execution_failure(
            **replay,
            command_recording=command_snapshot(),
            execution_context=context,
            error=error,
            inputs=unit.inputs,
            timestamp_end=timestamp_end
            if timestamp_end is not None
            else datetime.now(UTC),
            params=params,
            user_overrides=unit.user_overrides,
            failure_logs_root=failure_logs_root,
            error_envelope=error_envelope,
        )
    except Exception as recording_error:
        return StagingResult(
            success=False,
            error=sanitize_diagnostic(
                f"{error} | Failure recording failed: {format_error(recording_error)}"
            ),
        )
