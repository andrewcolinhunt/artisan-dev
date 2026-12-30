"""Private retained diagnostic projections; optional observations grant no authority."""

from __future__ import annotations

import logging
import os
from collections.abc import Mapping
from datetime import datetime
from typing import Any, Literal

import polars as pl
from fsspec.implementations.local import LocalFileSystem
from polars.datatypes import DataType, DataTypeClass

from artisan.errors import (
    ArtisanErrorEnvelope,
    OutcomeSelectionError,
    StoreIntegrityError,
)
from artisan.execution.recording.delivery_diagnostics import read_delivery_diagnostics
from artisan.orchestration.engine.retained_execution_query import (
    ExecutionMembership,
    _execution_membership,
)
from artisan.orchestration.engine.retained_run_status import started_at_by_attempt
from artisan.schemas.execution.delivery_diagnostics import DeliveryDiagnostics
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage.core.execution_source import (
    ExecutionSource,
    FailedScientificExecutionSource,
    ScientificExecutionSource,
    read_execution_source,
)
from artisan.storage.core.step_history import (
    read_step_history,
    select_current_steps,
)
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_read import CandidatePlan, RetainedReadSnapshot
from artisan.storage.io.step_result_plan import (
    CurrentStepUnits,
    StepResultPlan,
    WholeStepReuse,
)
from artisan.utils.log_paths import failure_log_relative_path
from artisan.utils.path import uri_join, uri_parent
from artisan.visualization._models import (
    ExecutionCommands,
    FailureRow,
    InvocationCommands,
    _command_coverage,
)
from artisan.visualization._read import select_step_attempt
from artisan.visualization.inspect import _FAILURES_SCHEMA

logger = logging.getLogger(__name__)

MAX_UNIT_RANGES = 20

_GPU_HOST_STRUCT = pl.Struct(
    {
        "device_count": pl.Int64,
        "driver_version": pl.String,
        "device_models": pl.List(pl.String),
        "libcuda_sha256": pl.String,
        "nvidia_smi_sha256": pl.String,
        "ptxjit_sha256": pl.String,
        "shell_sha256": pl.String,
    }
)

_EXECUTION_RESOURCES_STRUCT = pl.Struct(
    {
        "provider": pl.String,
        "milli_cpu": pl.Int64,
        "memory_mb": pl.Int64,
        "gpu_count": pl.Int64,
        "gpu_type": pl.String,
        "timeout_seconds": pl.Int64,
        "image_id": pl.String,
    }
)

_EXECUTIONS_SCHEMA: dict[str, DataType | DataTypeClass] = {
    "pipeline_run_id": pl.String,
    "step_number": pl.Int32,
    "step_name": pl.String,
    "step_run_id": pl.String,
    "execution_run_id": pl.String,
    "operation_name": pl.String,
    "unit_index": pl.Int32,
    "status": pl.String,
    "cache_hit": pl.Boolean,
    "outcome": pl.String,
    "duration_seconds": pl.Float64,
    "diagnostics_status": pl.String,
    "gpu_host": _GPU_HOST_STRUCT,
    "execution_resources": _EXECUTION_RESOURCES_STRUCT,
}


def retained_failures(
    committer: RetainedCommitter, *, pipeline_run_id: str | None = None
) -> pl.DataFrame:
    """Preserve every selected failure even when optional observations are absent.

    Current step and ordered unit membership come from the completed selection.
    Source delivery identities survive reuse. Missing execution timestamps/logs
    remain null, and failures without an execution acquire no execution ID.
    """
    if pipeline_run_id is not None and not pipeline_run_id.strip():
        msg = "Failure inspection needs an explicit nonempty run identity or None"
        raise ValueError(msg)
    with committer._read_snapshot() as snapshot:
        lifecycle, attempts = read_step_history(snapshot)
        states = (
            select_current_steps(attempts, pipeline_run_id)
            if pipeline_run_id is not None
            else [
                state for state in attempts if state.replay_of_execution_run_id is None
            ]
        )
        return _failure_rows(
            snapshot, lifecycle, states, original_origins=pipeline_run_id is None
        )


def retained_step_failures(
    committer: RetainedCommitter,
    *,
    pipeline_run_id: str,
    step_name: str | None = None,
    step_number: int | None = None,
    step_run_id: str | None = None,
    out_attempt: dict[str, Any] | None = None,
) -> pl.DataFrame:
    """Read failure-log membership for one selected step attempt."""
    with committer._read_snapshot() as snapshot:
        lifecycle, attempts = read_step_history(snapshot)
        state = select_step_attempt(
            attempts,
            pipeline_run_id=pipeline_run_id,
            step_name=step_name,
            step_number=step_number,
            step_run_id=step_run_id,
            allow_missing=True,
        )
        if state is not None and out_attempt is not None:
            out_attempt["step_name"] = state.step_name
            out_attempt["step_number"] = state.step_number
            out_attempt["step_run_id"] = state.step_run_id
        return _failure_rows(snapshot, lifecycle, [state] if state is not None else [])


def retained_executions(
    committer: RetainedCommitter,
    *,
    pipeline_run_id: str | None = None,
    step_name: str | None = None,
    step_number: int | None = None,
    step_run_id: str | None = None,
) -> pl.DataFrame:
    """List outer executions for a selected run or step, including failed and cached units."""
    if pipeline_run_id is not None and not pipeline_run_id.strip():
        msg = "Execution inspection requires an explicit nonempty run identity or None"
        raise ValueError(msg)
    with committer._read_snapshot() as snapshot:
        _, attempts = read_step_history(snapshot)
        states = _select_execution_states(
            attempts,
            pipeline_run_id=pipeline_run_id,
            step_name=step_name,
            step_number=step_number,
            step_run_id=step_run_id,
        )
        rows = [
            _execution_row(committer, member)
            for member in _execution_membership(snapshot, states)
        ]
    return pl.DataFrame(rows, schema=_EXECUTIONS_SCHEMA)


def _select_execution_states(
    attempts: list[StepState],
    *,
    pipeline_run_id: str | None,
    step_name: str | None,
    step_number: int | None,
    step_run_id: str | None,
) -> list[StepState]:
    if step_run_id is not None:
        resolved_run_id = pipeline_run_id
        if resolved_run_id is None:
            matched = next(
                (item for item in attempts if item.step_run_id == step_run_id), None
            )
            if matched is None:
                msg = "No attempt matches the supplied step_run_id"
                raise OutcomeSelectionError(msg, field="step_run_id")
            resolved_run_id = matched.pipeline_run_id
        state = select_step_attempt(
            attempts,
            pipeline_run_id=resolved_run_id,
            step_name=step_name,
            step_number=step_number,
            step_run_id=step_run_id,
        )
        return [state] if state is not None else []
    if step_name is not None or step_number is not None:
        target_run_id = pipeline_run_id
        if target_run_id is None:
            current = select_current_steps(attempts, None)
            if not current:
                return []
            target_run_id = current[0].pipeline_run_id
        state = select_step_attempt(
            attempts,
            pipeline_run_id=target_run_id,
            step_name=step_name,
            step_number=step_number,
            allow_missing=True,
        )
        return [state] if state is not None else []
    return select_current_steps(attempts, pipeline_run_id)


def _execution_row(
    committer: RetainedCommitter, member: ExecutionMembership
) -> dict[str, Any]:
    source = member.source
    diagnostic = _scientific_diagnostics(committer, source)
    if isinstance(source, ScientificExecutionSource):
        execution_run_id = source.plan.receipt.delivery.delivery_id
        status = "succeeded"
        fallback_outcome = "success"
    else:
        assert source.unit.failed_delivery is not None
        execution_run_id = source.unit.failed_delivery.delivery_id
        status = "failed"
        fallback_outcome = "science"
    diag_status = (
        "unavailable"
        if diagnostic is None
        else "partial"
        if diagnostic.omitted_invocations
        else "complete"
    )
    return {
        "pipeline_run_id": member.state.pipeline_run_id,
        "step_number": member.state.step_number,
        "step_name": member.state.step_name,
        "step_run_id": member.state.step_run_id,
        "execution_run_id": execution_run_id,
        "operation_name": source.admission.recipe.definition.name,
        "unit_index": member.unit_index,
        "status": status,
        "cache_hit": member.cache_hit,
        "outcome": diagnostic.outcome if diagnostic is not None else fallback_outcome,
        "duration_seconds": diagnostic.duration_seconds
        if diagnostic is not None
        else None,
        "diagnostics_status": diag_status,
        "gpu_host": (
            diagnostic.gpu_host.model_dump(mode="json")
            if diagnostic is not None and diagnostic.gpu_host is not None
            else None
        ),
        "execution_resources": (
            diagnostic.execution_resources.model_dump(mode="json")
            if diagnostic is not None and diagnostic.execution_resources is not None
            else None
        ),
    }


def _contained_log_path(logs_root: str, relative_path: str) -> str:
    """Resolve a persisted log reference without allowing path traversal."""
    resolved_root = os.path.realpath(logs_root)
    resolved_path = os.path.realpath(os.path.join(resolved_root, relative_path))
    if os.path.commonpath([resolved_root, resolved_path]) != resolved_root:
        logger.warning("Ignoring failure-log path outside the configured log root")
        return ""
    return resolved_path


def retained_step_logs(
    committer: RetainedCommitter,
    *,
    pipeline_run_id: str,
    step_name: str | None = None,
    step_number: int | None = None,
    step_run_id: str | None = None,
    tail_lines: int | None = None,
) -> dict[str, str]:
    """Read untruncated or tailed failure logs for one step attempt in execution order."""
    failures = retained_step_failures(
        committer,
        pipeline_run_id=pipeline_run_id,
        step_name=step_name,
        step_number=step_number,
        step_run_id=step_run_id,
    )
    logs_root = LocalFileSystem._strip_protocol(
        uri_join(uri_parent(committer.delta_root.rstrip("/")), "logs", "failures")
    )
    result: dict[str, str] = {}
    for row in failures.iter_rows(named=True):
        relative = row["log"]
        if relative is None:
            continue
        resolved = _contained_log_path(logs_root, relative)
        if not resolved or not committer.fs.exists(resolved):
            continue
        with committer.fs.open(resolved, "rb") as stream:
            text = bytes(stream.read()).decode("utf-8", errors="replace")
        if tail_lines is not None:
            text = "".join(text.splitlines(keepends=True)[-tail_lines:])
        result[relative] = text
    return result


def retained_delivery_diagnostics(
    committer: RetainedCommitter, execution_run_id: str
) -> DeliveryDiagnostics | None:
    """Read validated ``DeliveryDiagnostics`` for one completed execution.

    Returns None when optional diagnostics are absent.
    Raises ``FileNotFoundError`` for an unknown execution and
    ``StoreIntegrityError`` on seal or diagnostic-contract mismatch.
    """
    source = read_execution_source(committer, execution_run_id)
    if source is None:
        msg = f"Completed execution {execution_run_id!r} not found"
        raise FileNotFoundError(msg)
    return _scientific_diagnostics(committer, source)


def _failure_rows(
    snapshot: RetainedReadSnapshot,
    lifecycle: pl.DataFrame,
    states: list[StepState],
    *,
    original_origins: bool = False,
) -> pl.DataFrame:
    """Report each failure of the selected attempts once, at its narrowest scope."""
    rows = _execution_failures(
        snapshot.committer,
        _execution_membership(snapshot, states),
        original_origins=original_origins,
    )
    started_at = started_at_by_attempt(lifecycle)
    for state in states:
        rows.extend(
            _failures_without_execution(
                snapshot, state, started_at, original_origins=original_origins
            )
        )
    return pl.DataFrame(
        [row.model_dump() for row in rows], schema=_FAILURES_SCHEMA
    ).sort("timestamp_start", "execution_run_id", "step", maintain_order=True)


def _failures_without_execution(
    snapshot: RetainedReadSnapshot,
    state: StepState,
    started_at: Mapping[str, datetime],
    *,
    original_origins: bool,
) -> list[FailureRow]:
    """Report one attempt's failed units without an execution, then the step itself."""
    if state.status not in {
        StepStatus.PARTIAL,
        StepStatus.FAILED,
        StepStatus.CANCELLED,
    }:
        return []
    step_run_id, operation = state.step_run_id, state.step_name
    units_by_error: dict[str, list[int]] = {}
    step_error = state.error
    plan = _completed_step_plan(snapshot, step_run_id)
    if isinstance(plan, StepResultPlan) and isinstance(plan.selection, WholeStepReuse):
        if original_origins:
            return []
        step_run_id = plan.selection.source_step_run_id
        plan = _completed_step_plan(snapshot, step_run_id)
    if isinstance(plan, StepResultPlan):
        operation = plan.admission.recipe.definition.name
        units_by_error, step_error = _unit_and_step_errors(plan)

    failures: list[tuple[Literal["unit", "step"], str | None, str]] = [
        ("unit", _unit_ranges(indexes), error)
        for error, indexes in units_by_error.items()
    ]
    if step_error:
        failures.append(("step", None, step_error))
    return [
        FailureRow(
            step=state.step_number,
            operation=operation,
            scope=scope,
            execution_run_id=None,
            timestamp_start=started_at[step_run_id],
            code=None,
            recovery_hint=None,
            field=None,
            suggestions=None,
            units=units,
            error=error,
            log=None,
        )
        for scope, units, error in failures
    ]


def _unit_and_step_errors(
    plan: StepResultPlan,
) -> tuple[dict[str, list[int]], str | None]:
    """Group failed units without an execution by error, and find the step's own.

    The step has its own error only when no failed unit already states it.
    """
    assert isinstance(plan.selection, CurrentStepUnits)
    unit_errors = set()
    units_by_error: dict[str, list[int]] = {}
    for index, unit in enumerate(plan.selection.units):
        if unit.error is None:
            continue
        unit_errors.add(unit.error)
        if unit.failed_delivery is None:
            units_by_error.setdefault(unit.error, []).append(index)
    if not unit_errors:
        return {}, plan.result.error
    step_error = plan.selection.infrastructure_error
    return units_by_error, None if step_error in unit_errors else step_error


def _completed_step_plan(
    snapshot: RetainedReadSnapshot, step_run_id: str
) -> CandidatePlan | None:
    """Return the attempt's published result, or None when it failed without one."""
    owner = f"step_result:{step_run_id}"
    completed = snapshot.controls.filter(
        (pl.col("logical_commit_id") == owner) & (pl.col("state") == "complete")
    )
    return None if completed.is_empty() else snapshot.completed_control_plan(owner)


def _unit_ranges(indexes: list[int]) -> str:
    """List ascending unit indexes in bounded form, such as ``0-3, 7``."""
    ranges: list[tuple[int, int]] = []
    for index in indexes:
        if ranges and index == ranges[-1][1] + 1:
            ranges[-1] = (ranges[-1][0], index)
        else:
            ranges.append((index, index))
    shown = ", ".join(
        str(first) if first == last else f"{first}-{last}"
        for first, last in ranges[:MAX_UNIT_RANGES]
    )
    if len(ranges) > MAX_UNIT_RANGES:
        shown += f", ... ({len(indexes)} units)"
    return shown


def _execution_failures(
    committer: RetainedCommitter,
    members: tuple[ExecutionMembership, ...],
    *,
    original_origins: bool,
) -> list[FailureRow]:
    """Project already selected failures without reopening their source authority."""
    rows: list[FailureRow] = []
    origins: dict[str | None, int] = {}
    for member in members:
        source = member.source
        if isinstance(source, FailedScientificExecutionSource):
            diagnostic = _scientific_diagnostics(committer, source)
            envelope = (
                ArtisanErrorEnvelope.model_validate(diagnostic.error_envelope)
                if diagnostic is not None and diagnostic.error_envelope is not None
                else None
            )
            assert source.unit.failed_delivery is not None
            log = None
            if diagnostic is not None:
                relative = failure_log_relative_path(
                    source.unit.failed_delivery.delivery_id, diagnostic.timestamp_start
                )
                path = uri_join(
                    uri_parent(committer.delta_root), "logs", "failures", relative
                )
                if committer.fs.exists(path):
                    log = relative
            rows.append(
                FailureRow(
                    step=member.state.step_number,
                    operation=source.admission.recipe.definition.name,
                    scope="execution",
                    execution_run_id=source.unit.failed_delivery.delivery_id,
                    timestamp_start=diagnostic.timestamp_start
                    if diagnostic is not None
                    else None,
                    code=envelope.code if envelope else None,
                    recovery_hint=envelope.recovery_hint if envelope else None,
                    field=envelope.field if envelope else None,
                    suggestions=envelope.suggestions if envelope else None,
                    units=None,
                    error=source.unit.error,
                    log=log,
                )
            )
            origins[rows[-1].execution_run_id] = source.admission.step_number
    if original_origins:
        rows = list(
            {
                row.execution_run_id: row.model_copy(
                    update={"step": origins[row.execution_run_id]}
                )
                for row in rows
            }.values()
        )
    return rows


def retained_commands(
    committer: RetainedCommitter, execution_run_id: str
) -> ExecutionCommands:
    """Read original command groups without rewriting their local sequence numbers."""
    source = read_execution_source(committer, execution_run_id)
    if source is None:
        msg = f"Completed execution {execution_run_id!r} not found"
        raise FileNotFoundError(msg)
    return _execution_commands(
        execution_run_id, _scientific_diagnostics(committer, source)
    )


def _execution_commands(
    execution_run_id: str, diagnostic: DeliveryDiagnostics | None
) -> ExecutionCommands:
    """Project already selected evidence without reopening source authority."""
    invocations: tuple[InvocationCommands, ...] = ()
    omitted = diagnostic.omitted_invocations if diagnostic is not None else None
    if diagnostic is not None:
        invocations = tuple(
            InvocationCommands(
                invocation_id=item.invocation_id,
                call_path=item.call_path,
                operation_name=item.operation_name,
                operation_version=item.operation_version,
                recording=item.command_recording,
            )
            for item in diagnostic.invocations
        )
    return ExecutionCommands(
        execution_run_id=execution_run_id,
        status=_command_coverage(invocations, omitted),
        invocations=invocations,
        omitted_invocations=omitted,
    )


def _scientific_diagnostics(
    committer: RetainedCommitter,
    source: ExecutionSource,
) -> DeliveryDiagnostics | None:
    if isinstance(source, ScientificExecutionSource):
        delivery = source.plan.receipt.delivery
        seal = source.plan.receipt.seal_digest
    else:
        assert source.unit.failed_delivery is not None
        delivery = source.unit.failed_delivery
        seal = None
    diagnostic = read_delivery_diagnostics(
        delivery,
        delta_root=committer.delta_root,
        fs=committer.fs,
        expected_seal_digest=seal,
    )
    if diagnostic is None or isinstance(source, ScientificExecutionSource):
        return diagnostic
    if (
        diagnostic.seal_digest is not None
        or diagnostic.outcome != "science"
        or diagnostic.cleanup != "closed"
    ):
        msg = "Diagnostic outcome contradicts its selected closed scientific failure"
        raise StoreIntegrityError(msg)
    return diagnostic
