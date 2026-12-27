"""Operator-confirmed step abandonment and unknown-ownership resolution."""

from __future__ import annotations

import logging
import os
import posixpath
import re
import uuid
from contextlib import closing, suppress
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Literal

from fsspec import AbstractFileSystem
from fsspec.implementations.local import LocalFileSystem
from fsspec.utils import get_protocol
from pydantic import BaseModel, ConfigDict, Field

from artisan.errors import StoreIntegrityError
from artisan.orchestration.engine.retained_curator import CuratorResults
from artisan.orchestration.engine.retained_step_results import RetainedStepResults
from artisan.orchestration.engine.retained_step_tracker import (
    RetainedStepTracker,
    read_step_admission_for,
)
from artisan.schemas.artifact.external import validate_persistable_uri
from artisan.schemas.enums import FailurePolicy
from artisan.schemas.execution.curator_admission import CuratorAdmissionReference
from artisan.schemas.execution.step_admission import ADMISSION_DIGEST
from artisan.schemas.orchestration.ownership_resolution import OwnershipResolution
from artisan.schemas.orchestration.step_lifecycle import (
    TERMINAL_STEP_STATUSES,
    CancellationAcknowledgement,
    CancellationStatus,
    StepStatus,
)
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage.core.step_history import StepAttemptHistory, find_step_attempt
from artisan.storage.io.curator_admission import read_curator_admission
from artisan.storage.io.ownership_resolution import (
    is_valid_ownership_resolution,
    publish_ownership_resolution,
    read_ownership_resolution,
)
from artisan.storage.io.retained_repair import inspect_retained_store
from artisan.storage.io.retained_store import bind_configured_store
from artisan.storage.io.step_result_plan import StepUnitFailure
from artisan.storage.io.terminal_plan import read_terminal_plan
from artisan.utils.hashing import canonical_json_bytes
from artisan.utils.path import uri_join

if TYPE_CHECKING:
    from artisan.schemas.execution.storage_config import StorageConfig

_LOGGER = logging.getLogger(__name__)
_CLOUD_RESOURCE_ID_RE = re.compile(r"\b(?:fc|ta|ap|vo|im|sb|ws|fu)-[A-Za-z0-9]{6,}\b")


class AbandonStepResult(BaseModel):
    """Structured outcome of an operator-confirmed step abandonment."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    step_run_id: str
    pipeline_run_id: str
    step_number: int = Field(ge=0, strict=True)
    step_name: str
    prior_status: StepStatus
    new_status: StepStatus
    cancellation_status: CancellationStatus | None = None
    termination_evidence: Literal["provider_verified", "operator_confirmed"]
    fenced_units: int = Field(default=0, ge=0, strict=True)
    preserved_units: int = Field(default=0, ge=0, strict=True)
    ownership_resolution_written: bool = False
    reason: str


def abandon_unfinished_step(
    delta_root: str,
    *,
    step_run_id: str,
    staging_root: str,
    confirmed_terminated: bool,
    reason: str,
    files_root: str | None = None,
    storage: StorageConfig | None = None,
    verify_remote: bool = True,
    take_over: bool = False,
) -> AbandonStepResult:
    """Finalize an interrupted step or resolve ``CancellationStatus.UNKNOWN`` offline.

    Requires explicit operator confirmation (``confirmed_terminated=True``) and a
    non-empty ``reason``. Preserves already-accepted winning units for cache
    reuse, fences unresolved assignments so late seals remain ineligible, never
    mutates historical ``STEPS`` rows or terminal plans, and never fabricates
    automated ``CancellationStatus.CONFIRMED`` proof.

    Args:
        delta_root: Root of the retained Artisan store.
        step_run_id: Exact step attempt identifier to abandon or resolve.
        staging_root: Worker staging root on the same storage backend.
        confirmed_terminated: Must be ``True`` to authorize abandonment.
        reason: Non-empty operator rationale recorded in metadata / resolution.
        files_root: Managed carrier root (optional for local stores).
        storage: Storage configuration (defaults to local filesystem).
        verify_remote: When ``True``, check recorded Modal dispatch receipts and
            refuse abandonment if any remote parent or callback call is still
            ``PENDING`` or ``RUNNING``.
        take_over: Abandon the step even while another process holds the store.
            That process must be stopped, or unable to continue, for example
            because its host is gone. Never let it continue afterwards. If it
            does, the step stays abandoned.

    Returns:
        ``AbandonStepResult`` describing the durable transition performed.

    Raises:
        StoreInUseError: When another process is writing and ``take_over`` is
            not set.
        ValueError: When confirmation/reason/staging_root is invalid or the step
            is unknown or already cleanly terminal.
        StoreIntegrityError: When store integrity is blocking, a frozen terminal
            plan or unrecovered winner exists (directing to ``repair --apply``),
            or live remote provider calls are still active.
    """
    if confirmed_terminated is not True:
        msg = "Abandoning an unfinished step requires confirmed_terminated=True"
        raise ValueError(msg)
    if not reason.strip():
        msg = "Abandoning an unfinished step requires a non-empty reason"
        raise ValueError(msg)
    if not step_run_id.strip():
        msg = "Abandoning an unfinished step requires an explicit step_run_id"
        raise ValueError(msg)
    raw_reason = reason.strip()[:512]
    sanitized_reason = _sanitize_public_reason(raw_reason)

    validate_persistable_uri(staging_root)
    committer = bind_configured_store(
        delta_root,
        files_root=files_root,
        storage=storage,
        writer=None if take_over else f"the abandonment of step {step_run_id!r}",
    )
    with closing(committer), committer._lock:
        protocols = committer.fs.protocol
        protocols = (protocols,) if isinstance(protocols, str) else protocols
        if not staging_root.strip() or get_protocol(staging_root) not in protocols:
            msg = "Abandonment staging root must use the configured storage backend"
            raise ValueError(msg)

        committer._verified_proof = None
        committer._verified_steps = None
        committer._table_indices.clear()
        committer.journal._verified_journal = None

        report = inspect_retained_store(committer, staging_root=staging_root)
        if report.blocking:
            details = "; ".join(
                f"{item.evidence_id}: {item.detail}" for item in report.blocking_items
            )
            msg = f"Store has blocking integrity findings; refusing abandonment: {details}"
            raise StoreIntegrityError(msg)

        with committer._read_snapshot(use_watermark=False) as read:
            history = find_step_attempt(read, step_run_id)
        if history is None:
            msg = f"Unknown step attempt {step_run_id!r}"
            raise ValueError(msg)
        state = history.state
        prior_status = state.status

        if (
            state.status in TERMINAL_STEP_STATUSES
            and state.cancellation_status != CancellationStatus.UNKNOWN
        ):
            msg = (
                f"Step attempt {step_run_id} is already terminal ({state.status.value}) "
                "with no unresolved ownership"
            )
            raise ValueError(msg)

        if (
            state.status in TERMINAL_STEP_STATUSES
            and state.cancellation_status == CancellationStatus.UNKNOWN
        ):
            existing_resolution = read_ownership_resolution(
                committer.delta_root, step_run_id, committer.fs
            )
            if is_valid_ownership_resolution(existing_resolution, state):
                assert existing_resolution is not None
                return AbandonStepResult(
                    step_run_id=state.step_run_id,
                    pipeline_run_id=state.pipeline_run_id,
                    step_number=state.step_number,
                    step_name=state.step_name,
                    prior_status=prior_status,
                    new_status=state.status,
                    cancellation_status=state.cancellation_status,
                    termination_evidence=existing_resolution.termination_evidence,
                    ownership_resolution_written=False,
                    reason=existing_resolution.reason,
                )

        if (
            state.status not in TERMINAL_STEP_STATUSES
            and read_terminal_plan(committer.delta_root, step_run_id, committer.fs)
            is not None
        ):
            msg = (
                f"Step attempt {step_run_id} already has a frozen terminal plan. "
                "Make sure that its controller has stopped, then run "
                "`artisan store repair --apply` to finish committing it"
            )
            raise StoreIntegrityError(msg)

        incomplete_owners = {
            item.evidence_id
            for item in report.items
            if item.classification == "incomplete"
        }
        if state.status == StepStatus.RUNNING and ADMISSION_DIGEST in state.metadata:
            admission = read_step_admission_for(committer, state)
            assignments = tuple(
                item.attempt.assignment for item in admission.assignments
            )
            unit_states = committer.journal.states(assignments)
            for ref in admission.assignments:
                unit_state = unit_states[ref.attempt.assignment]
                if unit_state is not None and unit_state.winner is not None:
                    owner = (
                        f"retained_result:{unit_state.attempt.assignment.assignment_id}"
                    )
                    if owner in incomplete_owners:
                        msg = (
                            f"Step attempt {step_run_id} has claimed winning unit(s) with "
                            "incomplete commits. Make sure that its controller has "
                            "stopped, then run `artisan store repair --apply` to "
                            "preserve completed work"
                        )
                        raise StoreIntegrityError(msg)

        termination_evidence: Literal["provider_verified", "operator_confirmed"] = (
            "operator_confirmed"
        )
        remote_records: list[dict[str, Any]] = []
        if verify_remote:
            active_calls, provider_verified, remote_records = _verify_remote_calls(
                committer.delta_root, step_run_id, committer.fs
            )
            if active_calls:
                joined = ", ".join(active_calls)
                msg = (
                    f"Refusing to abandon step {step_run_id}: active remote Modal "
                    f"call(s) detected ({joined}). Wait for completion or run "
                    f"`artisan modal cancel --delta-root <root> --step-run-id "
                    f"{step_run_id} --terminate-containers` first."
                )
                raise StoreIntegrityError(msg)
            if provider_verified:
                termination_evidence = "provider_verified"

        now_utc = datetime.now(UTC)
        iso_utc = now_utc.isoformat().replace("+00:00", "Z")
        abandon_error = f"Abandoned by operator: {sanitized_reason}"
        extra_metadata = {
            "abandoned_by_operator": True,
            "abandoned_at": iso_utc,
            "termination_evidence": termination_evidence,
        }

        _write_abandonment_diagnostic(
            committer.delta_root,
            committer.fs,
            {
                "step_run_id": step_run_id,
                "pipeline_run_id": state.pipeline_run_id,
                "abandoned_at": iso_utc,
                "prior_status": prior_status.value,
                "prior_cancellation_status": (
                    state.cancellation_status.value
                    if state.cancellation_status is not None
                    else None
                ),
                "termination_evidence": termination_evidence,
                "verify_remote": verify_remote,
                "reason": raw_reason,
                "remote_calls": remote_records,
            },
        )

        tracker = RetainedStepTracker(committer, state.pipeline_run_id)
        fenced_units = 0
        preserved_units = 0

        if state.status == StepStatus.PENDING:
            final_state, fenced_units = _abandon_pending(
                committer,
                tracker,
                state,
                abandon_error=abandon_error,
                extra_metadata=extra_metadata,
            )
        elif state.status == StepStatus.RUNNING and ADMISSION_DIGEST in state.metadata:
            final_state, fenced_units, preserved_units = _abandon_running_creator(
                committer,
                tracker,
                history,
                now_utc=now_utc,
                abandon_error=abandon_error,
                extra_metadata=extra_metadata,
            )
        elif state.status == StepStatus.RUNNING:
            final_state = _abandon_running_curator_or_unadmitted(
                committer,
                tracker,
                state,
                staging_root=staging_root,
                abandon_error=abandon_error,
                extra_metadata=extra_metadata,
            )
        else:
            final_state = state

        ownership_written = False
        if final_state.cancellation_status == CancellationStatus.UNKNOWN:
            resolution = OwnershipResolution(
                step_run_id=final_state.step_run_id,
                pipeline_run_id=final_state.pipeline_run_id,
                resolved_at=now_utc,
                termination_evidence=termination_evidence,
                reason=sanitized_reason,
                prior_status=prior_status,
                prior_cancellation_status=CancellationStatus.UNKNOWN,
            )
            publish_ownership_resolution(
                resolution, delta_root=committer.delta_root, fs=committer.fs
            )
            ownership_written = True

        return AbandonStepResult(
            step_run_id=final_state.step_run_id,
            pipeline_run_id=final_state.pipeline_run_id,
            step_number=final_state.step_number,
            step_name=final_state.step_name,
            prior_status=prior_status,
            new_status=final_state.status,
            cancellation_status=final_state.cancellation_status,
            termination_evidence=termination_evidence,
            fenced_units=fenced_units,
            preserved_units=preserved_units,
            ownership_resolution_written=ownership_written,
            reason=sanitized_reason,
        )


def _abandon_pending(
    committer: Any,
    tracker: RetainedStepTracker,
    state: StepState,
    *,
    abandon_error: str,
    extra_metadata: dict[str, Any],
) -> tuple[StepState, int]:
    step_run_id = state.step_run_id
    if state.cancellation_status == CancellationStatus.REQUESTED:
        state = tracker.record_cancellation(
            step_run_id,
            StepStatus.PENDING,
            CancellationAcknowledgement(CancellationStatus.UNKNOWN, abandon_error),
        )
    fenced = 0
    for unit_state in committer.journal.all_states():
        if (
            unit_state.attempt.assignment.step_run_id == step_run_id
            and unit_state.winner is None
            and unit_state.reuse is None
            and not unit_state.cancelled
        ):
            committer.journal.cancel(unit_state.attempt)
            fenced += 1
    state = tracker.transition(step_run_id, StepStatus.PENDING, StepStatus.RUNNING)
    result = StepResult(
        step_run_id=step_run_id,
        step_number=state.step_number,
        step_name=state.step_name,
        status=StepStatus.FAILED,
        cancellation_status=state.cancellation_status,
        error=abandon_error,
        metadata={**state.metadata, **extra_metadata},
    )
    final_state = tracker.transition(
        step_run_id, StepStatus.RUNNING, StepStatus.FAILED, result=result
    )
    return final_state, fenced


def _abandon_running_creator(
    committer: Any,
    tracker: RetainedStepTracker,
    history: StepAttemptHistory,
    *,
    now_utc: datetime,
    abandon_error: str,
    extra_metadata: dict[str, Any],
) -> tuple[StepState, int, int]:
    state = history.state
    step_run_id = state.step_run_id
    if state.cancellation_status == CancellationStatus.REQUESTED:
        state = tracker.record_cancellation(
            step_run_id,
            StepStatus.RUNNING,
            CancellationAcknowledgement(CancellationStatus.UNKNOWN, abandon_error),
        )
    admission = read_step_admission_for(committer, state)
    fenced_failures: dict[int, StepUnitFailure] = {}
    fenced_units = 0
    preserved_units = 0
    for index, reference in enumerate(admission.assignments):
        unit_state = committer.journal.state(
            reference.attempt.assignment, use_watermark=False
        )
        if unit_state is None:
            msg = f"Step admission unit {index} is missing from the assignment journal"
            raise StoreIntegrityError(msg)
        if unit_state.winner is not None or unit_state.reuse is not None:
            preserved_units += 1
            continue
        committer.journal.cancel(unit_state.attempt)
        fenced_units += 1
        fenced_failures[index] = StepUnitFailure(error=abandon_error)

    started_at = _attempt_started_at(history)
    duration_seconds = (
        max(0.0, (now_utc - started_at).total_seconds())
        if started_at is not None
        else None
    )
    RetainedStepResults(tracker).publish_step_result(
        step_run_id,
        failures=fenced_failures,
        duration_seconds=duration_seconds,
        failure_policy=FailurePolicy.FAIL_FAST,
        infrastructure_error=abandon_error,
        extra_metadata=extra_metadata,
    )
    return tracker.current_state(step_run_id), fenced_units, preserved_units


def _abandon_running_curator_or_unadmitted(
    committer: Any,
    tracker: RetainedStepTracker,
    state: StepState,
    *,
    staging_root: str,
    abandon_error: str,
    extra_metadata: dict[str, Any],
) -> StepState:
    step_run_id = state.step_run_id
    if state.cancellation_status == CancellationStatus.REQUESTED:
        state = tracker.record_cancellation(
            step_run_id,
            StepStatus.RUNNING,
            CancellationAcknowledgement(CancellationStatus.UNKNOWN, abandon_error),
        )
    if state.step_spec_id is not None:
        reference = CuratorAdmissionReference(
            step_run_id=step_run_id, admission_digest=state.step_spec_id
        )
        read_curator_admission(
            reference, delta_root=committer.delta_root, fs=committer.fs
        )
        CuratorResults(tracker, staging_root).finish_without_execution(
            reference, error=abandon_error, extra_metadata=extra_metadata
        )
        return tracker.current_state(step_run_id)
    result = StepResult(
        step_run_id=step_run_id,
        step_number=state.step_number,
        step_name=state.step_name,
        status=StepStatus.FAILED,
        cancellation_status=state.cancellation_status,
        error=abandon_error,
        metadata={**state.metadata, **extra_metadata},
    )
    return tracker.transition(
        step_run_id, StepStatus.RUNNING, StepStatus.FAILED, result=result
    )


def _attempt_started_at(history: StepAttemptHistory) -> datetime | None:
    running_rows = history.rows.filter(
        history.rows["status"] == StepStatus.RUNNING.value
    )
    if not running_rows.is_empty():
        value = running_rows["timestamp"].min()
        if isinstance(value, datetime):
            return value
    pending_rows = history.rows.filter(
        history.rows["status"] == StepStatus.PENDING.value
    )
    if not pending_rows.is_empty():
        value = pending_rows["timestamp"].min()
        if isinstance(value, datetime):
            return value
    return history.state.timestamp


def _sanitize_public_reason(reason: str) -> str:
    """Strip cloud resource tokens from reasons written into STEPS or OwnershipResolution."""
    cleaned = _CLOUD_RESOURCE_ID_RE.sub("<redacted-id>", reason).strip()
    return cleaned or "Operator confirmed termination"


def _verify_remote_calls(
    delta_root: str, step_run_id: str, fs: AbstractFileSystem
) -> tuple[list[str], bool, list[dict[str, Any]]]:
    try:
        from artisan.modal.inspect import verify_step_modal_calls_terminated
    except ImportError:
        return [], False, []
    return verify_step_modal_calls_terminated(delta_root, step_run_id, fs=fs)


def _write_abandonment_diagnostic(
    delta_root: str, fs: AbstractFileSystem, payload: dict[str, Any]
) -> None:
    target = uri_join(
        delta_root,
        "_artisan",
        "diagnostics",
        "abandonment",
        f"{payload['step_run_id']}.json",
    )
    try:
        encoded = canonical_json_bytes(payload)
        parent = posixpath.dirname(target)
        fs.makedirs(parent, exist_ok=True)
        if isinstance(fs, LocalFileSystem):
            local = str(fs._strip_protocol(target))
            tmp = f"{local}.tmp-{uuid.uuid4().hex}"
            try:
                with open(tmp, "wb") as stream:
                    stream.write(encoded)
                    stream.flush()
                os.replace(tmp, local)
            except BaseException:
                with suppress(OSError):
                    os.unlink(tmp)
                raise
        else:
            with fs.open(target, "wb") as stream:
                stream.write(encoded)
    except Exception:
        _LOGGER.debug(
            "Failed to write abandonment diagnostic for %s",
            payload.get("step_run_id"),
            exc_info=True,
        )
