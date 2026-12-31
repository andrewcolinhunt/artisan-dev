"""Operator-confirmed step abandonment and unknown-ownership resolution."""

from __future__ import annotations

import json
import logging
import re
from contextlib import closing
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Literal
from uuid import uuid4

from fsspec.utils import get_protocol
from pydantic import BaseModel, ConfigDict, Field

from artisan.errors import StoreIntegrityError
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.schemas.artifact.external import validate_persistable_uri
from artisan.schemas.enums import FailurePolicy
from artisan.schemas.orchestration.ownership_resolution import OwnershipResolution
from artisan.schemas.orchestration.step_lifecycle import (
    TERMINAL_STEP_STATUSES,
    CancellationAcknowledgement,
    CancellationStatus,
    StepDisposition,
    StepStatus,
    classify_step_status,
)
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage.core.step_history import find_step_attempt
from artisan.storage.io.ownership_resolution import (
    is_valid_ownership_resolution,
    publish_ownership_resolution,
    read_ownership_resolution,
)
from artisan.storage.io.publication import publish_immutable_bytes
from artisan.storage.io.retained_commit import FailedUnitCommit
from artisan.storage.io.retained_store import bind_configured_store
from artisan.storage.io.seal_adoption import (
    adopt_step_staged_units,
    reconstruct_infrastructure_error,
    summarize_step_units,
)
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
    adopted_units: int = Field(default=0, ge=0, strict=True)
    refused_seals: tuple[str, ...] = ()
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
    """Finalize an interrupted step or resolve CancellationStatus.UNKNOWN offline."""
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

        history = find_step_attempt(committer, step_run_id)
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

        evidence: Literal["provider_verified", "operator_confirmed"] = (
            "operator_confirmed"
        )
        observed_remote: list[dict[str, Any]] = []
        if verify_remote:
            from artisan.modal.inspect import verify_step_modal_calls_terminated

            active_ids, all_verified, observed_remote = (
                verify_step_modal_calls_terminated(
                    committer.delta_root, step_run_id, fs=committer.fs
                )
            )
            if active_ids:
                msg = (
                    f"Refusing to abandon step {step_run_id}: active remote Modal "
                    f"call(s) still running ({', '.join(active_ids)}). "
                    "Cancel them first with `artisan modal cancel`."
                )
                raise StoreIntegrityError(msg)
            if all_verified:
                evidence = "provider_verified"

        if state.status in TERMINAL_STEP_STATUSES:
            resolution = OwnershipResolution(
                step_run_id=state.step_run_id,
                pipeline_run_id=state.pipeline_run_id,
                resolved_at=datetime.now(UTC),
                termination_evidence=evidence,
                reason=sanitized_reason,
                prior_status=prior_status,
                prior_cancellation_status=state.cancellation_status,
            )
            publish_ownership_resolution(
                resolution, delta_root=committer.delta_root, fs=committer.fs
            )
            _write_abandonment_audit(
                committer.delta_root,
                committer.fs,
                state=state,
                evidence=evidence,
                reason=raw_reason,
                observed_remote=observed_remote,
            )
            return AbandonStepResult(
                step_run_id=state.step_run_id,
                pipeline_run_id=state.pipeline_run_id,
                step_number=state.step_number,
                step_name=state.step_name,
                prior_status=prior_status,
                new_status=state.status,
                cancellation_status=state.cancellation_status,
                termination_evidence=evidence,
                ownership_resolution_written=True,
                reason=sanitized_reason,
            )

        tracker = RetainedStepTracker(committer, state.pipeline_run_id)
        if state.status == StepStatus.PENDING:
            abandon_error = f"Abandoned by operator: {sanitized_reason}"
            tracker.transition(step_run_id, StepStatus.PENDING, StepStatus.RUNNING)
            updated = tracker.transition(
                step_run_id,
                StepStatus.RUNNING,
                StepStatus.FAILED,
                result=StepResult(
                    step_name=state.step_name,
                    step_number=state.step_number,
                    status=StepStatus.FAILED,
                    cancellation_status=state.cancellation_status,
                    error=abandon_error,
                    step_run_id=step_run_id,
                    metadata={**state.metadata, "abandoned_by_operator": True},
                ),
                error=abandon_error,
                metadata={**state.metadata, "abandoned_by_operator": True},
            )
            _write_abandonment_audit(
                committer.delta_root,
                committer.fs,
                state=state,
                evidence=evidence,
                reason=raw_reason,
                observed_remote=observed_remote,
            )
            return AbandonStepResult(
                step_run_id=state.step_run_id,
                pipeline_run_id=state.pipeline_run_id,
                step_number=state.step_number,
                step_name=state.step_name,
                prior_status=prior_status,
                new_status=updated.status,
                cancellation_status=updated.cancellation_status,
                termination_evidence=evidence,
                reason=sanitized_reason,
            )

        # Running step: adopt any completed done.json first if safe.
        adopted_units = 0
        refused_seals: tuple[str, ...] = ()
        if committer.holds_writer_lock and state.cancellation_status is None:
            outcome = adopt_step_staged_units(committer, state, staging_root)
            adopted_units = outcome.adopted_units
            refused_seals = outcome.refused_markers

        summary = summarize_step_units(committer, state)
        preserved = summary.completed_count + summary.reused_count
        fenced = len(summary.unsettled_indices)
        cancel_msg = f"Unit abandoned by operator: {sanitized_reason}"
        if summary.unsettled_indices:
            recipe_digest = _recipe_digest(state)
            sw_digest = state.software_digest or ("0" * 64)
            committer.commit_failed_or_cancelled_units(
                [
                    FailedUnitCommit(
                        unit_id=uuid4().hex,
                        pipeline_run_id=state.pipeline_run_id,
                        step_run_id=state.step_run_id,
                        step_number=state.step_number,
                        unit_index=idx,
                        status="cancelled",
                        match_key=None,
                        recipe_digest=recipe_digest,
                        software_digest=sw_digest,
                        software_cacheable=False,
                        read_beyond_inputs=False,
                        input_roles=(),
                        output_roles=(),
                        error=cancel_msg,
                    )
                    for idx in summary.unsettled_indices
                ]
            )

        post = summarize_step_units(committer, state)
        succeeded = post.completed_count + post.reused_count
        failed = post.failed_count + post.cancelled_count
        total = max(post.total_units, succeeded + failed)
        policy = _failure_policy(state)
        infra_error = reconstruct_infrastructure_error(committer, step_run_id)
        if fenced > 0 and infra_error is None and state.cancellation_status is None:
            infra_error = f"Abandoned by operator: {sanitized_reason}"

        final_cancellation = (
            CancellationStatus.CONFIRMED
            if state.cancellation_status == CancellationStatus.REQUESTED
            else state.cancellation_status
        )
        if (
            final_cancellation == CancellationStatus.CONFIRMED
            and state.cancellation_status == CancellationStatus.REQUESTED
        ):
            tracker.record_cancellation(
                step_run_id,
                CancellationAcknowledgement(
                    CancellationStatus.CONFIRMED,
                    f"Operator confirmed termination: {sanitized_reason}",
                ),
            )
        new_status = classify_step_status(
            succeeded,
            failed,
            policy,
            infrastructure_error=infra_error is not None,
            cancellation_status=final_cancellation,
        )
        usable = new_status in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}
        disposition = (
            (
                StepDisposition.CACHE_HIT
                if total > 0 and post.reused_count == total
                else StepDisposition.EXECUTED
            )
            if usable
            else None
        )
        metadata = dict(state.metadata)
        if fenced > 0:
            metadata["abandoned_by_operator"] = True
        first_unit_error = next(iter(post.errors_by_index.values()), None)
        step_error = (
            (
                infra_error
                or first_unit_error
                or f"Step abandoned by operator: {sanitized_reason}"
            )
            if new_status in {StepStatus.FAILED, StepStatus.CANCELLED}
            else (first_unit_error if new_status == StepStatus.PARTIAL else None)
        )
        result = StepResult(
            step_name=state.step_name,
            step_number=state.step_number,
            status=new_status,
            disposition=disposition,
            cancellation_status=final_cancellation,
            error=step_error,
            total_count=0 if new_status == StepStatus.CANCELLED else total,
            succeeded_count=0 if new_status == StepStatus.CANCELLED else succeeded,
            failed_count=0 if new_status == StepStatus.CANCELLED else failed,
            output_roles=state.output_roles if usable else frozenset(),
            output_types=state.output_types if usable else {},
            metadata=metadata,
            step_run_id=step_run_id,
        )
        updated = tracker.publish_terminal(
            step_run_id,
            result=result,
            reused_count=post.reused_count,
            error=step_error,
            metadata=metadata,
        )
        wrote_resolution = False
        if updated.cancellation_status == CancellationStatus.UNKNOWN:
            resolution = OwnershipResolution(
                step_run_id=state.step_run_id,
                pipeline_run_id=state.pipeline_run_id,
                resolved_at=datetime.now(UTC),
                termination_evidence=evidence,
                reason=sanitized_reason,
                prior_status=prior_status,
                prior_cancellation_status=updated.cancellation_status,
            )
            publish_ownership_resolution(
                resolution, delta_root=committer.delta_root, fs=committer.fs
            )
            wrote_resolution = True
        _write_abandonment_audit(
            committer.delta_root,
            committer.fs,
            state=state,
            evidence=evidence,
            reason=raw_reason,
            observed_remote=observed_remote,
        )
        return AbandonStepResult(
            step_run_id=state.step_run_id,
            pipeline_run_id=state.pipeline_run_id,
            step_number=state.step_number,
            step_name=state.step_name,
            prior_status=prior_status,
            new_status=updated.status,
            cancellation_status=updated.cancellation_status,
            termination_evidence=evidence,
            fenced_units=fenced,
            preserved_units=preserved,
            adopted_units=adopted_units,
            refused_seals=refused_seals,
            ownership_resolution_written=wrote_resolution,
            reason=sanitized_reason,
        )


def _sanitize_public_reason(reason: str) -> str:
    return _CLOUD_RESOURCE_ID_RE.sub("<redacted-id>", reason)


def _failure_policy(state: StepState) -> FailurePolicy:
    try:
        opts = json.loads(state.compute_options_json)
        raw = opts.get("failure_policy")
        if raw:
            return FailurePolicy(raw)
    except (ValueError, TypeError):
        pass
    return FailurePolicy.CONTINUE


def _recipe_digest(state: StepState) -> str:
    if state.recipe_json:
        from artisan.schemas.composites.plan import ExecutionRecipe

        return ExecutionRecipe.model_validate_json(state.recipe_json).digest
    return "0" * 32


def _write_abandonment_audit(
    delta_root: str,
    fs: Any,
    *,
    state: StepState,
    evidence: str,
    reason: str,
    observed_remote: list[dict[str, Any]],
) -> None:
    payload = {
        "step_run_id": state.step_run_id,
        "pipeline_run_id": state.pipeline_run_id,
        "step_number": state.step_number,
        "step_name": state.step_name,
        "abandoned_at": datetime.now(UTC).isoformat(),
        "termination_evidence": evidence,
        "reason": reason,
        "observed_remote": observed_remote,
    }
    path = uri_join(
        delta_root,
        "_artisan",
        "diagnostics",
        "abandonment",
        f"{state.step_run_id}.json",
    )
    publish_immutable_bytes(fs, path, canonical_json_bytes(payload))
