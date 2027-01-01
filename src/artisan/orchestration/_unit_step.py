"""Coordinate finite admitted work through the shared step lifecycle."""

from __future__ import annotations

import json
import logging
import os
import shutil
import threading
import time
from collections import deque
from collections.abc import Iterable, Mapping, Sequence
from concurrent.futures import CancelledError, Future
from contextlib import ExitStack, suppress
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal
from uuid import uuid4

import polars as pl

from artisan.composites.base.compiled import CompiledPlan
from artisan.execution.assignment_transport import (
    AdmittedAssignment,
    AssignmentDispatch,
)
from artisan.execution.exceptions import (
    AssignmentExecutionError,
    AssignmentInfrastructureError,
    WorkerExitError,
)
from artisan.execution.external_access import capture_external_access
from artisan.execution.progress import MAX_PROGRESS_BYTES
from artisan.execution.recording.commands import CommandRecorder
from artisan.execution.recording.delivery_diagnostics import (
    publish_delivery_diagnostics,
)
from artisan.execution.recording.dispatch_receipts import write_dispatch_receipt
from artisan.execution.recording.progress_diagnostics import write_unit_progress
from artisan.execution.recording.retained_replay import (
    record_replay_configuration,
    record_replay_diagnostic,
    record_selected_failed_replay_diagnostic,
)
from artisan.orchestration._run_display import StepProgress
from artisan.orchestration.engine.pipeline_inputs import (
    capture_stored_associations,
    resolve_step_inputs,
    resolve_stored_inputs,
)
from artisan.orchestration.engine.pipeline_submission import CapturedStepRequest
from artisan.orchestration.engine.retained_inputs import (
    UnitInputs,
    prepare_step_inputs,
    prepare_stored_inputs,
)
from artisan.orchestration.engine.retained_step_results import (
    RetainedStepResults,
    StepUnitFailure,
    _compute_key_remap,
)
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.orchestration.engine.zip_ancestry import check_zip_ancestry
from artisan.orchestration.retained_replay import RetainedReplayPreparation
from artisan.orchestration.runners.assignment import (
    AssignmentHandle,
    AssignmentLaunchError,
    AssignmentRunner,
    AssignmentSoftware,
    ConfiguredCallsSoftware,
    RunnerSession,
    runner_session_scope,
)
from artisan.schemas.enums import CachePolicy, FailurePolicy, TablePath
from artisan.schemas.execution.admission import AdmissionReference
from artisan.schemas.execution.assignment import (
    AssignmentAttempt,
    DeliveryIdentity,
    StagedDelivery,
)
from artisan.schemas.execution.batch_strategy import BatchStrategy
from artisan.schemas.execution.cache_reuse import (
    CACHE_REUSE_KEY,
    CacheReuse,
    MissReason,
)
from artisan.schemas.execution.dispatch_receipt import DispatchEvent, DispatchReceipt
from artisan.schemas.execution.progress import UnitProgress
from artisan.schemas.execution.retained_replay import RetainedReplayDiagnostic
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.execution.worker_ownership import (
    OwnershipState,
    WorkerOwner,
    launch_cleanup_unknown,
)
from artisan.schemas.operation_config.runner_resources import RunnerResources
from artisan.schemas.orchestration.step_lifecycle import (
    TERMINAL_STEP_STATUSES,
    CancellationAcknowledgement,
    CancellationStatus,
    StepStatus,
)
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage.cache.retained_identity import (
    ineligible_reason,
    with_match_key,
)
from artisan.storage.cache.retained_lookup import (
    RetainedCacheHit,
    UnitLookup,
    lookup_units,
)
from artisan.storage.core.fixed_store_view import capture_store_view
from artisan.storage.io.admission import (
    admission_directory,
    stage_reference_inputs,
    stage_unit_inputs,
)
from artisan.storage.io.retained_commit import (
    ADAPTIVE_BATCH_BYTES,
    ADAPTIVE_BATCH_MAX_AGE_SECONDS,
    ADAPTIVE_BATCH_UNITS,
    FailedUnitCommit,
    RetainedCommitter,
    ReusedUnitCommit,
    StagedUnitCommit,
)
from artisan.storage.io.retained_seal import (
    load_done_marker,
    validate_staged_delivery_location,
)
from artisan.storage.io.step_infrastructure_error import (
    publish_step_infrastructure_error,
)
from artisan.utils.command_supervisor import CLEANUP_SECONDS, CommandOwnershipError
from artisan.utils.configuration_secrets import sensitive_environment
from artisan.utils.external_tools import redact_values

if TYPE_CHECKING:
    from artisan.orchestration._step_queue import RunSteps

_LOGGER = logging.getLogger(__name__)
LOCAL_PROGRESS_POLL_SECONDS = 2.0
MAX_WORKER_CRASHES_IN_A_ROW = 3
_UNIT_CANCELLED = "Unit cancelled before controller acceptance"
_UNIT_DECIDED = CancellationAcknowledgement(
    CancellationStatus.REJECTED, "Unit was superseded or already accepted"
)


@dataclass
class _RunningPack:
    """One launched pack, and what its worker left behind if it exited early."""

    units: dict[AssignmentAttempt, AdmittedAssignment]
    handles: tuple[AssignmentHandle, ...]
    exit_cause: str | None = None
    exit_failed_unit: bool = False
    unstarted: list[AdmittedAssignment] = field(default_factory=list)


class UnitStep:
    """Run a step attempt and retain its workers until cleanup is confirmed."""

    replay_diagnostic: RetainedReplayDiagnostic | None
    _plan: CompiledPlan | None
    _last_infrastructure_error: str | None
    _last_failed_deliveries: dict[int, DeliveryIdentity]

    def execute(self, run: RunSteps, *, plan: CompiledPlan | None) -> StepResult:
        """Run the queued attempt and publish its terminal result."""
        started = time.monotonic()
        try:
            self.check_cancelled()
            source = self.source
            if isinstance(source, CapturedStepRequest):
                run.wait_to_start(self, source.inputs)
                units = self._resolve_units(source, run, plan)
                if units is None:
                    return run.skip_empty_inputs(self)
                assert plan is not None
                prepared = units
            else:
                assert plan is not None
                prepared = (
                    UnitInputs(source.identity, source.boundary, source.artifacts),
                )
            self.check_cancelled()
            _validate_partition_owners(prepared, self.record)
            self._plan = plan
            if not prepared:
                return self.tracker.skip_pending(
                    self.record.step_run_id, skip_reason="no_outer_work"
                )
            software = self.runner.resolve(
                plan,
                self.runner_resources,
                application_modules=self.dispatch.application_modules,
            )
            if plan.called_operations and not (
                isinstance(software, ConfiguredCallsSoftware)
                and software.supports_configured_calls
            ):
                msg = "Selected runner does not support configured operation calls"
                raise ValueError(msg)
            self.check_cancelled()
            if isinstance(source, RetainedReplayPreparation):
                self.replay_diagnostic = source.validate_selection(
                    self.tracker.committer, software.software_digest
                )
                self.check_cancelled()
            attempts = self._build_attempts(plan, prepared, software)
            external_access_by_attempt = {
                attempt: capture_external_access(
                    attempt, unit.artifacts.values(), software
                )
                for attempt, unit in zip(attempts, prepared, strict=True)
                if unit.artifacts is not None
            }
        except CancelledError:
            return self._cancel_unadmitted()
        except AssignmentLaunchError as error:
            self._retain_owners(error.handles, error.worker_owners)
            if launch_cleanup_unknown(
                error.cancellation.status,
                has_owner=bool(error.handles or error.worker_owners),
            ):
                self._closure_unknown = True
            if error.handles:
                message = "Software resolution returned scientific assignment handles"
                return self._finish_error(ValueError(message), started)
            return self._finish_error(error, started)
        except Exception as error:
            return self.fail_before_admission(error)

        try:
            started = time.monotonic()
            self.tracker.start_running(
                self.record.step_run_id,
                recipe=plan.recipe,
                software_digest=software.software_digest,
                total_units=len(attempts),
            )
            self._step_started = True
            reason = ineligible_reason(
                skip_cache=self.skip_cache,
                cacheable=plan.recipe.cacheable,
                software_cacheable=software.software_cacheable,
            )
            if reason is not None:
                self._count_reuse(CacheReuse(), reason, len(attempts))
            unrecorded = not software.software_cacheable and plan.recipe.cacheable
            if self.progress and unrecorded:
                self.progress.unrecorded_runner = self.runner.name
            self.check_cancelled()
            if self.progress:
                self.progress.total = len(attempts)
                self.progress.activity = "running"

            hits: tuple[RetainedCacheHit, ...] = ()
            if reason is None:
                keys = tuple(item.match_key for item in attempts)
                whole = self.results.lookup(
                    self.record.step_run_id,
                    self.record.step_number,
                    self.cache_policy,
                    keys,
                    check_cancelled=self.check_cancelled,
                )
                self.check_cancelled()
                if whole is not None:
                    return self.results.reuse(
                        whole,
                        step_run_id=self.record.step_run_id,
                        pipeline_run_id=self.tracker._pipeline_run_id,
                        step_number=self.record.step_number,
                        step_name=self.record.step_name,
                        attempts=attempts,
                        prepared=prepared,
                        duration_seconds=time.monotonic() - started,
                    )
                lookup = lookup_units(
                    attempts,
                    keys,
                    committer=self.tracker.committer,
                    check_cancelled=self.check_cancelled,
                )
                hits = lookup.hits
                self._count_lookup(len(attempts), lookup)

            miss_attempts, reused_metadata = self._commit_reuse_and_select_misses(
                plan, attempts, prepared, hits
            )
            pending = self._stage_miss_inputs(
                plan,
                miss_attempts,
                software,
                external_access_by_attempt=external_access_by_attempt,
            )
            observed, infrastructure_error, unit_metadata = self._dispatch_and_collect(
                pending, software
            )
            merged_unit_metadata = {**reused_metadata, **unit_metadata}
            failures = self._terminal_failures(observed)
            self._persist_unsettled_failures(failures, plan)
            self._settle_cancellation()
            self._last_infrastructure_error = (
                None if self._user_cancelled else infrastructure_error
            )
            self._last_failed_deliveries = {
                idx: failure.failed_delivery
                for idx, failure in failures.items()
                if failure.failed_delivery is not None
            }
            result = self.results.publish_step_result(
                self.record.step_run_id,
                recipe=plan.recipe,
                failures=failures,
                duration_seconds=time.monotonic() - started,
                failure_policy=self.failure_policy,
                infrastructure_error=self._last_infrastructure_error,
                extra_metadata=self._reuse_metadata(),
                unit_metadata=merged_unit_metadata,
            )
            if self.replay_diagnostic is not None:
                for failure in failures.values():
                    if failure.failed_delivery is not None:
                        record_selected_failed_replay_diagnostic(
                            failure.failed_delivery,
                            self.replay_diagnostic,
                            committer=self.tracker.committer,
                        )
            return result
        except Exception as error:
            return self._finish_error(error, started)
        finally:
            self._cleanup_transient_inputs()

    def __init__(
        self,
        record: StepStartRecord,
        *,
        source: CapturedStepRequest | RetainedReplayPreparation,
        tracker: RetainedStepTracker,
        runner: AssignmentRunner,
        dispatch: AssignmentDispatch,
        storage: StorageConfig | None = None,
        replay_resources: RunnerResources | None = None,
        runner_session: RunnerSession | None = None,
    ) -> None:
        self.progress: StepProgress | None = None
        self._reuse: CacheReuse | None = None
        self.record = record
        self.source = source
        self.tracker = tracker
        self.results = RetainedStepResults(tracker)
        self.reader = self.results.reader
        self.runner = runner
        self._runner_session = runner_session
        self.dispatch = dispatch
        self.storage = StorageConfig() if storage is None else storage
        if isinstance(source, CapturedStepRequest):
            self.runner_resources = source.resources
            self.batch_strategy = source.batch_strategy
            self.skip_cache = source.skip_cache
            self.cache_policy = source.cache_policy
            self.failure_policy = source.failure_policy
            self.recorder = source.recorder
            replay = None
        else:
            self.runner_resources = (
                replay_resources or RunnerResources.model_validate({})
            ).model_copy(deep=True)
            self.batch_strategy = BatchStrategy.model_validate({})
            self.skip_cache = True
            self.cache_policy = CachePolicy.ALL_SUCCEEDED
            self.failure_policy = FailurePolicy.CONTINUE
            self.recorder = CommandRecorder()
            replay = source
        self.replay_diagnostic = None
        if replay is not None and (
            record.step_run_id != replay.identity.step_run_id
            or record.replay_of_execution_run_id != replay.source_unit_id
        ):
            msg = "Diagnostic execution requires its exact fresh replay owner"
            raise ValueError(msg)
        self.recorder._learn_json(self.storage)
        self._sensitive_runtime_env = sensitive_environment(
            dispatch.runtime_env, dispatch.public_runtime_env
        )
        self._sensitive_runtime_values = tuple(self._sensitive_runtime_env.values())
        self.recorder.add_sensitive_data(self._sensitive_runtime_values)
        self.lock = threading.RLock()
        self._stop = threading.Event()
        self._plan = None
        self._attempts: tuple[AssignmentAttempt, ...] = ()
        self._attempt_by_index: dict[int, AssignmentAttempt] = {}
        self._unit_inputs_by_index: dict[int, UnitInputs] = {}
        self._input_dirs: dict[AssignmentAttempt, Path] = {}
        self._settled_indices: set[int] = set()
        self._unit_statuses: dict[int, Literal["failed", "cancelled"]] = {}
        self._launching: tuple[AssignmentAttempt, ...] = ()
        self._handles: list[AssignmentHandle] = []
        self._unit_decisions: dict[AssignmentAttempt, threading.RLock] = {}
        self._cancelled_units: dict[AssignmentAttempt, CancellationAcknowledgement] = {}
        self._worker_owners: list[WorkerOwner] = []
        self.future: Future[StepResult] | None = None
        self._cancel_deadline: float | None = None
        self._user_cancelled = False
        self._cancel_answered = threading.Event()
        self._closure_unknown = False
        self._step_started = False
        self._infrastructure_error_recorded = False
        self._worker_crashes_in_a_row = 0
        self._observed_failures: dict[
            int, tuple[AssignmentHandle, StepUnitFailure]
        ] = {}
        self._dispatch_receipts: dict[int, DispatchReceipt] = {}
        self._last_infrastructure_error = None
        self._last_failed_deliveries = {}
        self._step_dispatch = replace(
            dispatch,
            on_dispatch_event=self._handle_dispatch_event,
            on_unit_progress=self._handle_unit_progress,
        )

    @classmethod
    def from_replay(
        cls,
        replay: RetainedReplayPreparation,
        *,
        committer: RetainedCommitter,
        runner: AssignmentRunner,
        dispatch: AssignmentDispatch,
        storage: StorageConfig | None = None,
        runner_resources: RunnerResources | None = None,
    ) -> UnitStep:
        """Run one frozen unit under a fresh, isolated diagnostic pipeline owner."""
        recipe = replay.plan.recipe
        record = StepStartRecord(
            step_run_id=replay.identity.step_run_id,
            replay_of_execution_run_id=replay.source_unit_id,
            step_number=replay.source.step_number,
            step_name=recipe.definition.name,
            operation_class=f"{recipe.definition.module}.{recipe.definition.qualname}",
            params_json=recipe.params_json,
            input_refs_json="{}",
            compute_backend=runner.name,
            compute_options_json=json.dumps(
                {"dynamic_output_roles": recipe.runtime_defined_outputs}
            ),
            output_roles_json=json.dumps(sorted(item.role for item in recipe.outputs)),
            output_types_json=json.dumps(
                {item.role: item.artifact_type for item in recipe.outputs}
            ),
        )
        return cls(
            record,
            source=replay,
            tracker=RetainedStepTracker(committer, f"replay-{uuid4().hex}"),
            runner=runner,
            dispatch=replace(dispatch, runtime_env=replay.runtime_env),
            storage=storage,
            replay_resources=runner_resources,
        )

    def _resolve_units(
        self,
        source: CapturedStepRequest,
        run: RunSteps,
        plan: CompiledPlan | None,
    ) -> tuple[UnitInputs, ...] | None:
        """Resolve the submitted inputs into units, or None if all are empty."""
        check_cancelled = partial(run.check_cancellation, self)
        if source.is_curator:
            stored = resolve_stored_inputs(
                source.inputs,
                record=self.record,
                committer=self.tracker.committer,
                storage=self.storage,
                check_cancelled=check_cancelled,
                input_specs=source.definition.inputs,
            )
            if stored and not any(stored.values()):
                return None
            if source.pairs_by_position():
                check_zip_ancestry(
                    stored, self.tracker.committer, setting="pairing", lineage=False
                )
            check_cancelled()
            assert plan is not None
            associated = capture_stored_associations(
                stored, plan.recipe, self.tracker.committer
            )
            return (
                prepare_stored_inputs(
                    stored, plan.recipe, associated, step_run_id=self.record.step_run_id
                ),
            )
        roles = resolve_step_inputs(
            source.inputs,
            record=self.record,
            committer=self.tracker.committer,
            storage=self.storage,
            check_cancelled=check_cancelled,
            input_specs=source.definition.inputs,
        )
        if roles and not any(roles.values()):
            return None
        check_cancelled()
        assert plan is not None
        return prepare_step_inputs(
            plan.recipe,
            roles,
            step_run_id=self.record.step_run_id,
            reader=self.reader,
            constants=plan.constants,
        )

    def _build_attempts(
        self,
        plan: CompiledPlan,
        prepared: Sequence[UnitInputs],
        software: AssignmentSoftware,
    ) -> tuple[AssignmentAttempt, ...]:
        attempts = tuple(
            with_match_key(
                AssignmentAttempt(
                    assignment=unit.assignment,
                    attempt=0,
                    generation=0,
                    recipe_digest=plan.recipe.digest,
                    software_digest=software.software_digest,
                    software_cacheable=software.software_cacheable,
                    input_context_digest=unit.boundary.input_context_digest,
                    replay_of_execution_run_id=self.record.replay_of_execution_run_id,
                ),
                plan.recipe,
                unit.boundary,
            )
            for unit in prepared
        )
        with self.lock:
            self._attempts = attempts
            self._attempt_by_index = {a.assignment.unit_index: a for a in attempts}
            self._unit_inputs_by_index = {u.assignment.unit_index: u for u in prepared}
        return attempts

    def _commit_reuse_and_select_misses(
        self,
        plan: CompiledPlan,
        attempts: tuple[AssignmentAttempt, ...],
        prepared: tuple[UnitInputs, ...],
        hits: Iterable[RetainedCacheHit],
    ) -> tuple[tuple[tuple[AssignmentAttempt, UnitInputs], ...], dict[str, Any]]:
        by_index = {u.assignment.unit_index: u for u in prepared}
        reused_commits: list[ReusedUnitCommit] = []
        reused_indices: set[int] = set()
        for hit in hits:
            if self._stop.is_set():
                break
            idx = hit.attempt.assignment.unit_index
            unit = by_index[idx]
            key_remap = _compute_key_remap(self.reader, hit.source_unit_id, unit)
            reused_commits.append(
                ReusedUnitCommit(
                    unit_id=uuid4().hex,
                    pipeline_run_id=self.tracker._pipeline_run_id,
                    step_run_id=self.record.step_run_id,
                    step_number=self.record.step_number,
                    unit_index=idx,
                    match_key=hit.attempt.match_key,
                    recipe_digest=hit.attempt.recipe_digest,
                    software_digest=hit.attempt.software_digest,
                    software_cacheable=hit.attempt.software_cacheable,
                    source_unit_id=hit.source_unit_id,
                    target_boundary=unit.boundary,
                    assignment_id=hit.attempt.assignment.assignment_id,
                    input_roles=tuple(g.role for g in unit.boundary.boundary_inputs),
                    output_roles=hit.output_roles,
                    key_remap=key_remap,
                    replay_of_unit_id=self.record.replay_of_execution_run_id,
                    duration_seconds=0.0,
                )
            )
            reused_indices.add(idx)
        reused_metadata: dict[str, Any] = {}
        if reused_commits:
            reused_metadata = self._reused_step_metadata(
                [item.source_unit_id for item in reused_commits]
            )
            self.tracker.committer.commit_reused_batch(reused_commits)
            with self.lock:
                self._settled_indices.update(reused_indices)
            for item in reused_commits:
                assert self._reuse is not None
                self._reuse.record_reuse()
                if self.progress:
                    self.progress.observe(item.unit_index, "reused")
        return (
            tuple(
                (attempt, unit)
                for attempt, unit in zip(attempts, prepared, strict=True)
                if attempt.assignment.unit_index not in reused_indices
            ),
            reused_metadata,
        )

    def _reused_step_metadata(self, source_unit_ids: Sequence[str]) -> dict[str, Any]:
        """Recover authored step metadata from source steps of unit-level cache hits."""
        committer = self.tracker.committer
        step_ids = (
            committer.scan_table(TablePath.UNITS)
            .filter(pl.col("unit_id").is_in(sorted(set(source_unit_ids))))
            .select("step_run_id")
            .unique()
            .collect()["step_run_id"]
            .to_list()
        )
        if not step_ids:
            return {}
        excluded = {
            "pipeline_defaults",
            "skip_reason",
            "abandoned_by_operator",
            "reuse_summary",
            "cache_reuse",
        }
        rows = (
            committer.scan_table(TablePath.STEPS)
            .filter(pl.col("step_run_id").is_in(step_ids))
            .sort("step_run_id", "state_sequence")
            .group_by("step_run_id", maintain_order=True)
            .last()
            .select("metadata")
            .collect()
        )
        merged: dict[str, Any] = {}
        for (raw_meta,) in rows.iter_rows():
            if not raw_meta:
                continue
            parsed = json.loads(raw_meta)
            if isinstance(parsed, dict):
                for key, value in parsed.items():
                    if key not in excluded:
                        merged[key] = value
        return merged

    def _stage_miss_inputs(
        self,
        plan: CompiledPlan,
        misses: Sequence[tuple[AssignmentAttempt, UnitInputs]],
        software: AssignmentSoftware,
        *,
        external_access_by_attempt: Mapping[AssignmentAttempt, Any] | None = None,
    ) -> tuple[AdmittedAssignment, ...]:
        committer = self.tracker.committer
        staged: list[AdmittedAssignment] = []
        for attempt, unit in misses:
            self.check_cancelled()
            if unit.artifacts is None:
                reference: AdmissionReference = stage_reference_inputs(
                    attempt,
                    plan.recipe,
                    unit.boundary,
                    capture_store_view(committer),
                    pipeline_run_id=self.tracker._pipeline_run_id,
                    step_number=self.record.step_number,
                    admissions_root=self._step_dispatch.admissions_root,
                )
            else:
                ext_access = (
                    external_access_by_attempt[attempt]
                    if external_access_by_attempt is not None
                    and attempt in external_access_by_attempt
                    else capture_external_access(
                        attempt, unit.artifacts.values(), software
                    )
                )
                reference = stage_unit_inputs(
                    attempt,
                    plan.recipe,
                    unit.boundary,
                    unit.artifacts,
                    pipeline_run_id=self.tracker._pipeline_run_id,
                    step_number=self.record.step_number,
                    admissions_root=self._step_dispatch.admissions_root,
                    files_root=committer.files_root,
                    fs=committer.fs,
                    artifact_fs=committer.fs,
                    external_access=ext_access,
                )
            self._input_dirs[attempt] = Path(
                admission_directory(self._step_dispatch.admissions_root, attempt)
            )
            staged.append(AdmittedAssignment(plan, reference))
        return tuple(staged)

    def _cleanup_transient_inputs(self) -> None:
        if (
            self.dispatch.preserve_staging
            or self._closure_unknown
            or self.ownership_state() != OwnershipState.CLOSED
        ):
            return
        for path in self._input_dirs.values():
            parent = path.parent
            if parent.exists():
                shutil.rmtree(parent, ignore_errors=True)

    def _count_reuse(self, reuse: CacheReuse, reason: MissReason, count: int) -> None:
        reuse.add(reason, count)
        self._reuse = reuse
        if self.progress:
            self.progress.reuse = reuse

    def _count_lookup(self, units: int, lookup: UnitLookup) -> None:
        """Give every unit one reason; hits wait until their reuse is recorded."""
        reuse = CacheReuse()
        reuse.add(MissReason.SEARCHED_STORE, lookup.searched_store)
        reuse.add(MissReason.NO_MATCH, units - len(lookup.hits) - lookup.searched_store)
        self._count_reuse(reuse, MissReason.STOPPED_BEFORE_REUSE, len(lookup.hits))

    def _reuse_metadata(self) -> dict[str, object] | None:
        if self._reuse is None:
            return None
        counts = self._reuse.model_dump(mode="json")
        return {CACHE_REUSE_KEY: counts}

    def _dispatch_and_collect(
        self, assignments: Sequence[AdmittedAssignment], software: AssignmentSoftware
    ) -> tuple[dict[int, StepUnitFailure], str | None, dict[str, Any]]:
        size = self.batch_strategy.units_per_worker
        pending = deque(
            tuple(assignments[index : index + size])
            for index in range(0, len(assignments), size)
        )
        active: list[_RunningPack] = []
        observed: set[AssignmentAttempt] = set()
        progress_poll: dict[
            AssignmentAttempt, tuple[float, tuple[int, int] | None]
        ] = {}
        failures: dict[int, StepUnitFailure] = {}
        unit_metadata: dict[str, Any] = {}
        failed_pack_attempts: set[AssignmentAttempt] = set()
        stop_reason: str | None = None
        infrastructure_error: str | None = None
        limit = self.batch_strategy.max_workers or len(pending)

        pending_commits: list[tuple[StagedDelivery, StagedUnitCommit]] = []
        pending_bytes = 0
        pending_since: float | None = None

        def flush_commits() -> None:
            nonlocal pending_bytes, pending_since
            if not pending_commits:
                return
            batch = list(pending_commits)
            pending_commits.clear()
            pending_bytes = 0
            pending_since = None
            self._commit_staged_batch(batch, failures, unit_metadata)

        try:
            while pending or active:
                while (
                    pending
                    and len(active) < limit
                    and not self._stop.is_set()
                    and stop_reason is None
                ):
                    launched = self._launch_next(pending.popleft(), software, failures)
                    if launched is not None:
                        active.append(launched)

                for running in active:
                    ready = [
                        handle
                        for handle in reversed(running.handles)
                        if handle.attempt not in observed and handle.done()
                    ]
                    for handle in reversed(ready):
                        unit_infra_error, staged = self._collect_finished_unit(
                            handle,
                            running,
                            failures,
                            failed_pack_attempts=failed_pack_attempts,
                        )
                        observed.add(handle.attempt)
                        if staged is not None:
                            self._worker_crashes_in_a_row = 0
                            receipt, commit, nbytes = staged
                            pending_commits.append((receipt, commit))
                            pending_bytes += nbytes
                            if pending_since is None:
                                pending_since = time.monotonic()
                        if unit_infra_error is not None:
                            if infrastructure_error is None:
                                infrastructure_error = unit_infra_error
                                self._record_infrastructure_error(infrastructure_error)
                            stop_reason = (
                                "a unit infrastructure failure stopped dispatch"
                            )
                            failed_pack_attempts.update(running.units)
                    for handle in running.handles:
                        if handle.attempt not in observed:
                            self._poll_local_handle_progress(handle, progress_poll)

                should_flush = bool(pending_commits) and (
                    len(pending_commits) >= ADAPTIVE_BATCH_UNITS
                    or pending_bytes >= ADAPTIVE_BATCH_BYTES
                    or (
                        pending_since is not None
                        and (time.monotonic() - pending_since)
                        >= ADAPTIVE_BATCH_MAX_AGE_SECONDS
                    )
                    or self._stop.is_set()
                    or stop_reason is not None
                )
                if should_flush:
                    flush_commits()

                retained = []
                for running in active:
                    ownership = self._pack_ownership(running.handles)
                    if ownership == OwnershipState.UNKNOWN:
                        self._closure_unknown = True
                        self._record_infrastructure_error(
                            "Assignment cleanup could not be confirmed",
                            suppress_errors=True,
                        )
                        self._stop.set()
                    if ownership != OwnershipState.CLOSED or any(
                        attempt not in observed for attempt in running.units
                    ):
                        retained.append(running)
                        continue
                    if running.exit_cause is None:
                        continue
                    self._worker_crashes_in_a_row += 1
                    if running.unstarted:
                        self._release_unstarted(running.unstarted)
                        observed.difference_update(
                            unit.admission.attempt for unit in running.unstarted
                        )
                        pending.append(tuple(running.unstarted))
                    if self.failure_policy == FailurePolicy.FAIL_FAST:
                        if (
                            infrastructure_error is None
                            and not running.exit_failed_unit
                        ):
                            infrastructure_error = running.exit_cause
                            self._record_infrastructure_error(infrastructure_error)
                    elif (
                        stop_reason is None
                        and self._worker_crashes_in_a_row >= MAX_WORKER_CRASHES_IN_A_ROW
                    ):
                        stop_reason = (
                            f"{MAX_WORKER_CRASHES_IN_A_ROW} worker crashes in a row "
                            "stopped dispatch"
                        )
                        infrastructure_error = (
                            f"{stop_reason}. Last: {running.exit_cause}"
                        )
                        self._record_infrastructure_error(infrastructure_error)
                active = retained
                if self._stop.is_set():
                    stop_reason = "execution stopped"
                if stop_reason is not None:
                    dropped = [unit for pack in pending for unit in pack]
                    if dropped:
                        drop_reason = f"not started: {stop_reason}"
                        for unit in dropped:
                            attempt = unit.admission.attempt
                            idx = attempt.assignment.unit_index
                            self._unit_statuses.setdefault(idx, "cancelled")
                            failures[idx] = StepUnitFailure(
                                error=_UNIT_CANCELLED
                                if attempt in self._cancelled_units
                                else drop_reason
                            )
                    pending.clear()
                if self._stop.is_set():
                    if self._closure_unknown:
                        self._record_infrastructure_error(
                            "Assignment cleanup could not be confirmed",
                            suppress_errors=True,
                        )
                    outcome = self._cancel_live()
                    if outcome.status == CancellationStatus.UNKNOWN:
                        for running in active:
                            for attempt in running.units:
                                idx = attempt.assignment.unit_index
                                self._unit_statuses.setdefault(idx, "cancelled")
                                failures.setdefault(
                                    idx,
                                    StepUnitFailure(
                                        error="Assignment cleanup could not be confirmed"
                                    ),
                                )
                        break
                if active:
                    time.sleep(0.02)
        finally:
            flush_commits()
        return failures, infrastructure_error, unit_metadata

    def _commit_staged_batch(
        self,
        batch: Sequence[tuple[StagedDelivery, StagedUnitCommit]],
        failures: dict[int, StepUnitFailure],
        unit_metadata: dict[str, Any],
    ) -> None:
        committer = self.tracker.committer
        with ExitStack() as decisions:
            for receipt, _ in batch:
                decision = self._unit_decisions.get(receipt.delivery.attempt)
                if decision is not None:
                    decisions.enter_context(decision)
            ready: list[tuple[StagedDelivery, StagedUnitCommit]] = []
            for receipt, commit in batch:
                attempt = receipt.delivery.attempt
                idx = attempt.assignment.unit_index
                if idx in self._settled_indices:
                    continue
                if attempt in self._cancelled_units or self._user_cancelled:
                    self._unit_statuses[idx] = "cancelled"
                    failures[idx] = StepUnitFailure(
                        error="Assignment was fenced before controller acceptance"
                    )
                    continue
                ready.append((receipt, commit))
            if not ready:
                return
            committer.commit_completed_batch(
                [commit for _, commit in ready],
                preserve_staging=self.dispatch.preserve_staging,
            )
            with self.lock:
                for _, commit in ready:
                    self._settled_indices.add(commit.marker.unit_index)
            for receipt, commit in ready:
                self._worker_crashes_in_a_row = 0
                if commit.marker.metadata:
                    unit_metadata.update(commit.marker.metadata)
                if self.progress:
                    self.progress.observe(commit.marker.unit_index, "accepted")
                if self.replay_diagnostic is not None:
                    record_replay_diagnostic(
                        receipt,
                        self.replay_diagnostic,
                        delta_root=committer.delta_root,
                        fs=committer.fs,
                    )

    def _persist_unsettled_failures(
        self,
        failures: dict[int, StepUnitFailure],
        plan: CompiledPlan | None,
    ) -> None:
        """Persist failed/cancelled units to orchestration/units (with inputs for replay)."""
        to_persist: list[FailedUnitCommit] = []
        for idx, failure in sorted(failures.items()):
            if idx in self._settled_indices:
                continue
            attempt = self._attempt_by_index.get(idx)
            unit = self._unit_inputs_by_index.get(idx)
            if attempt is None or unit is None:
                continue
            status = self._unit_statuses.get(
                idx,
                "failed" if failure.failed_delivery is not None else "cancelled",
            )
            unit_id = (
                failure.failed_delivery.delivery_id
                if failure.failed_delivery is not None
                else uuid4().hex
            )
            is_failed = status == "failed"
            to_persist.append(
                FailedUnitCommit(
                    unit_id=unit_id,
                    pipeline_run_id=self.tracker._pipeline_run_id,
                    step_run_id=self.record.step_run_id,
                    step_number=self.record.step_number,
                    unit_index=idx,
                    status=status,
                    match_key=attempt.match_key,
                    recipe_digest=attempt.recipe_digest,
                    software_digest=attempt.software_digest,
                    software_cacheable=attempt.software_cacheable,
                    read_beyond_inputs=False,
                    input_roles=tuple(g.role for g in unit.boundary.boundary_inputs),
                    output_roles=(),
                    error=failure.error,
                    boundary=unit.boundary if is_failed else None,
                    assignment_id=attempt.assignment.assignment_id
                    if is_failed
                    else None,
                    artifacts=unit.artifacts if is_failed else None,
                    replay_of_unit_id=self.record.replay_of_execution_run_id,
                    input_dir=None,
                )
            )
        if to_persist:
            self.tracker.committer.commit_failed_or_cancelled_units(
                to_persist, preserve_staging=self.dispatch.preserve_staging
            )
            with self.lock:
                self._settled_indices.update(item.unit_index for item in to_persist)

    def _launch_next(
        self,
        pack: tuple[AdmittedAssignment, ...],
        software: AssignmentSoftware,
        failures: dict[int, StepUnitFailure],
    ) -> _RunningPack | None:
        """Launch the units of one pack that nobody cancelled while they waited."""
        with ExitStack() as decisions:
            for unit in pack:
                decision = self._unit_decisions.get(unit.admission.attempt)
                if decision is not None:
                    decisions.enter_context(decision)
            units = {}
            for unit in pack:
                attempt = unit.admission.attempt
                if attempt in self._cancelled_units:
                    idx = attempt.assignment.unit_index
                    self._unit_statuses[idx] = "cancelled"
                    failures[idx] = StepUnitFailure(error=_UNIT_CANCELLED)
                else:
                    units[attempt] = unit
            if not units:
                return None
            handles = self._launch_pack(tuple(units.values()), software)
        return _RunningPack(units, handles) if handles else None

    def _release_unstarted(self, units: Sequence[AdmittedAssignment]) -> None:
        """Close the dispatch receipts of units that go back to the queue."""
        for unit in units:
            attempt = unit.admission.attempt
            self._record_fallback_dispatch(
                attempt, ended=True, ownership_state="closed"
            )
            with self.lock:
                self._dispatch_receipts.pop(attempt.assignment.unit_index, None)

    def _pack_ownership(
        self, handles: Sequence[AssignmentHandle | WorkerOwner]
    ) -> OwnershipState:
        states = [handle.ownership_state() for handle in handles]
        if OwnershipState.UNKNOWN in states:
            return OwnershipState.UNKNOWN
        if OwnershipState.PENDING in states:
            return OwnershipState.PENDING
        return OwnershipState.CLOSED

    def _launch_pack(
        self,
        pack: tuple[AdmittedAssignment, ...],
        software: AssignmentSoftware,
    ) -> tuple[AssignmentHandle, ...]:
        attempts = tuple(unit.admission.attempt for unit in pack)
        expected = set(attempts)
        with self.lock:
            self.check_cancelled()
            self._launching = attempts
        try:
            with runner_session_scope(self._runner_session):
                handles = self.runner.launch(
                    pack, software=software, dispatch=self._step_dispatch
                )
        except AssignmentLaunchError as error:
            with self.lock:
                self._retain_owners(
                    error.handles, error.worker_owners, expected=expected
                )
                actual = tuple(handle.attempt for handle in error.handles)
                if len(set(actual)) != len(actual) or set(actual) - expected:
                    self._closure_unknown = True
                    msg = "Runner startup error returned foreign or duplicate assignment ownership"
                    raise ValueError(msg) from error
                if launch_cleanup_unknown(
                    error.cancellation.status,
                    has_owner=bool(error.handles or error.worker_owners),
                ):
                    self._closure_unknown = True
                else:
                    self._launching = ()
            raise
        except Exception:
            with self.lock:
                self._launching = ()
            raise
        with self.lock:
            self._retain_owners(handles, expected=expected)
            actual = tuple(handle.attempt for handle in handles)
            if expected - set(actual):
                self._closure_unknown = True
            else:
                self._launching = ()
            if actual != attempts:
                msg = "Runner returned changed or incomplete assignment ownership"
                raise ValueError(msg)
        if self.runner.name != "modal":
            for handle in handles:
                self._record_fallback_dispatch(handle.attempt, ended=False)
        return handles

    def _progress_sensitive_values(self) -> tuple[str, ...]:
        return tuple(
            dict.fromkeys(
                (
                    *self.recorder.sensitive_values,
                    *self._sensitive_runtime_values,
                )
            )
        )

    def _handle_unit_progress(
        self, attempt: AssignmentAttempt, progress: UnitProgress
    ) -> None:
        """Mirror validated diagnostic progress from a provider callback."""
        committer = self.tracker.committer
        unit_index = attempt.assignment.unit_index
        snapshot = write_unit_progress(
            committer.delta_root,
            self.record.step_run_id,
            unit_index,
            progress,
            fs=committer.fs,
            sensitive_values=self._progress_sensitive_values(),
        )
        if snapshot is not None and self.progress is not None:
            self.progress.observe_progress(unit_index, snapshot)

    def _poll_local_handle_progress(
        self,
        handle: AssignmentHandle,
        poll_state: dict[AssignmentAttempt, tuple[float, tuple[int, int] | None]],
    ) -> None:
        progress_path_fn = getattr(handle, "progress_file_path", None)
        if not callable(progress_path_fn):
            return
        now = time.monotonic()
        last_checked, last_stat = poll_state.get(handle.attempt, (0.0, None))
        if last_checked > 0.0 and (now - last_checked) < LOCAL_PROGRESS_POLL_SECONDS:
            return
        path = progress_path_fn()
        if path is None:
            return
        try:
            st = path.stat()
        except OSError:
            return
        stat_key = (st.st_mtime_ns, st.st_size)
        poll_state[handle.attempt] = (now, stat_key)
        if stat_key == last_stat:
            return
        try:
            with path.open("rb") as stream:
                raw = stream.read(MAX_PROGRESS_BYTES + 1)
        except OSError:
            return
        committer = self.tracker.committer
        unit_index = handle.attempt.assignment.unit_index
        snapshot = write_unit_progress(
            committer.delta_root,
            self.record.step_run_id,
            unit_index,
            raw,
            fs=committer.fs,
            sensitive_values=self._progress_sensitive_values(),
        )
        if snapshot is not None and self.progress is not None:
            self.progress.observe_progress(unit_index, snapshot)

    def _handle_dispatch_event(self, event: DispatchEvent) -> None:
        """Persist provider-reported dispatch handles immediately as diagnostic JSON."""
        unit_index = event.attempt.assignment.unit_index
        now = datetime.now(UTC)
        with self.lock:
            existing = self._dispatch_receipts.get(unit_index)
            submitted_at = existing.submitted_at if existing is not None else now
            ended_at = (
                now
                if event.ended
                else (existing.ended_at if existing is not None else None)
            )
            receipt = DispatchReceipt(
                pipeline_run_id=self.tracker._pipeline_run_id,
                step_run_id=self.record.step_run_id,
                step_number=self.record.step_number,
                unit_index=unit_index,
                assignment_id=event.attempt.assignment.assignment_id,
                attempt=event.attempt.attempt,
                generation=event.attempt.generation,
                driver_pid=os.getpid(),
                submitted_at=submitted_at,
                ended_at=ended_at,
                provider=event.provider,
                remote_handle_id=(
                    event.remote_handle_id
                    if event.remote_handle_id is not None
                    else (existing.remote_handle_id if existing else None)
                ),
                task_id=(
                    event.task_id
                    if event.task_id is not None
                    else (existing.task_id if existing else None)
                ),
                app_name=(
                    event.app_name
                    if event.app_name is not None
                    else (existing.app_name if existing else None)
                ),
                environment_name=(
                    event.environment_name
                    if event.environment_name is not None
                    else (existing.environment_name if existing else None)
                ),
                callback_apps=(
                    dict(event.callback_apps)
                    if event.callback_apps
                    else (dict(existing.callback_apps) if existing else {})
                ),
                last_observed_phase=(
                    event.last_observed_phase
                    if event.last_observed_phase is not None
                    else (existing.last_observed_phase if existing else None)
                ),
                ownership_state=(
                    event.ownership_state
                    if event.ownership_state is not None
                    else (existing.ownership_state if existing else None)
                ),
            )
            self._dispatch_receipts[unit_index] = receipt
        try:
            write_dispatch_receipt(
                receipt,
                delta_root=self.tracker.committer.delta_root,
                fs=self.tracker.committer.fs,
            )
        except Exception as error:
            with suppress(Exception):
                _LOGGER.warning(
                    "Dispatch receipt write failed for %s unit %d (%s)",
                    self.record.step_run_id,
                    unit_index,
                    type(error).__name__,
                )

    def _record_fallback_dispatch(
        self,
        attempt: AssignmentAttempt,
        *,
        ended: bool,
        ownership_state: Literal["pending", "closed", "unknown"] = "pending",
    ) -> None:
        unit_index = attempt.assignment.unit_index
        with self.lock:
            existing = self._dispatch_receipts.get(unit_index)
            if not ended and existing is not None:
                return
            if ended and existing is not None and existing.ended_at is not None:
                return
        self._handle_dispatch_event(
            DispatchEvent(
                attempt=attempt,
                provider=self.runner.name,
                ownership_state=ownership_state,
                ended=ended,
            )
        )

    def _retain_owners(
        self,
        handles: Sequence[AssignmentHandle],
        owners: Sequence[WorkerOwner] = (),
        *,
        expected: set[AssignmentAttempt] | None = None,
    ) -> None:
        with self.lock:
            self._handles.extend(handles)
            for handle in handles:
                if expected is not None and handle.attempt in expected:
                    self._unit_decisions.setdefault(handle.attempt, threading.RLock())
            for owner in (
                *owners,
                *(handle.worker_owner for handle in handles),
            ):
                if owner is not None and not any(
                    owner is existing for existing in self._worker_owners
                ):
                    self._worker_owners.append(owner)

    def _publish_handle_diagnostics(self, handle: AssignmentHandle) -> None:
        """Persist optional inline worker diagnostics without affecting result authority."""
        ownership = handle.ownership_state()
        self._record_fallback_dispatch(
            handle.attempt,
            ended=True,
            ownership_state=(
                "closed"
                if ownership == OwnershipState.CLOSED
                else "unknown"
                if ownership == OwnershipState.UNKNOWN
                else "pending"
            ),
        )
        committer = self.tracker.committer
        try:
            diagnostics = handle.delivery_diagnostics()
            if diagnostics is None:
                return
            if diagnostics.delivery.attempt != handle.attempt:
                return
            publish_delivery_diagnostics(
                diagnostics, delta_root=committer.delta_root, fs=committer.fs
            )
        except Exception as error:
            with suppress(Exception):
                _LOGGER.warning(
                    "Execution diagnostics unavailable for assignment %s (%s)",
                    handle.attempt.assignment.assignment_id,
                    type(error).__name__,
                )

    def _collect_finished_unit(
        self,
        handle: AssignmentHandle,
        running: _RunningPack,
        failures: dict[int, StepUnitFailure],
        *,
        failed_pack_attempts: set[AssignmentAttempt] | None = None,
    ) -> tuple[str | None, tuple[StagedDelivery, StagedUnitCommit, int] | None]:
        """Collect one completed or failed unit handle."""
        committer = self.tracker.committer
        index = handle.attempt.assignment.unit_index
        try:
            receipt = handle.result(timeout=0)
        except CommandOwnershipError:
            self._publish_handle_diagnostics(handle)
            self._closure_unknown = True
            raise
        except AssignmentInfrastructureError as error:
            self._publish_handle_diagnostics(handle)
            if self.failure_policy != FailurePolicy.CONTINUE:
                raise
            diagnostic = self._diagnostic(error)
            if self.progress:
                self.progress.failure(diagnostic, index, None)
            self._unit_statuses[index] = "cancelled"
            failures[index] = StepUnitFailure(error=diagnostic)
            return diagnostic, None
        except WorkerExitError as error:
            self._record_worker_exit(handle, error, running, failures)
            return None, None
        except CancelledError as error:
            self._publish_handle_diagnostics(handle)
            with self._unit_decisions[handle.attempt]:
                if handle.attempt in self._cancelled_units:
                    self._unit_statuses[index] = "cancelled"
                    failures[index] = StepUnitFailure(error=_UNIT_CANCELLED)
                    return None, None
            pack_aborted = (
                failed_pack_attempts is not None
                and handle.attempt in failed_pack_attempts
            )
            if not self._stop.is_set() and not pack_aborted:
                raise
            diagnostic = (
                "Unit skipped after pack infrastructure failure"
                if pack_aborted
                else self._diagnostic(error)
            )
            self._unit_statuses[index] = "cancelled"
            failures[index] = StepUnitFailure(error=diagnostic)
            if self.failure_policy == FailurePolicy.FAIL_FAST:
                self._stop.set()
            return None, None
        except AssignmentExecutionError as error:
            self._publish_handle_diagnostics(handle)
            delivery = error.delivery
            if delivery is not None and delivery.attempt != handle.attempt:
                msg = "Runner returned a failed delivery for another assignment attempt"
                raise ValueError(msg) from error
            if delivery is not None:
                record_replay_configuration(
                    delivery.delivery_id,
                    self._sensitive_runtime_env,
                    delta_root=committer.delta_root,
                    fs=committer.fs,
                )
            failure = StepUnitFailure(
                error=self._diagnostic(error),
                failed_delivery=delivery,
            )
            self._observed_failures[index] = handle, failure
            self._unit_statuses[index] = "failed"
            if self.progress:
                self.progress.failure(failure.error, index, delivery)
            failures[index] = failure
            if self.failure_policy == FailurePolicy.FAIL_FAST:
                self._stop.set()
            return None, None
        except Exception:
            self._publish_handle_diagnostics(handle)
            raise

        if receipt.delivery.attempt != handle.attempt:
            msg = "Runner returned a delivery for another assignment attempt"
            raise ValueError(msg)
        validate_staged_delivery_location(
            receipt,
            self.dispatch.staging_root,
            pipeline_run_id=self.tracker._pipeline_run_id,
        )
        self._publish_handle_diagnostics(handle)
        marker = load_done_marker(receipt.done_uri)
        if (
            marker.unit_id != receipt.delivery.delivery_id
            or marker.step_run_id != self.record.step_run_id
            or marker.unit_index != index
            or marker.pipeline_run_id != self.tracker._pipeline_run_id
        ):
            msg = "Staged done.json ownership differs from returned delivery"
            raise ValueError(msg)
        record_replay_configuration(
            marker.unit_id,
            self._sensitive_runtime_env,
            delta_root=committer.delta_root,
            fs=committer.fs,
        )
        staged_bytes = sum(t.size_bytes for t in marker.tables) + sum(
            c.size_bytes for c in marker.carriers
        )
        commit = StagedUnitCommit(
            done_uri=receipt.done_uri,
            marker=marker,
            input_dir=self._input_dirs.get(handle.attempt),
        )
        return None, (receipt, commit, staged_bytes)

    def _record_worker_exit(
        self,
        handle: AssignmentHandle,
        error: WorkerExitError,
        running: _RunningPack,
        failures: dict[int, StepUnitFailure],
    ) -> None:
        """Fail the unit the worker was running; keep a unit it never began."""
        attempt = handle.attempt
        index = attempt.assignment.unit_index
        running.exit_cause = self._diagnostic(error)
        if self.failure_policy == FailurePolicy.FAIL_FAST:
            self._stop.set()
        with self._unit_decisions[attempt]:
            if attempt in self._cancelled_units:
                failure = _UNIT_CANCELLED
                self._unit_statuses[index] = "cancelled"
            elif error.started:
                running.exit_failed_unit = True
                failure = f"Unit {index}: {running.exit_cause}"
                self._unit_statuses[index] = "cancelled"
                if self.progress:
                    self.progress.failure(failure, index)
            else:
                running.unstarted.append(running.units[attempt])
                return
            self._publish_handle_diagnostics(handle)
            failures[index] = StepUnitFailure(error=failure)

    @property
    def handles(self) -> tuple[AssignmentHandle, ...]:
        """Keep transport owners reachable after partial startup or unknown closure."""
        with self.lock:
            return tuple(self._handles)

    def dispatched_attempts(self) -> tuple[AssignmentAttempt, ...]:
        with self.lock:
            return tuple(self._unit_decisions)

    def ownership_state(self) -> OwnershipState:
        """Keep unresolved owners visible independently of the completed step future."""
        with self.lock:
            if self._closure_unknown:
                return OwnershipState.UNKNOWN
            if self._launching or self.future is None or not self.future.done():
                return OwnershipState.PENDING
        return self._pack_ownership((*self.handles, *self.worker_owners))

    @property
    def worker_owners(self) -> tuple[WorkerOwner, ...]:
        """Retain transport authority even when startup returned no unit handle."""
        with self.lock:
            return tuple(self._worker_owners)

    def cancel(self) -> CancellationAcknowledgement:
        """Request provider cleanup without retrying."""
        with self.lock:
            if self.future is None:
                msg = "Submit the step before requesting cancellation"
                raise RuntimeError(msg)
            if self.future.done():
                if self.ownership_state() != OwnershipState.CLOSED:
                    self._request_worker_closure(time.monotonic() + CLEANUP_SECONDS)
                    return CancellationAcknowledgement(
                        CancellationStatus.UNKNOWN,
                        "Step result is complete but worker cleanup is unresolved",
                    )
                return CancellationAcknowledgement(
                    CancellationStatus.REJECTED, "Step execution already completed"
                )
            self._user_cancelled = True
            self._stop.set()
            self._cancel_deadline = self._cancel_deadline or (
                time.monotonic() + CLEANUP_SECONDS
            )
        try:
            return self._request_cancellation(self._cancel_deadline)
        finally:
            self._cancel_answered.set()

    def _request_cancellation(self, deadline: float) -> CancellationAcknowledgement:
        state = self._record_cancellation(CancellationStatus.REQUESTED)
        if state.status in TERMINAL_STEP_STATUSES:
            if state.cancellation_status == CancellationStatus.UNKNOWN or (
                self._pack_ownership((*self.handles, *self.worker_owners))
                != OwnershipState.CLOSED
            ):
                self._request_worker_closure(deadline)
                return CancellationAcknowledgement(
                    CancellationStatus.UNKNOWN,
                    "Terminal step still retains unresolved worker cleanup",
                )
            return CancellationAcknowledgement(
                CancellationStatus.REJECTED,
                "Step has already selected its terminal result",
            )
        outcome = self._cancel_live()
        if time.monotonic() >= deadline:
            self._closure_unknown = True
            return CancellationAcknowledgement(
                CancellationStatus.UNKNOWN,
                "Controller work has not settled before the cleanup deadline",
            )
        return outcome

    def cancel_unit(self, attempt: AssignmentAttempt) -> CancellationAcknowledgement:
        """Fence one dispatched attempt and ask only its newest worker to stop it."""
        with self.lock:
            decision = self._unit_decisions.get(attempt)
        if decision is None:
            return CancellationAcknowledgement(
                CancellationStatus.REJECTED, "Unit was not dispatched by this step"
            )
        while not decision.acquire(timeout=0.05):
            if self._is_decided(attempt):
                return _UNIT_DECIDED
        try:
            prior = self._cancelled_units.get(attempt)
            if prior and prior.status in {
                CancellationStatus.UNKNOWN,
                CancellationStatus.CONFIRMED,
            }:
                return prior
            if self._is_decided(attempt):
                if (
                    prior is not None
                    and self._unit_statuses.get(attempt.assignment.unit_index)
                    == "cancelled"
                ):
                    confirmed = CancellationAcknowledgement(
                        CancellationStatus.CONFIRMED,
                        "Unit cancellation settled",
                    )
                    self._cancelled_units[attempt] = confirmed
                    return confirmed
                return _UNIT_DECIDED
            handle = next(
                item for item in reversed(self.handles) if item.attempt == attempt
            )
            try:
                outcome = handle.cancel()
            except Exception:
                outcome = CancellationAcknowledgement(
                    CancellationStatus.UNKNOWN,
                    "Runner did not acknowledge unit cancellation",
                )
            if outcome.status == CancellationStatus.REJECTED:
                ownership = handle.ownership_state()
                if handle.done() and ownership == OwnershipState.CLOSED:
                    outcome = CancellationAcknowledgement(
                        CancellationStatus.CONFIRMED,
                        "Unit closed before result acceptance",
                    )
                elif handle.done() and ownership == OwnershipState.PENDING:
                    outcome = CancellationAcknowledgement(
                        CancellationStatus.REQUESTED,
                        "Unit was fenced; its worker is still closing",
                    )
                else:
                    outcome = CancellationAcknowledgement(
                        CancellationStatus.UNKNOWN,
                        "Unit was fenced but closure is unconfirmed",
                    )
            self._cancelled_units[attempt] = outcome
            if outcome.status == CancellationStatus.UNKNOWN:
                self._closure_unknown = True
            return outcome
        finally:
            decision.release()

    def _is_decided(self, attempt: AssignmentAttempt) -> bool:
        with self.lock:
            return attempt.assignment.unit_index in self._settled_indices

    def _cancel_live(self) -> CancellationAcknowledgement:
        with self.lock:
            handles = tuple(self._handles)
            self._cancel_deadline = self._cancel_deadline or (
                time.monotonic() + CLEANUP_SECONDS
            )
        outcomes = []
        for handle in handles:
            try:
                outcomes.append(handle.cancel())
            except Exception:
                self._closure_unknown = True
        if any(item.status == CancellationStatus.UNKNOWN for item in outcomes):
            self._closure_unknown = True
        self._request_worker_closure(self._cancel_deadline)
        expired = time.monotonic() >= self._cancel_deadline
        if self._closure_unknown or (expired and not self._handles_settled()):
            self._closure_unknown = True
            return CancellationAcknowledgement(
                CancellationStatus.UNKNOWN, "Assignment cleanup could not be confirmed"
            )
        return CancellationAcknowledgement(
            CancellationStatus.REQUESTED, "Waiting for execution and provider cleanup"
        )

    def _request_worker_closure(self, deadline: float) -> None:
        for owner in self.worker_owners:
            try:
                owner.request_close(deadline)
            except Exception:
                self._closure_unknown = True

    def _settle_cancellation(self) -> None:
        if self._closure_unknown:
            self._record_cancellation(CancellationStatus.REQUESTED)
            self._record_cancellation(CancellationStatus.UNKNOWN)
        elif self._user_cancelled:
            self._record_cancellation(CancellationStatus.REQUESTED)
            self._record_cancellation(CancellationStatus.CONFIRMED)

    def _finish_error(self, error: Exception, started: float) -> StepResult:
        diagnostic = self._diagnostic(error)
        if self.progress and not self._user_cancelled:
            self.progress.failure(diagnostic, step_error=True)
        if not self._user_cancelled:
            self._record_infrastructure_error(diagnostic, suppress_errors=True)
        self._stop.set()
        while True:
            outcome = self._cancel_live()
            if outcome.status == CancellationStatus.UNKNOWN or self._handles_settled():
                break
            time.sleep(0.02)
        failures = self._terminal_failures(
            {
                attempt.assignment.unit_index: StepUnitFailure(error=diagnostic)
                for attempt in self._attempts
                if attempt.assignment.unit_index not in self._settled_indices
            }
        )
        self._persist_unsettled_failures(failures, self._plan)
        self._settle_cancellation()
        state = self.tracker.current_state(self.record.step_run_id)
        if state.status in TERMINAL_STEP_STATUSES:
            return state.to_step_result()
        if state.status == StepStatus.PENDING:
            return (
                self._cancel_unadmitted()
                if self._user_cancelled
                else self.fail_before_admission(error)
            )
        assert self._plan is not None
        self._last_infrastructure_error = None if self._user_cancelled else diagnostic
        self._last_failed_deliveries = {
            idx: failure.failed_delivery
            for idx, failure in failures.items()
            if failure.failed_delivery is not None
        }
        return self.results.publish_step_result(
            state.step_run_id,
            recipe=self._plan.recipe,
            failures=failures,
            duration_seconds=time.monotonic() - started,
            failure_policy=self.failure_policy,
            infrastructure_error=self._last_infrastructure_error,
            extra_metadata=self._reuse_metadata(),
        )

    def _record_infrastructure_error(
        self, error: str, *, suppress_errors: bool = False
    ) -> None:
        if not self._step_started or self._infrastructure_error_recorded:
            return
        committer = self.tracker.committer
        try:
            with committer._lock:
                publish_step_infrastructure_error(
                    self.record.step_run_id,
                    error,
                    delta_root=committer.delta_root,
                    fs=committer.fs,
                )
            self._infrastructure_error_recorded = True
        except Exception:
            if not suppress_errors:
                raise
            with suppress(Exception):
                _LOGGER.warning(
                    "Could not record step infrastructure error for %s",
                    self.record.step_run_id,
                    exc_info=True,
                )

    def _terminal_failures(
        self, failures: dict[int, StepUnitFailure]
    ) -> dict[int, StepUnitFailure]:
        selected = dict(failures)
        for index, (handle, failure) in self._observed_failures.items():
            try:
                owner = handle.worker_owner
                owners = (handle,) if owner is None else (handle, owner)
                closed = self._pack_ownership(owners) == OwnershipState.CLOSED
            except Exception:
                closed = False
            if not closed:
                self._closure_unknown = True
            selected[index] = (
                failure if closed else StepUnitFailure(error=failure.error)
            )
        return selected

    def _handles_settled(self) -> bool:
        with self.lock:
            if self._launching:
                return False
            handles = tuple(self._handles)
            owners = tuple(self._worker_owners)
        try:
            ownership = self._pack_ownership((*handles, *owners))
            if ownership == OwnershipState.UNKNOWN:
                self._closure_unknown = True
            return all(handle.done() for handle in handles) and (
                ownership == OwnershipState.CLOSED
            )
        except Exception:
            self._closure_unknown = True
            return False

    def _record_cancellation(self, status: CancellationStatus) -> StepState:
        with self.tracker.committer._steps_lock, self.tracker._lock:
            state = self.tracker.current_state(self.record.step_run_id)
            if (
                status == CancellationStatus.REQUESTED
                and state.cancellation_status is not None
            ):
                status = state.cancellation_status
            current = self.results.record_cancellation(
                self.record.step_run_id,
                CancellationAcknowledgement(status),
            )
        if self.progress:
            self.progress.cancelling = (
                current.cancellation_status == CancellationStatus.REQUESTED
            )
        return current

    def check_cancelled(self) -> None:
        if self._stop.is_set():
            raise CancelledError()

    def _cancel_unadmitted(self) -> StepResult:
        self._cancel_live()
        self._settle_cancellation()
        state = self.tracker.current_state(self.record.step_run_id)
        if self._closure_unknown and state.status == StepStatus.PENDING:
            state = self.tracker.transition(
                state.step_run_id, state.status, StepStatus.RUNNING
            )
        result = StepResult(
            step_run_id=state.step_run_id,
            step_number=state.step_number,
            step_name=state.step_name,
            status=StepStatus.FAILED if self._closure_unknown else StepStatus.CANCELLED,
            cancellation_status=CancellationStatus.UNKNOWN
            if self._closure_unknown
            else CancellationStatus.CONFIRMED,
            error="Controller cleanup could not be confirmed"
            if self._closure_unknown
            else "Step cancelled before its units were admitted",
        )
        return self.tracker.transition(
            state.step_run_id, state.status, result.status, result=result
        ).to_step_result()

    def fail_before_admission(self, error: Exception) -> StepResult:
        if self._user_cancelled:
            return self._cancel_unadmitted()
        if self.progress:
            self.progress.failure(self._diagnostic(error), step_error=True)
        state = self.tracker.current_state(self.record.step_run_id)
        if state.status in TERMINAL_STEP_STATUSES:
            return state.to_step_result()
        if state.status == StepStatus.PENDING:
            state = self.tracker.transition(
                state.step_run_id, state.status, StepStatus.RUNNING
            )
        result = StepResult(
            step_run_id=state.step_run_id,
            step_number=state.step_number,
            step_name=state.step_name,
            status=StepStatus.FAILED,
            cancellation_status=state.cancellation_status,
            error=self._diagnostic(error),
        )
        return self.tracker.transition(
            state.step_run_id, state.status, result.status, result=result
        ).to_step_result()

    def _diagnostic(self, error: Exception) -> str:
        message = str(error) or type(error).__name__
        if isinstance(error, AssignmentExecutionError):
            call = "/".join(error.call_path) or "<root>"
            phase = f" [{error.phase}]" if error.phase is not None else ""
            message = f"Call {call}{phase}: {message}"
        return redact_values(
            self.recorder.sanitize(message), self._sensitive_runtime_values
        )


def _validate_partition_owners(
    prepared: Sequence[UnitInputs], record: StepStartRecord
) -> None:
    if any(
        unit.assignment.step_run_id != record.step_run_id
        or unit.assignment.unit_index != index
        for index, unit in enumerate(prepared)
    ):
        msg = "Input resolver changed the pending step's ordered assignment owners"
        raise ValueError(msg)
