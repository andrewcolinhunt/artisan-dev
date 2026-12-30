"""Persist step lifecycle transitions directly to orchestration/steps."""

from __future__ import annotations

import json
import threading
from datetime import UTC, datetime
from typing import Any, cast

from artisan.errors import PersistenceIntegrityError
from artisan.schemas.composites.plan import ExecutionRecipe
from artisan.schemas.orchestration.step_lifecycle import (
    TERMINAL_STEP_STATUSES,
    CancellationAcknowledgement,
    CancellationStatus,
    StepStatus,
    validate_cancellation_transition,
    validate_step_transition,
)
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage.core.step_history import (
    StepAttemptHistory,
    current_step_state,
    decode_step_state,
    find_step_attempt,
    read_step_attempt,
    read_step_history,
    select_current_steps,
    validate_nonterminal_row,
)
from artisan.storage.core.store_format import assert_retained_store
from artisan.storage.io.retained_commit import RetainedCommitter


class RetainedStepTracker:
    """Append step lifecycle rows to orchestration/steps under the controller lock."""

    def __init__(self, committer: RetainedCommitter, pipeline_run_id: str) -> None:
        self.committer = committer
        self._delta_root = committer.delta_root
        self._fs = committer.fs
        self._pipeline_run_id = pipeline_run_id
        self._lock = threading.RLock()
        assert_retained_store(self._delta_root, self._fs)

    def current_state(self, step_run_id: str) -> StepState:
        """Read the latest state for one step attempt."""
        return current_step_state(self.committer, step_run_id)

    def load_current_states(
        self, pipeline_run_id: str | None = None
    ) -> list[StepState]:
        """Load the latest attempt at every logical step position."""
        _, attempts = read_step_history(self.committer)
        return select_current_steps(attempts, pipeline_run_id)

    def create_attempt(self, record: StepStartRecord) -> StepState:
        """Persist sequence zero as PENDING idempotently."""
        self.committer.create_type_tables()
        with self.committer._steps_lock, self._lock:
            existing = find_step_attempt(self.committer, record.step_run_id)
            if existing is not None:
                current = existing.state
                if self._record_matches(current, record):
                    return current
                msg = f"Conflicting create_attempt retry for {record.step_run_id}"
                raise PersistenceIntegrityError(msg)
            row = self._base_row(record, StepStatus.PENDING, state_sequence=0)
            state = decode_step_state(row)
            self.committer.append_step_row(row)
            return state

    def start_running(
        self,
        step_run_id: str,
        *,
        recipe: ExecutionRecipe,
        software_digest: str | None,
        total_units: int,
        step_spec_id: str | None = None,
    ) -> StepState:
        """Transition PENDING -> RUNNING recording recipe_json, software_digest, and total_units."""
        with self.committer._steps_lock, self._lock:
            history = read_step_attempt(self.committer, step_run_id)
            current = history.state
            if current.status != StepStatus.PENDING:
                msg = (
                    f"Cannot start step {step_run_id}: expected pending, "
                    f"found {current.status.value}"
                )
                raise PersistenceIntegrityError(msg)
            row = self._state_to_row(current)
            row.update(
                status=StepStatus.RUNNING.value,
                state_sequence=self._next_sequence(history),
                recipe_json=recipe.model_dump_json(),
                software_digest=software_digest,
                total_units=total_units,
                timestamp=datetime.now(UTC),
            )
            if step_spec_id is not None:
                row["step_spec_id"] = step_spec_id
            validate_nonterminal_row(row)
            state = decode_step_state(row)
            self.committer.append_step_row(row)
            return state

    def transition(
        self,
        step_run_id: str,
        expected: StepStatus,
        target: StepStatus,
        *,
        step_spec_id: str | None = None,
        result: StepResult | None = None,
        reused_count: int | None = None,
        error: str | None = None,
        metadata: dict[str, Any] | None = None,
        compact: bool = True,
    ) -> StepState:
        """Validate and append one lifecycle transition."""
        with self.committer._steps_lock, self._lock:
            history = read_step_attempt(self.committer, step_run_id)
            current = history.state
            if current.status in TERMINAL_STEP_STATUSES:
                if current.status == target:
                    return current
                msg = f"Step attempt {step_run_id} is already {current.status.value}"
                raise PersistenceIntegrityError(msg)
            if current.status != expected:
                msg = (
                    f"Stale step transition for {step_run_id}: expected "
                    f"{expected.value}, found {current.status.value}"
                )
                raise PersistenceIntegrityError(msg)
            try:
                validate_step_transition(current.status, target)
            except ValueError as exc:
                raise PersistenceIntegrityError(str(exc)) from exc
            row = self._state_to_row(current)
            row.update(
                status=target.value,
                state_sequence=self._next_sequence(history),
                timestamp=datetime.now(UTC),
            )
            if step_spec_id is not None:
                row["step_spec_id"] = step_spec_id
            if target == StepStatus.RUNNING:
                if metadata is not None:
                    row["metadata"] = json.dumps(metadata)
                validate_nonterminal_row(row)
                self.committer.append_step_row(row)
            else:
                self._apply_terminal_result(
                    row,
                    target,
                    result,
                    reused_count=reused_count,
                    error=error,
                    metadata=metadata,
                )
                self.committer.append_step_row(row)
            state = decode_step_state(row)
        if compact and target != StepStatus.RUNNING:
            self.committer.maybe_compact_framework_tables()
        return state

    def publish_terminal(
        self,
        step_run_id: str,
        *,
        result: StepResult,
        reused_count: int = 0,
        error: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> StepState:
        """Append the terminal step row from RUNNING (or PENDING if empty/skipped)."""
        with self.committer._lock, self.committer._steps_lock, self._lock:
            history = read_step_attempt(self.committer, step_run_id)
            state = self.transition(
                step_run_id,
                history.state.status,
                result.status,
                result=result,
                reused_count=reused_count,
                error=error if error is not None else result.error,
                metadata=metadata if metadata is not None else result.metadata,
                compact=False,
            )
        self.committer.maybe_compact_framework_tables()
        return state

    def skip_pending(
        self, step_run_id: str, *, skip_reason: str = "empty_inputs"
    ) -> StepResult:
        """Transition a PENDING step to SKIPPED with an explicit reason."""
        from concurrent.futures import CancelledError

        with self.committer._steps_lock, self._lock:
            history = read_step_attempt(self.committer, step_run_id)
            current = history.state
            if current.cancellation_status not in (None, CancellationStatus.REJECTED):
                raise CancelledError()
            meta = {**current.metadata, "skip_reason": skip_reason}
            result = StepResult(
                step_name=current.step_name,
                step_number=current.step_number,
                status=StepStatus.SKIPPED,
                step_run_id=step_run_id,
                output_roles=frozenset(),
                output_types={},
                metadata=meta,
            )
            state = self.transition(
                step_run_id,
                StepStatus.PENDING,
                StepStatus.SKIPPED,
                result=result,
                metadata=meta,
                compact=False,
            )
        self.committer.maybe_compact_framework_tables()
        return state.to_step_result()

    def record_cancellation(
        self,
        step_run_id: str,
        acknowledgement: CancellationAcknowledgement,
    ) -> StepState:
        """Record a cancellation status transition on an active attempt."""
        with self.committer._steps_lock, self._lock:
            history = read_step_attempt(self.committer, step_run_id)
            current = history.state
            if current.cancellation_status == acknowledgement.status:
                return current
            if current.status in TERMINAL_STEP_STATUSES:
                return current
            try:
                validate_cancellation_transition(
                    current.cancellation_status, acknowledgement.status
                )
            except ValueError as exc:
                raise PersistenceIntegrityError(str(exc)) from exc
            row = self._state_to_row(current)
            row.update(
                cancellation_status=acknowledgement.status.value,
                state_sequence=self._next_sequence(history),
                timestamp=datetime.now(UTC),
            )
            self.committer.append_step_row(row)
            return decode_step_state(row)

    def _base_row(
        self, record: StepStartRecord, status: StepStatus, *, state_sequence: int
    ) -> dict[str, Any]:
        return {
            "step_run_id": record.step_run_id,
            "step_spec_id": record.step_spec_id,
            "pipeline_run_id": self._pipeline_run_id,
            "replay_of_execution_run_id": record.replay_of_execution_run_id,
            "step_number": record.step_number,
            "step_name": record.step_name,
            "state_sequence": state_sequence,
            "status": status.value,
            "disposition": None,
            "cancellation_status": None,
            "operation_class": record.operation_class,
            "recipe_json": None,
            "software_digest": None,
            "params_json": record.params_json,
            "input_refs_json": record.input_refs_json,
            "compute_backend": record.compute_backend,
            "compute_options_json": record.compute_options_json,
            "output_roles_json": record.output_roles_json,
            "output_types_json": record.output_types_json,
            "total_units": None,
            "total_count": None,
            "succeeded_count": None,
            "reused_count": None,
            "failed_count": None,
            "duration_seconds": None,
            "error": None,
            "timestamp": datetime.now(UTC),
            "metadata": json.dumps({}),
        }

    def _state_to_row(self, state: StepState) -> dict[str, Any]:
        return {
            "step_run_id": state.step_run_id,
            "step_spec_id": state.step_spec_id,
            "pipeline_run_id": state.pipeline_run_id,
            "replay_of_execution_run_id": state.replay_of_execution_run_id,
            "step_number": state.step_number,
            "step_name": state.step_name,
            "state_sequence": state.state_sequence,
            "status": state.status.value,
            "disposition": (
                None if state.disposition is None else state.disposition.value
            ),
            "cancellation_status": (
                None
                if state.cancellation_status is None
                else state.cancellation_status.value
            ),
            "operation_class": state.operation_class,
            "recipe_json": state.recipe_json,
            "software_digest": state.software_digest,
            "params_json": state.params_json,
            "input_refs_json": state.input_refs_json,
            "compute_backend": state.compute_backend,
            "compute_options_json": state.compute_options_json,
            "output_roles_json": json.dumps(sorted(state.output_roles)),
            "output_types_json": json.dumps(state.output_types, sort_keys=True),
            "total_units": state.total_units,
            "total_count": state.total_count,
            "succeeded_count": state.succeeded_count,
            "reused_count": state.reused_count,
            "failed_count": state.failed_count,
            "duration_seconds": state.duration_seconds,
            "error": state.error,
            "timestamp": state.timestamp,
            "metadata": json.dumps(state.metadata),
        }

    def _apply_terminal_result(
        self,
        row: dict[str, Any],
        target: StepStatus,
        result: StepResult | None,
        *,
        reused_count: int | None,
        error: str | None,
        metadata: dict[str, Any] | None,
    ) -> None:
        if result is not None:
            row["disposition"] = (
                None if result.disposition is None else result.disposition.value
            )
            if result.cancellation_status is not None:
                row["cancellation_status"] = result.cancellation_status.value
            row["total_count"] = result.total_count
            row["succeeded_count"] = result.succeeded_count
            row["reused_count"] = reused_count
            row["failed_count"] = result.failed_count
            row["duration_seconds"] = result.duration_seconds
            if target in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}:
                row["output_roles_json"] = json.dumps(sorted(result.output_roles))
                row["output_types_json"] = json.dumps(
                    result.output_types, sort_keys=True
                )
            row["error"] = error if error is not None else result.error
            merged_meta = dict(result.metadata)
            if metadata:
                merged_meta.update(metadata)
            row["metadata"] = json.dumps(merged_meta)
        else:
            row["total_count"] = 0
            row["succeeded_count"] = 0
            row["reused_count"] = reused_count or 0
            row["failed_count"] = 0
            row["error"] = error
            if metadata is not None:
                row["metadata"] = json.dumps(metadata)
        if target == StepStatus.CANCELLED and row["cancellation_status"] is None:
            row["cancellation_status"] = CancellationStatus.CONFIRMED.value

    def _next_sequence(self, history: StepAttemptHistory) -> int:
        return int(cast(int, history.rows["state_sequence"].max())) + 1

    def _record_matches(self, current: StepState, record: StepStartRecord) -> bool:
        return (
            current.step_run_id == record.step_run_id
            and current.step_number == record.step_number
            and current.step_name == record.step_name
            and current.operation_class == record.operation_class
        )
