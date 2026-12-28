"""Persist step transitions and finite assignment admissions."""

from __future__ import annotations

import json
import threading
from concurrent.futures import CancelledError
from datetime import UTC, datetime
from typing import Any, cast

import polars as pl

from artisan.errors import PersistenceIntegrityError, StoreIntegrityError
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.step_admission import ADMISSION_DIGEST, StepAdmission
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
    dynamic_output_roles,
    find_step_attempt,
    read_step_attempt,
    read_step_history,
    select_current_steps,
    validate_nonterminal_row,
    validate_step_history,
)
from artisan.storage.core.store_format import assert_retained_store
from artisan.storage.core.table_schemas import STEPS_SCHEMA, get_natural_key
from artisan.storage.io.admission import read_admission_record
from artisan.storage.io.delta_files import DeltaSnapshot, append_table_files
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.step_admission import (
    publish_step_admission,
    read_step_admission,
)
from artisan.storage.io.step_result_plan import read_step_result_plan


class RetainedStepTracker:
    """Guard lifecycle mutations with the committer lock before the tracker lock."""

    def __init__(self, committer: RetainedCommitter, pipeline_run_id: str) -> None:
        self.committer = committer
        self._delta_root = committer.delta_root
        self._fs = committer.fs
        self._pipeline_run_id = pipeline_run_id
        self._lock = threading.RLock()
        assert_retained_store(self._delta_root, self._fs)

    def current_state(self, step_run_id: str) -> StepState:
        """Read the exact attempt used by a step controller or future."""
        return current_step_state(self.committer, step_run_id)

    def load_current_states(
        self, pipeline_run_id: str | None = None
    ) -> list[StepState]:
        """Load the latest authoritative attempt at every logical position."""
        with self.committer._read_snapshot() as read:
            _, attempts = read_step_history(read)
        return select_current_steps(attempts, pipeline_run_id)

    def create_attempt(self, record: StepStartRecord) -> StepState:
        """Persist sequence zero as pending, idempotently.

        An artifact type can be registered after the store was opened, for example
        by importing the submitted operation, so admission also creates its table.
        """
        with self.committer._lock, self._lock:
            self.committer.create_type_tables()
            with self.committer._read_snapshot() as read:
                existing = find_step_attempt(read, record.step_run_id)
                steps = read.snapshot(TablePath.STEPS.value)
            if existing is not None:
                current = existing.state
                if self._record_matches(current, record):
                    return current
                msg = f"Conflicting create_attempt retry for {record.step_run_id}"
                raise PersistenceIntegrityError(msg)
            row = self._base_row(record, StepStatus.PENDING, state_sequence=0)
            validate_step_history([row])
            state = decode_step_state(row)
            self._write_row(row, steps)
            return state

    def transition(
        self,
        step_run_id: str,
        expected: StepStatus,
        target: StepStatus,
        *,
        step_spec_id: str | None = None,
        result: StepResult | None = None,
        error: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> StepState:
        """Validate and append one lifecycle transition.

        Identical terminal retries return the durable state. A stale writer,
        changed retry payload, or transition from a terminal state fails closed.
        """
        with self.committer._lock, self._lock:
            if target in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}:
                msg = f"{target.value} must be persisted by a logical commit"
                raise PersistenceIntegrityError(msg)
            with self.committer._read_snapshot() as read:
                history = read_step_attempt(read, step_run_id)
                steps = read.snapshot(TablePath.STEPS.value)
            row, current = self._prepare_transition_row(
                step_run_id,
                expected,
                target,
                step_spec_id=step_spec_id,
                result=result,
                error=error,
                metadata=metadata,
                history=history,
            )
            if row is None:
                return current
            state = decode_step_state(row)
            self._write_row(row, steps)
            return state

    def prepare_terminal_candidate(
        self,
        step_run_id: str,
        expected: StepStatus,
        target: StepStatus,
        *,
        step_spec_id: str | None = None,
        result: StepResult,
        error: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> pl.DataFrame:
        """Build but do not persist a terminal snapshot for a commit plan."""
        with self.committer._lock, self._lock:
            with self.committer._read_snapshot() as read:
                history = read_step_attempt(read, step_run_id)
            return self._terminal_candidate(
                step_run_id,
                expected,
                target,
                step_spec_id=step_spec_id,
                result=result,
                error=error,
                metadata=metadata,
                history=history,
            )

    def _terminal_candidate(
        self,
        step_run_id: str,
        expected: StepStatus,
        target: StepStatus,
        *,
        step_spec_id: str | None,
        result: StepResult,
        error: str | None = None,
        metadata: dict[str, Any] | None = None,
        history: StepAttemptHistory,
    ) -> pl.DataFrame:
        """Validate a candidate against its captured attempt history."""
        if target not in {
            StepStatus.SUCCEEDED,
            StepStatus.PARTIAL,
            StepStatus.FAILED,
            StepStatus.CANCELLED,
        }:
            msg = f"{target.value} is not a commit-controlled terminal status"
            raise PersistenceIntegrityError(msg)
        row, current = self._prepare_transition_row(
            step_run_id,
            expected,
            target,
            step_spec_id=step_spec_id,
            result=result,
            error=error,
            metadata=metadata,
            history=history,
        )
        candidate = self._state_to_row(current) if row is None else row
        return pl.DataFrame([candidate], schema=STEPS_SCHEMA)

    def _prepare_transition_row(
        self,
        step_run_id: str,
        expected: StepStatus,
        target: StepStatus,
        *,
        step_spec_id: str | None,
        result: StepResult | None,
        error: str | None,
        metadata: dict[str, Any] | None,
        history: StepAttemptHistory,
    ) -> tuple[dict[str, Any] | None, StepState]:
        """Validate a transition and return its unpersisted ownerless row."""
        current = history.state
        if current.step_run_id != step_run_id:
            msg = "Transition evidence belongs to another step attempt"
            raise PersistenceIntegrityError(msg)
        if current.status in TERMINAL_STEP_STATUSES:
            if current.status == target and self._terminal_retry_matches(
                current,
                result,
                error,
                step_spec_id,
                metadata,
            ):
                return None, current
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
            state_sequence=self._next_physical_sequence(history.rows),
            timestamp=datetime.now(UTC),
        )
        if step_spec_id is not None:
            row["step_spec_id"] = step_spec_id
        if target == StepStatus.RUNNING:
            if metadata is not None:
                row["metadata"] = json.dumps(metadata)
            validate_nonterminal_row(row)
        else:
            self._apply_terminal_result(row, target, result, error, metadata)
        return row, current

    def record_cancellation(
        self,
        step_run_id: str,
        expected: StepStatus,
        outcome: CancellationAcknowledgement,
    ) -> StepState:
        """Reject acknowledgements that would invalidate a frozen terminal result."""
        with self.committer._lock, self._lock:
            with self.committer._read_snapshot() as read:
                history = read_step_attempt(read, step_run_id)
                steps = read.snapshot(TablePath.STEPS.value)
            current = history.state
            if current.status not in TERMINAL_STEP_STATUSES and (
                read_step_result_plan(self._delta_root, step_run_id, self._fs)
                is not None
            ):
                msg = (
                    "Recover the frozen terminal result before requesting cancellation"
                )
                raise PersistenceIntegrityError(msg)
            if current.status in TERMINAL_STEP_STATUSES:
                return current
            if current.status != expected:
                msg = (
                    f"Stale cancellation update for {step_run_id}: expected "
                    f"{expected.value}, found {current.status.value}"
                )
                raise PersistenceIntegrityError(msg)
            if current.cancellation_status == outcome.status:
                return current
            try:
                validate_cancellation_transition(
                    current.cancellation_status,
                    outcome.status,
                )
            except ValueError as exc:
                raise PersistenceIntegrityError(str(exc)) from exc
            row = self._state_to_row(current)
            row.update(
                state_sequence=self._next_physical_sequence(history.rows),
                cancellation_status=outcome.status.value,
                timestamp=datetime.now(UTC),
            )
            if outcome.status != CancellationStatus.REQUESTED and outcome.message:
                row["error"] = outcome.message
            state = decode_step_state(row)
            self._write_row(row, steps)
            return state

    def skip_pending(
        self, step_run_id: str, *, skip_reason: str = "empty_inputs"
    ) -> StepResult:
        """Persist a skip before admission or provider resolution."""
        with self.committer._lock, self._lock:
            state = self.current_state(step_run_id)
            if state.cancellation_status not in (None, CancellationStatus.REJECTED):
                raise CancelledError()
            result = StepResult(
                step_run_id=step_run_id,
                step_number=state.step_number,
                step_name=state.step_name,
                status=StepStatus.SKIPPED,
                metadata={"skip_reason": skip_reason},
            )
            return self.transition(
                step_run_id, StepStatus.PENDING, StepStatus.SKIPPED, result=result
            ).to_step_result()

    def admit(self, admission: StepAdmission) -> StepState:
        """Bind complete unit membership before either cache lookup or dispatch."""
        admission = StepAdmission.model_validate(admission)
        with self.committer._lock, self._lock:
            state = self.current_state(admission.step_run_id)
            _validate_identity(state, admission)
            if state.status in {StepStatus.RUNNING, StepStatus.SKIPPED}:
                if read_step_admission_for(self.committer, state) == admission:
                    return state
                msg = "Step admission changed after dispatch became eligible"
                raise StoreIntegrityError(msg)
            if state.status != StepStatus.PENDING:
                msg = "Only a pending step can admit assignments"
                raise StoreIntegrityError(msg)
            self._validate_assignments(admission)
            digest = publish_step_admission(
                admission, delta_root=self._delta_root, fs=self._fs
            )
            metadata = {ADMISSION_DIGEST: digest}
            if not admission.assignments:
                metadata["skip_reason"] = "no_outer_work"
                return self.transition(
                    admission.step_run_id,
                    StepStatus.PENDING,
                    StepStatus.SKIPPED,
                    result=StepResult(
                        step_name=state.step_name,
                        step_number=state.step_number,
                        step_run_id=state.step_run_id,
                        status=StepStatus.SKIPPED,
                        metadata=metadata,
                    ),
                )
            return self.transition(
                admission.step_run_id,
                StepStatus.PENDING,
                StepStatus.RUNNING,
                metadata=metadata,
            )

    def read_admission(self, step_run_id: str) -> StepAdmission:
        """Read membership against the recorded lifecycle digest, never a listing."""
        return read_step_admission_for(self.committer, self.current_state(step_run_id))

    def _validate_assignments(self, admission: StepAdmission) -> None:
        for reference in admission.assignments:
            state = self.committer.journal.state(reference.attempt.assignment)
            if (
                state is None
                or (state.attempt, state.admission_digest)
                != (
                    reference.attempt,
                    reference.record_digest,
                )
                or state.cancelled
                or state.winner is not None
                or state.reuse is not None
            ):
                msg = "Step requires exact active unclaimed unit admissions"
                raise StoreIntegrityError(msg)
            record = read_admission_record(
                reference, delta_root=self._delta_root, fs=self._fs
            )
            if record.step_number != admission.step_number:
                msg = "Assignment admission has another outer step number"
                raise StoreIntegrityError(msg)

    @staticmethod
    def _next_physical_sequence(rows: pl.DataFrame) -> int:
        """Return the sequence after every direct or staged physical row."""
        return cast(int, rows["state_sequence"].max()) + 1

    def _base_row(
        self,
        record: StepStartRecord,
        status: StepStatus,
        *,
        state_sequence: int,
    ) -> dict[str, Any]:
        """Build the common physical snapshot shape."""
        return {
            "step_run_id": record.step_run_id,
            "replay_of_execution_run_id": record.replay_of_execution_run_id,
            "step_spec_id": record.step_spec_id,
            "pipeline_run_id": self._pipeline_run_id,
            "step_number": record.step_number,
            "step_name": record.step_name,
            "status": status.value,
            "state_sequence": state_sequence,
            "disposition": None,
            "cancellation_status": None,
            "operation_class": record.operation_class,
            "params_json": record.params_json,
            "input_refs_json": record.input_refs_json,
            "compute_backend": record.compute_backend,
            "compute_options_json": record.compute_options_json,
            "output_roles_json": record.output_roles_json,
            "output_types_json": record.output_types_json,
            "total_count": None,
            "succeeded_count": None,
            "failed_count": None,
            "timestamp": datetime.now(UTC),
            "duration_seconds": None,
            "error": None,
            "metadata": None,
        }

    @staticmethod
    def _apply_terminal_result(
        row: dict[str, Any],
        target: StepStatus,
        result: StepResult | None,
        error: str | None,
        metadata: dict[str, Any] | None,
    ) -> None:
        """Apply and cross-check the terminal payload."""
        if result is None:
            msg = f"Terminal transition to {target.value} requires StepResult"
            raise PersistenceIntegrityError(msg)
        if result.status != target:
            msg = (
                f"Terminal result status {result.status.value} does not match "
                f"transition target {target.value}"
            )
            raise PersistenceIntegrityError(msg)
        if (
            result.step_run_id != row["step_run_id"]
            or result.step_number != row["step_number"]
            or result.step_name != row["step_name"]
        ):
            msg = "Terminal result does not identify the current step attempt"
            raise PersistenceIntegrityError(msg)
        result_cancellation = (
            result.cancellation_status.value if result.cancellation_status else None
        )
        if result_cancellation != row["cancellation_status"]:
            msg = (
                "Terminal cancellation evidence must match the previously "
                "persisted acknowledgement"
            )
            raise PersistenceIntegrityError(msg)
        row.update(
            disposition=(result.disposition.value if result.disposition else None),
            cancellation_status=result_cancellation,
            output_roles_json=json.dumps(sorted(result.output_roles)),
            output_types_json=json.dumps(result.output_types),
            total_count=result.total_count,
            succeeded_count=result.succeeded_count,
            failed_count=result.failed_count,
            duration_seconds=result.duration_seconds,
            error=error or result.error or row["error"],
            metadata=json.dumps(metadata or result.metadata)
            if (metadata or result.metadata)
            else None,
        )
        if (
            target in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}
            and not row["step_spec_id"]
        ):
            msg = f"{target.value} requires a concrete step_spec_id"
            raise PersistenceIntegrityError(msg)
        if target == StepStatus.FAILED and not row["error"]:
            msg = "failed requires an error"
            raise PersistenceIntegrityError(msg)
        if (
            target == StepStatus.CANCELLED
            and row["cancellation_status"] != CancellationStatus.CONFIRMED.value
        ):
            msg = "cancelled requires confirmed cancellation evidence"
            raise PersistenceIntegrityError(msg)

    @staticmethod
    def _record_matches(state: StepState, record: StepStartRecord) -> bool:
        """Return whether an existing pending attempt matches its retry."""
        return (
            state.status == StepStatus.PENDING
            and state.state_sequence == 0
            and state.step_run_id == record.step_run_id
            and state.replay_of_execution_run_id == record.replay_of_execution_run_id
            and state.step_spec_id == record.step_spec_id
            and state.step_number == record.step_number
            and state.step_name == record.step_name
            and state.operation_class == record.operation_class
            and state.params_json == record.params_json
            and state.input_refs_json == record.input_refs_json
            and state.compute_backend == record.compute_backend
            and state.compute_options_json == record.compute_options_json
            and state.output_roles == frozenset(json.loads(record.output_roles_json))
            and state.output_types == json.loads(record.output_types_json)
        )

    @staticmethod
    def _terminal_retry_matches(
        current: StepState,
        result: StepResult | None,
        error: str | None,
        step_spec_id: str | None,
        metadata: dict[str, Any] | None,
    ) -> bool:
        """Return whether a repeated terminal request has identical facts."""
        if result is None:
            return False
        return (
            current.status == result.status
            and current.step_run_id == result.step_run_id
            and current.step_number == result.step_number
            and current.step_name == result.step_name
            and current.disposition == result.disposition
            and current.cancellation_status == result.cancellation_status
            and current.total_count == result.total_count
            and current.succeeded_count == result.succeeded_count
            and current.failed_count == result.failed_count
            and current.error == (error or result.error)
            and current.step_spec_id == (step_spec_id or current.step_spec_id)
            and current.output_roles == result.output_roles
            and current.output_types == result.output_types
            and current.duration_seconds == result.duration_seconds
            and current.metadata == (metadata or result.metadata)
        )

    def _write_row(self, row: dict[str, Any], steps: DeltaSnapshot) -> None:
        """Append one row, unless the table changed since it was read as ``steps``.

        A controller that decided on the row before another process abandoned its
        step is refused here. The caller holds the commit lock, so the row gets a
        number that no other row or commit has.
        """
        frame = pl.DataFrame([row], schema=STEPS_SCHEMA).with_columns(
            pl.lit(self.committer.last_sequence() + 1, pl.Int64).alias(
                "store_sequence"
            ),
            pl.lit(None).cast(pl.String).alias("logical_commit_id"),
        )
        append_table_files(
            steps,
            [frame.cast(pl.Schema(steps.schema))],
            step_number=row["step_number"],
            statistics_columns=list(get_natural_key(TablePath.STEPS)),
        )

    @staticmethod
    def _state_to_row(state: StepState) -> dict[str, Any]:
        """Serialize a state for the next immutable snapshot."""
        return {
            "step_run_id": state.step_run_id,
            "replay_of_execution_run_id": state.replay_of_execution_run_id,
            "step_spec_id": state.step_spec_id,
            "pipeline_run_id": state.pipeline_run_id,
            "step_number": state.step_number,
            "step_name": state.step_name,
            "status": state.status.value,
            "state_sequence": state.state_sequence,
            "disposition": state.disposition.value if state.disposition else None,
            "cancellation_status": (
                state.cancellation_status.value if state.cancellation_status else None
            ),
            "operation_class": state.operation_class,
            "params_json": state.params_json,
            "input_refs_json": state.input_refs_json,
            "compute_backend": state.compute_backend,
            "compute_options_json": state.compute_options_json,
            "output_roles_json": json.dumps(sorted(state.output_roles)),
            "output_types_json": json.dumps(state.output_types),
            "total_count": state.total_count,
            "succeeded_count": state.succeeded_count,
            "failed_count": state.failed_count,
            "timestamp": state.timestamp,
            "duration_seconds": state.duration_seconds,
            "error": state.error,
            "metadata": json.dumps(state.metadata) if state.metadata else None,
        }


def read_step_admission_for(
    committer: RetainedCommitter, state: StepState
) -> StepAdmission:
    """Verify frozen membership against an already validated lifecycle state."""
    digest = state.metadata.get(ADMISSION_DIGEST)
    if not isinstance(digest, str):
        msg = "Step has no durable finite assignment admission"
        raise StoreIntegrityError(msg)
    admission = read_step_admission(
        state.step_run_id, digest, delta_root=committer.delta_root, fs=committer.fs
    )
    _validate_identity(state, admission)
    return admission


def _validate_identity(state: StepState, admission: StepAdmission) -> None:
    identity = admission.recipe.definition
    outputs = {item.role: item.artifact_type for item in admission.recipe.outputs}
    runtime_defined = admission.recipe.runtime_defined_outputs
    finished = state.status in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}
    has_output_contract = not (runtime_defined and finished) and state.status not in {
        StepStatus.FAILED,
        StepStatus.CANCELLED,
        StepStatus.SKIPPED,
    }
    if (
        state.step_number != admission.step_number
        or state.operation_class != f"{identity.module}.{identity.qualname}"
        or state.params_json != admission.recipe.params_json
        or (
            has_output_contract
            and (
                state.output_roles != frozenset(outputs)
                or state.output_types != outputs
            )
        )
        or dynamic_output_roles(state.compute_options_json) != runtime_defined
        or any(
            reference.attempt.replay_of_execution_run_id
            != state.replay_of_execution_run_id
            for reference in admission.assignments
        )
    ):
        msg = "Step admission changed its pending scientific owner"
        raise StoreIntegrityError(msg)
