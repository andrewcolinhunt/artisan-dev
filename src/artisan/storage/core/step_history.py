"""Decode step lifecycle evidence under one storage read proof."""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass
from itertools import pairwise
from typing import TYPE_CHECKING, Any

import polars as pl
from deltalake.exceptions import TableNotFoundError

from artisan.errors import PersistenceIntegrityError, StoreIntegrityError
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.step_admission import ADMISSION_DIGEST
from artisan.schemas.orchestration.step_lifecycle import (
    TERMINAL_STEP_STATUSES,
    CancellationStatus,
    StepDisposition,
    StepStatus,
    validate_cancellation_transition,
    validate_step_transition,
)
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage.core.committed_scan import (
    StepTerminalRows,
    _visibility_expression,
)
from artisan.storage.core.curator_result import (
    dynamic_output_roles,
    validate_dynamic_result,
)
from artisan.storage.core.table_schemas import get_physical_schema

if TYPE_CHECKING:
    from artisan.storage.io.retained_commit import RetainedCommitter
    from artisan.storage.io.retained_read import RetainedReadSnapshot


@dataclass(frozen=True)
class StepAttemptHistory:
    """A validated current state and its physical rows, including staged rows."""

    rows: pl.DataFrame
    state: StepState


def read_step_history(
    read: RetainedReadSnapshot,
    *,
    curator_evidence: Callable[[str], dict[str, pl.DataFrame]] | None = None,
) -> tuple[pl.DataFrame, list[StepState]]:
    """Read every exact attempt at one captured steps version and control proof."""
    rows = _read_physical_rows(read)
    _verify_completed_terminals(read, rows=rows)
    return rows, [
        _decode_live_attempt(group, read, curator_evidence=curator_evidence)
        for group in rows.partition_by("step_run_id", maintain_order=True)
    ]


def find_step_attempt(
    read: RetainedReadSnapshot, step_run_id: str
) -> StepAttemptHistory | None:
    """Read one exact attempt if present, retaining its staged physical rows."""
    rows, owner_rows = _read_physical_rows_and_owner(read, step_run_id=step_run_id)
    _verify_completed_terminals(read, step_run_id=step_run_id, rows=owner_rows)
    if rows.is_empty():
        return None
    return StepAttemptHistory(rows, _decode_live_attempt(rows, read))


def read_step_attempt(
    read: RetainedReadSnapshot, step_run_id: str
) -> StepAttemptHistory:
    """Require an exact attempt at the caller's captured storage proof."""
    attempt = find_step_attempt(read, step_run_id)
    if attempt is None:
        msg = f"Unknown step attempt {step_run_id}"
        raise PersistenceIntegrityError(msg)
    return attempt


def current_step_state(committer: RetainedCommitter, step_run_id: str) -> StepState:
    """Read the exact attempt's current state under a fresh proof."""
    with committer._read_snapshot() as read:
        return read_step_attempt(read, step_run_id).state


def select_current_steps(
    states: list[StepState], pipeline_run_id: str | None = None
) -> list[StepState]:
    """Select current positions from already validated lifecycle snapshots."""
    if not states:
        return []
    run_id = (
        pipeline_run_id
        or max(states, key=lambda state: state.timestamp).pipeline_run_id
    )
    run_states = [state for state in states if state.pipeline_run_id == run_id]
    return sorted(
        latest_steps_by_position(run_states), key=lambda state: state.step_number
    )


def select_named_step(
    current_steps: list[StepState], step_name: str, *, step_number: int | None = None
) -> StepState | None:
    """Select the highest matching position from one run's current attempts."""
    matches = (
        state
        for state in current_steps
        if state.step_name == step_name
        and (step_number is None or state.step_number == step_number)
    )
    return max(matches, key=lambda state: state.step_number, default=None)


def read_named_current_step(
    snapshot: RetainedReadSnapshot, pipeline_run_id: str, step_name: str
) -> StepState | None:
    """Read the highest matching current position under the caller's proof."""
    if not pipeline_run_id:
        msg = "Run inspection requires an explicit pipeline run"
        raise ValueError(msg)
    _, attempts = read_step_history(snapshot)
    return select_named_step(select_current_steps(attempts, pipeline_run_id), step_name)


def latest_steps_by_position(states: list[StepState]) -> list[StepState]:
    """Select the latest attempt at each logical step number."""
    latest: dict[int, StepState] = {}
    for state in states:
        previous = latest.get(state.step_number)
        if previous is None or state.timestamp > previous.timestamp:
            latest[state.step_number] = state
    return list(latest.values())


def _read_physical_rows(
    read: RetainedReadSnapshot, *, step_run_id: str | None = None
) -> pl.DataFrame:
    rows, _ = _read_physical_rows_and_owner(read, step_run_id=step_run_id)
    return rows


def _read_physical_rows_and_owner(
    read: RetainedReadSnapshot, *, step_run_id: str | None = None
) -> tuple[pl.DataFrame, pl.DataFrame | None]:
    rows, owner_rows = _read_all_physical_rows(read, step_run_id=step_run_id)
    if read.sequence is None:
        return rows, owner_rows
    in_view = _visibility_expression(
        TablePath.STEPS.value, read.controls, read.sequence
    )
    return rows.filter(in_view), (
        None if owner_rows is None else owner_rows.filter(in_view)
    )


def _read_all_physical_rows(
    read: RetainedReadSnapshot, *, step_run_id: str | None
) -> tuple[pl.DataFrame, pl.DataFrame | None]:
    try:
        physical = read.snapshot(TablePath.STEPS.value)
    except TableNotFoundError:
        empty = pl.DataFrame(schema=get_physical_schema(TablePath.STEPS))
        return empty, empty if step_run_id is not None else None
    if read._use_watermark:
        synced = read.committer._sync_steps_rows(physical, _validate_physical_rows)
        if synced is not None:
            by_step, by_owner = synced
            if step_run_id is None:
                frames = [frame for group in by_step.values() for frame in group]
                full = (
                    pl.concat(frames)
                    if frames
                    else pl.DataFrame(schema=physical.schema)
                )
                return full, full
            step_frames = list(by_step.get(step_run_id, ()))
            owner_only = list(by_owner.get(f"step_result:{step_run_id}", ()))
            rows = (
                pl.concat(step_frames)
                if step_frames
                else pl.DataFrame(schema=physical.schema)
            )
            if not owner_only or [id(f) for f in owner_only] == [
                id(f) for f in step_frames
            ]:
                return rows, rows
            # Combine step rows and any foreign-step_run_id rows claiming this owner.
            combined = list({id(f): f for f in (*step_frames, *owner_only)}.values())
            all_owner = combined[0] if len(combined) == 1 else pl.concat(combined)
            return rows, all_owner
    frames = []
    for frame in physical.iter_frames():
        _validate_physical_rows(frame)
        if step_run_id is None:
            if not frame.is_empty():
                frames.append(frame)
            continue
        sids = frame["step_run_id"].to_list()
        if step_run_id not in sids:
            continue
        indices = [i for i, value in enumerate(sids) if value == step_run_id]
        frames.append(frame[indices])
    result = pl.concat(frames) if frames else pl.DataFrame(schema=physical.schema)
    return result, None


def _decode_live_attempt(
    rows: pl.DataFrame,
    read: RetainedReadSnapshot,
    *,
    curator_evidence: Callable[[str], dict[str, pl.DataFrame]] | None = None,
) -> StepState:
    attempt = rows["step_run_id"][0]
    physical = _ordered_rows(rows)
    if [row["state_sequence"] for row in physical] != list(range(len(physical))):
        msg = f"Step attempt {attempt} has a sequence gap"
        raise PersistenceIntegrityError(msg)
    complete_ids = _complete_control_ids(read.controls)
    snapshots = [
        row
        for row in physical
        if (
            row["logical_commit_id"] is None
            and row["status"]
            in {"pending", "running", "failed", "cancelled", "skipped"}
        )
        or (
            row["logical_commit_id"] == f"step_result:{row['step_run_id']}"
            and row["logical_commit_id"] in complete_ids
        )
    ]
    if not snapshots:
        msg = f"Step attempt {attempt} has no authoritative state"
        raise PersistenceIntegrityError(msg)
    state = decode_step_history(snapshots)
    if (
        dynamic_output_roles(state.compute_options_json)
        and state.status in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}
        and ADMISSION_DIGEST not in state.metadata
    ):
        if curator_evidence is None:
            from artisan.storage.core.curator_evidence import (
                read_curator_result_evidence,
            )

            evidence = read_curator_result_evidence(read.committer, attempt, _read=read)
        else:
            evidence = curator_evidence(attempt)
        validate_dynamic_result(snapshots[-1], evidence)
    return state


def _complete_control_ids(controls: pl.DataFrame) -> frozenset[str]:
    if controls.is_empty():
        return frozenset()
    return frozenset(
        cid
        for cid, state in zip(
            controls["logical_commit_id"].to_list(),
            controls["state"].to_list(),
            strict=True,
        )
        if state == "complete"
    )


def _ordered_rows(rows: pl.DataFrame) -> list[dict[str, Any]]:
    if rows.height <= 1:
        return rows.to_dicts()
    by_seq: dict[int, list[dict[str, Any]]] = {}
    for row in rows.iter_rows(named=True):
        seq = row["state_sequence"]
        existing = by_seq.setdefault(seq, [])
        if row not in existing:
            if existing:
                msg = f"Step attempt {rows['step_run_id'][0]} has conflicting snapshots at sequence {seq}"
                raise PersistenceIntegrityError(msg)
            existing.append(row)
    return [by_seq[seq][0] for seq in sorted(by_seq)]


def decode_step_history(rows: list[dict[str, Any]]) -> StepState:
    """Validate authoritative ordered rows and return the final state."""
    validate_step_history(rows)
    for row in rows[:-1]:
        decode_step_state(row)
    return decode_step_state(rows[-1])


def _verify_completed_terminals(
    read: RetainedReadSnapshot,
    *,
    step_run_id: str | None = None,
    rows: pl.DataFrame | None = None,
) -> None:
    """Bind all selected terminals, including an entirely missing history row."""
    from artisan.storage.io.curator_plan import CuratorCommitPlan
    from artisan.storage.io.curator_reuse_plan import CuratorReusePlan
    from artisan.storage.io.retained_metadata import (
        read_curator_source_metadata,
        read_terminal_metadata,
    )
    from artisan.storage.io.step_result_plan import StepResultPlan

    controls = read.controls
    if controls.is_empty():
        owners: list[str] = []
    else:
        target = None if step_run_id is None else f"step_result:{step_run_id}"
        owners = [
            lid
            for lid, kind, state in zip(
                controls["logical_commit_id"].to_list(),
                controls["commit_kind"].to_list(),
                controls["state"].to_list(),
                strict=True,
            )
            if kind == "step_result"
            and state == "complete"
            and (target is None or lid == target)
        ]
    plans = [read.completed_control_plan(owner) for owner in owners]
    read_terminal_row = (
        StepTerminalRows(rows, plans).effect_row if rows is not None and plans else None
    )
    for plan in plans:
        if not isinstance(plan, (StepResultPlan, CuratorCommitPlan, CuratorReusePlan)):
            msg = "Completed step has an incompatible terminal selection"
            raise StoreIntegrityError(msg)
        terminal = read_terminal_metadata(
            read, plan, read_terminal_row=read_terminal_row
        )
        if (
            isinstance(plan, CuratorCommitPlan)
            and plan.table(TablePath.EXECUTIONS.value) is None
            and terminal.status in {StepStatus.FAILED, StepStatus.CANCELLED}
        ):
            continue
        if isinstance(plan, (CuratorCommitPlan, CuratorReusePlan)):
            read_curator_source_metadata(
                read,
                plan,
                terminal,
                read_terminal_row=read_terminal_row if step_run_id is None else None,
            )


_VALID_STEP_STATUSES = frozenset(status.value for status in StepStatus)


def _validate_physical_rows(rows: pl.DataFrame) -> None:
    """Validate the physical lifecycle contract before selecting an attempt."""
    if dict(rows.schema) != get_physical_schema(TablePath.STEPS):
        msg = "Steps table has an unexpected physical schema"
        raise PersistenceIntegrityError(msg)
    if "state_sequence" not in rows.columns or rows["state_sequence"].null_count():
        msg = "Steps table contains lifecycle rows without state_sequence"
        raise PersistenceIntegrityError(msg)
    if (
        rows["logical_commit_id"].is_null() != rows["store_sequence"].is_not_null()
    ).any():
        msg = "A steps row must have either a commit or its own store sequence number"
        raise PersistenceIntegrityError(msg)
    statuses = set(rows["status"].to_list())
    if "completed" in statuses:
        msg = "Steps table contains unsupported legacy status 'completed'"
        raise PersistenceIntegrityError(msg)
    for value in statuses:
        if value not in _VALID_STEP_STATUSES:
            try:
                StepStatus(value)
            except (TypeError, ValueError) as exc:
                msg = f"Steps table contains an unknown lifecycle status: {exc}"
                raise PersistenceIntegrityError(msg) from exc


def decode_step_state(row: dict[str, Any]) -> StepState:
    """Deserialize one row and enforce its status-specific facts."""
    try:
        state = _row_to_state(row)
        if state.status in TERMINAL_STEP_STATUSES:
            state.to_step_result()
        else:
            validate_nonterminal_row(row)
    except PersistenceIntegrityError:
        raise
    except (TypeError, ValueError) as exc:
        msg = (
            f"Step attempt {row.get('step_run_id')} has an invalid "
            f"{row.get('status')} snapshot: {exc}"
        )
        raise PersistenceIntegrityError(msg) from exc
    return state


def validate_step_history(rows: list[dict[str, Any]]) -> None:
    """Validate owner stability and every lifecycle/ack edge."""
    first = rows[0]
    dynamic = dynamic_output_roles(first["compute_options_json"])
    if dynamic and (
        json.loads(first["output_roles_json"]) != []
        or json.loads(first["output_types_json"]) != {}
    ):
        msg = "Dynamic output marker contradicts declared outputs"
        raise PersistenceIntegrityError(msg)
    if StepStatus(first["status"]) != StepStatus.PENDING:
        msg = "Step lifecycle must start at pending"
        raise PersistenceIntegrityError(msg)
    owner_fields = (
        "pipeline_run_id",
        "replay_of_execution_run_id",
        "step_number",
        "step_name",
        "operation_class",
        "params_json",
        "input_refs_json",
        "compute_backend",
        "compute_options_json",
    )
    for previous, current in pairwise(rows):
        if any(previous[field] != current[field] for field in owner_fields):
            msg = f"Step attempt {first['step_run_id']} changed owner metadata"
            raise PersistenceIntegrityError(msg)
        try:
            current_status = StepStatus(current["status"])
            if (
                current_status
                in {
                    StepStatus.PENDING,
                    StepStatus.RUNNING,
                    StepStatus.SUCCEEDED,
                    StepStatus.PARTIAL,
                }
                and not (
                    dynamic
                    and current_status in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}
                )
                and (
                    json.loads(current["output_roles_json"])
                    != json.loads(first["output_roles_json"])
                    or json.loads(current["output_types_json"])
                    != json.loads(first["output_types_json"])
                )
            ):
                msg = f"Step attempt {first['step_run_id']} changed output contract"
                raise PersistenceIntegrityError(msg)
        except (TypeError, json.JSONDecodeError) as exc:
            msg = f"Step attempt {first['step_run_id']} has invalid output metadata"
            raise PersistenceIntegrityError(msg) from exc
        try:
            old_status = StepStatus(previous["status"])
            new_status = StepStatus(current["status"])
            old_cancellation = _parse_cancellation(previous["cancellation_status"])
            new_cancellation = _parse_cancellation(current["cancellation_status"])
            status_changed = old_status != new_status
            cancellation_changed = old_cancellation != new_cancellation
            if status_changed and cancellation_changed:
                msg = (
                    "One lifecycle snapshot cannot change status and "
                    "cancellation evidence together"
                )
                raise ValueError(msg)
            if status_changed:
                validate_step_transition(old_status, new_status)
            elif cancellation_changed:
                validate_cancellation_transition(
                    old_cancellation,
                    new_cancellation,  # type: ignore[arg-type]
                )
            else:
                msg = "Lifecycle snapshots must change status or cancellation evidence"
                raise ValueError(msg)
        except ValueError as exc:
            raise PersistenceIntegrityError(str(exc)) from exc
        previous_spec = previous["step_spec_id"]
        if previous_spec is not None and current["step_spec_id"] != previous_spec:
            msg = f"Step attempt {first['step_run_id']} changed its step spec ID"
            raise PersistenceIntegrityError(msg)


def validate_nonterminal_row(row: dict[str, Any]) -> None:
    """Validate that a nonterminal snapshot carries no terminal facts."""
    for field in ("total_count", "succeeded_count", "failed_count", "disposition"):
        if row[field] is not None:
            msg = f"nonterminal snapshot cannot carry {field}"
            raise PersistenceIntegrityError(msg)


def _row_to_state(row: dict[str, Any]) -> StepState:
    """Deserialize one physical lifecycle row."""
    metadata = json.loads(row["metadata"]) if row.get("metadata") else {}
    return StepState(
        pipeline_run_id=row["pipeline_run_id"],
        step_run_id=row["step_run_id"],
        replay_of_execution_run_id=row["replay_of_execution_run_id"],
        step_number=row["step_number"],
        step_name=row["step_name"],
        step_spec_id=row["step_spec_id"],
        status=StepStatus(row["status"]),
        state_sequence=row["state_sequence"],
        disposition=_parse_disposition(row.get("disposition")),
        cancellation_status=_parse_cancellation(row.get("cancellation_status")),
        operation_class=row["operation_class"],
        params_json=row["params_json"],
        input_refs_json=row["input_refs_json"],
        compute_backend=row["compute_backend"],
        compute_options_json=row["compute_options_json"],
        total_count=row["total_count"],
        succeeded_count=row["succeeded_count"],
        failed_count=row["failed_count"],
        timestamp=row["timestamp"],
        duration_seconds=row["duration_seconds"],
        error=row["error"],
        metadata=metadata,
        output_roles=frozenset(json.loads(row["output_roles_json"])),
        output_types=json.loads(row["output_types_json"]),
    )


def _parse_disposition(value: object) -> StepDisposition | None:
    """Parse a nullable persisted disposition."""
    return StepDisposition(value) if isinstance(value, str) else None


def _parse_cancellation(value: object) -> CancellationStatus | None:
    """Parse a nullable persisted cancellation acknowledgement."""
    return CancellationStatus(value) if isinstance(value, str) else None
