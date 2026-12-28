"""Call-owned metadata selection shared by inspection and graph readers."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

import polars as pl

from artisan.errors import OutcomeSelectionError, StoreIntegrityError
from artisan.orchestration.engine.retained_artifact_query import _references_for_states
from artisan.schemas.enums import TablePath
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage.core.committed_scan import filter_committed_rows
from artisan.storage.core.fixed_store_view import FixedStoreView, capture_store_snapshot
from artisan.storage.core.step_history import (
    read_step_history,
    select_current_steps,
    select_named_step,
)
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_read import RetainedReadSnapshot


@contextmanager
def read_view(
    committer: RetainedCommitter,
) -> Iterator[tuple[RetainedReadSnapshot, FixedStoreView]]:
    """Bind table visibility and finite source proofs to the same fresh read."""
    with committer._read_snapshot() as snapshot:
        yield (
            snapshot,
            FixedStoreView(
                committer,
                capture_store_snapshot(committer, _read=snapshot),
                _read=snapshot,
            ),
        )


def select_attempts(
    attempts: list[StepState],
    *,
    pipeline_run_id: str | None,
    step_run_id: str | None = None,
    step_number: int | None = None,
) -> list[StepState]:
    """Select exact history or current attempts, validating explicit coordinates."""
    if step_run_id is None:
        selected = select_current_steps(attempts, pipeline_run_id)
    else:
        selected = [state for state in attempts if state.step_run_id == step_run_id]
        if not selected:
            msg = f"Unknown step attempt {step_run_id!r}"
            raise ValueError(msg)
        state = selected[0]
        if pipeline_run_id is not None and state.pipeline_run_id != pipeline_run_id:
            msg = "Step attempt does not belong to the selected run"
            raise ValueError(msg)
        if step_number is not None and state.step_number != step_number:
            msg = "Step attempt does not match the selected step number"
            raise ValueError(msg)
    return [
        state
        for state in selected
        if step_number is None or state.step_number == step_number
    ]


def select_step_attempt(
    attempts: list[StepState],
    *,
    pipeline_run_id: str,
    step_name: str | None = None,
    step_number: int | None = None,
    step_run_id: str | None = None,
    allow_missing: bool = False,
) -> StepState | None:
    """Resolve one step attempt from run plus name, number, and/or exact attempt ID.

    Args:
        attempts: Complete committed step-attempt history.
        pipeline_run_id: Required pipeline run identifier.
        step_name: Optional step name; selects the highest current position with
            that name when ``step_number`` and ``step_run_id`` are omitted.
        step_number: Optional current step position (or assertion on ``step_run_id``).
        step_run_id: Optional exact attempt ID (current or historical). Explicit
            unknown IDs and mismatches always raise ``OutcomeSelectionError``.
        allow_missing: When True and ``step_run_id`` is None, return None when
            no current step matches instead of raising ``OutcomeSelectionError``.

    Returns:
        Matched ``StepState``, or None if ``allow_missing=True`` and unmatched.

    Raises:
        OutcomeSelectionError: Selectors are empty, ambiguous, mismatched, or
            select a diagnostic replay attempt.
    """
    if step_name is None and step_number is None and step_run_id is None:
        msg = "Provide at least one of step_name, step_number, or step_run_id"
        raise OutcomeSelectionError(msg)

    state: StepState | None
    if step_run_id is not None:
        state = next(
            (item for item in attempts if item.step_run_id == step_run_id), None
        )
        if state is None:
            msg = "No attempt matches the supplied step_run_id"
            raise OutcomeSelectionError(msg, field="step_run_id")
        if state.pipeline_run_id != pipeline_run_id:
            msg = "No attempt matches the supplied step_run_id and pipeline_run_id"
            raise OutcomeSelectionError(msg, field="step_run_id")
        if step_name is not None and state.step_name != step_name:
            msg = "No attempt matches the supplied step_run_id and step_name"
            raise OutcomeSelectionError(msg, field="step_name")
        if step_number is not None and state.step_number != step_number:
            msg = "No attempt matches the supplied step_run_id and step_number"
            raise OutcomeSelectionError(msg, field="step_number")
    else:
        current = select_current_steps(attempts, pipeline_run_id)
        if step_name is not None:
            state = select_named_step(current, step_name, step_number=step_number)
        else:
            state = next(
                (item for item in current if item.step_number == step_number), None
            )
        if state is None:
            if allow_missing:
                return None
            msg = "No attempt matches the supplied run and step"
            raise OutcomeSelectionError(msg)

    if state.replay_of_execution_run_id is not None:
        msg = "Diagnostic replay attempts are not selectable"
        raise OutcomeSelectionError(msg, field="step_run_id")
    return state


def registered_rows(
    snapshot: RetainedReadSnapshot,
    table: str,
    artifact_ids: set[str],
    *,
    columns: list[str] | None = None,
) -> pl.DataFrame:
    """Verify selected physical rows without hydrating artifacts or carriers."""
    physical = snapshot.snapshot(table)
    if not artifact_ids:
        return pl.DataFrame(schema=physical.schema).drop("logical_commit_id")
    selected_columns = (
        list(dict.fromkeys(["artifact_id", "logical_commit_id", *columns]))
        if columns is not None
        else None
    )
    frames = [
        frame.filter(pl.col("artifact_id").is_in(artifact_ids))
        for frame in physical.iter_frames(columns=selected_columns)
    ]
    rows = pl.concat(frames) if frames else pl.DataFrame(schema=physical.schema)
    rows = filter_committed_rows(rows, table, snapshot.controls)
    if rows.height != len(artifact_ids) or set(rows["artifact_id"]) != artifact_ids:
        msg = "Selected artifacts have missing or duplicate registered rows"
        raise StoreIntegrityError(msg)
    for owner in rows["logical_commit_id"].unique():
        snapshot.verify_effect(snapshot.completed_control_plan(owner), table)
    return rows.drop("logical_commit_id")


def artifact_membership(
    snapshot: RetainedReadSnapshot,
    view: FixedStoreView,
    *,
    pipeline_run_id: str | None = None,
    step_run_id: str | None = None,
    step_number: int | None = None,
    artifact_type: str | None = None,
) -> pl.DataFrame:
    """Select output metadata or global protected origins without content reads."""
    if pipeline_run_id is None and step_run_id is None:
        index = view.scan(TablePath.ARTIFACT_INDEX)
        if step_number is not None:
            index = index.filter(pl.col("origin_step_number") == step_number)
        if artifact_type is not None:
            index = index.filter(pl.col("artifact_type") == artifact_type)
        ids = set(index.select("artifact_id").collect()["artifact_id"])
        rows = registered_rows(snapshot, TablePath.ARTIFACT_INDEX.value, ids)
        return rows.select(
            "artifact_id",
            "artifact_type",
            "origin_step_number",
            pl.col("origin_step_number").alias("current_step_number"),
        )
    _, attempts = read_step_history(snapshot)
    states = select_attempts(
        attempts,
        pipeline_run_id=pipeline_run_id,
        step_run_id=step_run_id,
        step_number=step_number,
    )
    references = _references_for_states(
        snapshot,
        states,
        pipeline_run_id=pipeline_run_id
        or (states[0].pipeline_run_id if states else ""),
        artifact_type=artifact_type,
    )
    return pl.DataFrame(
        [
            reference.model_dump(
                include={
                    "artifact_id",
                    "artifact_type",
                    "origin_step_number",
                    "current_step_number",
                }
            )
            for reference in references
        ],
        schema={
            "artifact_id": pl.String,
            "artifact_type": pl.String,
            "origin_step_number": pl.Int64,
            "current_step_number": pl.Int64,
        },
    )
