"""Read current retained lifecycle and names without payload hydration or recovery."""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterator
from contextlib import contextmanager
from functools import partial
from typing import TYPE_CHECKING, Any

import polars as pl
from deltalake.exceptions import (
    DeltaProtocolError,
    SchemaMismatchError,
    TableNotFoundError,
)
from polars.datatypes import DataType, DataTypeClass

from artisan.errors import StoreIntegrityError
from artisan.orchestration.engine.retained_artifact_query import (
    _references_for_states,
)
from artisan.orchestration.run_status import RunStatus, _iso, _step_status
from artisan.schemas.enums import TablePath
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage.core.curator_evidence import read_required_curator_result_evidence
from artisan.storage.core.step_history import (
    latest_steps_by_position,
    read_named_current_step,
    read_step_history,
    select_current_steps,
)
from artisan.storage.io.retained_commit import RetainedCommitter

if TYPE_CHECKING:
    from artisan.storage.io.retained_read import RetainedReadSnapshot


def retained_run_status(
    committer: RetainedCommitter, pipeline_run_id: str
) -> RunStatus:
    """Preserve current status, timing and summaries using metadata-only counts.

    The existing lifecycle reader owns rollup and attempt selection. Pending and
    running attempts remain visible, including unresolved cancellation. Inspection
    neither recovers a selected plan nor establishes artifact availability.
    """
    _require_run(pipeline_run_id)
    with _read_run_history(committer) as (snapshot, lifecycle, attempts):
        states = select_current_steps(attempts, pipeline_run_id)
        if not states:
            return RunStatus(
                pipeline_run_id=pipeline_run_id,
                last_status=None,
                step_count=0,
                started_at=None,
                ended_at=None,
                steps=[],
            )
        counts: dict[int, Counter[str]] = {}
        for reference in _references_for_states(
            snapshot, states, pipeline_run_id=pipeline_run_id
        ):
            assert reference.current_step_number is not None
            counts.setdefault(reference.current_step_number, Counter())[
                reference.artifact_type
            ] += 1
        rollup = _summarize_runs(lifecycle, attempts).filter(
            pl.col("pipeline_run_id") == pipeline_run_id
        )
        row = rollup.row(0, named=True)
        return RunStatus(
            pipeline_run_id=pipeline_run_id,
            last_status=row["last_status"],
            step_count=int(row["step_count"]),
            started_at=_iso(row["started_at"]),
            ended_at=_iso(row["ended_at"]),
            steps=[
                _step_status(state, counts.get(state.step_number, {}))
                for state in states
            ],
        )


def resolve_retained_step_number(
    committer: RetainedCommitter, pipeline_run_id: str, step_name: str
) -> int | None:
    """Resolve the highest current position with this name."""
    _require_run(pipeline_run_id)
    with committer._read_snapshot() as snapshot:
        state = read_named_current_step(snapshot, pipeline_run_id, step_name)
        return state.step_number if state is not None else None


def list_retained_runs(committer: RetainedCommitter) -> pl.DataFrame:
    """Roll up retained runs from one validated lifecycle snapshot.

    Preserve the existing history columns, timestamps and newest-started ordering.
    Reading never hydrates artifacts, recovers selections or infers worker closure.
    """
    with _read_run_history(committer) as (_, rows, attempts):
        return _summarize_runs(rows, attempts)


@contextmanager
def _read_run_history(
    committer: RetainedCommitter,
) -> Iterator[tuple[RetainedReadSnapshot, pl.DataFrame, list[StepState]]]:
    try:
        with committer._read_snapshot() as snapshot:
            snapshot.snapshot(TablePath.STEPS.value)
            rows, attempts = read_step_history(
                snapshot,
                curator_evidence=partial(
                    read_required_curator_result_evidence, snapshot
                ),
            )
            yield snapshot, rows, attempts
    except (
        DeltaProtocolError,
        FileNotFoundError,
        SchemaMismatchError,
        TableNotFoundError,
    ) as exc:
        msg = "Cannot read a required Delta table or its proof for run history"
        raise StoreIntegrityError(msg) from exc


def _require_run(pipeline_run_id: str) -> None:
    if not pipeline_run_id:
        msg = "Run inspection requires an explicit pipeline run"
        raise ValueError(msg)


def _summarize_runs(rows: pl.DataFrame, states: list[StepState]) -> pl.DataFrame:
    """Roll up one captured history using its already validated current attempts."""
    schema: dict[str, DataType | DataTypeClass] = {
        "pipeline_run_id": pl.String,
        "step_count": pl.UInt32,
        "last_status": pl.String,
        "started_at": pl.Datetime("us", "UTC"),
        "ended_at": pl.Datetime("us", "UTC"),
    }
    if rows.is_empty():
        return pl.DataFrame(schema=schema)
    result: list[dict[str, Any]] = []
    for run_id in {state.pipeline_run_id for state in states}:
        latest_positions = latest_steps_by_position(
            [state for state in states if state.pipeline_run_id == run_id]
        )
        latest = max(latest_positions, key=lambda state: state.timestamp)
        started_at = rows.filter(
            (pl.col("pipeline_run_id") == run_id)
            & (pl.col("status") == StepStatus.PENDING.value)
        )["timestamp"].min()
        active = any(
            state.status in {StepStatus.PENDING, StepStatus.RUNNING}
            for state in latest_positions
        )
        ended_at = (
            None if active else max(state.timestamp for state in latest_positions)
        )
        result.append(
            {
                "pipeline_run_id": run_id,
                "step_count": len({state.step_number for state in latest_positions}),
                "last_status": latest.status.value,
                "started_at": started_at,
                "ended_at": ended_at,
            }
        )
    return pl.DataFrame(result, schema=schema).sort("started_at", descending=True)
