"""Current outer execution membership from orchestration/steps and orchestration/units."""

from __future__ import annotations

from collections.abc import Callable, Iterator
from dataclasses import dataclass

import polars as pl

from artisan.errors import StoreIntegrityError
from artisan.schemas.enums import TablePath
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage.core.execution_source import (
    UnitExecutionSource,
    read_execution_source,
)
from artisan.storage.core.fixed_store_view import FixedStoreView
from artisan.storage.core.step_history import (
    read_step_history,
    select_current_steps,
)
from artisan.storage.io.retained_commit import RetainedCommitter


@dataclass(frozen=True)
class ExecutionMembership:
    """One current unit's original execution; repeated selections stay ordered."""

    state: StepState
    unit_index: int | None
    source: UnitExecutionSource
    cache_hit: bool


def read_retained_execution_membership(
    committer: RetainedCommitter, *, pipeline_run_id: str
) -> tuple[ExecutionMembership, ...]:
    """Select completed and failed outer executions at the latest attempts of a run."""
    if not pipeline_run_id:
        msg = "Execution inspection requires an explicit pipeline run"
        raise ValueError(msg)
    view = FixedStoreView(committer, committer.capture_snapshot())
    _, attempts = read_step_history(view)
    states = select_current_steps(attempts, pipeline_run_id)
    return _execution_membership(committer, view, states)


def _execution_membership(
    committer: RetainedCommitter,
    view: FixedStoreView,
    states: list[StepState],
) -> tuple[ExecutionMembership, ...]:
    sources: dict[str, UnitExecutionSource] = {}

    def resolve(unit_id: str) -> UnitExecutionSource:
        if unit_id not in sources:
            source = read_execution_source(committer, unit_id)
            if source is None:
                msg = f"Selected execution {unit_id} has no original unit record"
                raise StoreIntegrityError(msg)
            sources[unit_id] = source
        return sources[unit_id]

    return tuple(
        member for state in states for member in _step_members(view, state, resolve)
    )


def _step_members(
    view: FixedStoreView,
    state: StepState,
    resolve: Callable[[str], UnitExecutionSource],
) -> Iterator[ExecutionMembership]:
    if state.status in {StepStatus.PENDING, StepStatus.RUNNING, StepStatus.SKIPPED}:
        return
    units_df = (
        view.scan_raw(TablePath.UNITS)
        .filter(
            (pl.col("step_run_id") == state.step_run_id)
            & pl.col("status").is_in(["completed", "reused", "failed"])
        )
        .sort("unit_index")
        .select("unit_id", "unit_index", "status", "reused_from_unit_id")
        .collect()
    )
    for unit_id, unit_index, status, reused_from in units_df.iter_rows():
        origin_id = reused_from or unit_id
        source = resolve(origin_id)
        cache_hit = status == "reused" or reused_from is not None
        yield ExecutionMembership(state, int(unit_index), source, cache_hit)
