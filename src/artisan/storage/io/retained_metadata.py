"""Exact terminal metadata shared by inspection and repair."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from artisan.errors import StoreIntegrityError
from artisan.schemas.enums import TablePath
from artisan.schemas.orchestration.step_result import StepResult
from artisan.storage.core.step_history import decode_step_state
from artisan.storage.io.commit_contract import LogicalEffect
from artisan.storage.io.retained_read import RetainedReadSnapshot
from artisan.storage.io.step_result_plan import StepResultPlan


def read_terminal_metadata(
    snapshot: RetainedReadSnapshot,
    plan: StepResultPlan,
    *,
    read_terminal_row: Callable[[LogicalEffect], dict[str, Any]] | None = None,
) -> StepResult:
    """Bind the exact physical lifecycle result to its selection plan."""
    row = (
        snapshot.effect_row(plan, TablePath.STEPS.value)
        if read_terminal_row is None
        else read_terminal_row(plan)
    )
    result = decode_step_state(row).to_step_result()
    if result != plan.result:
        msg = "Terminal metadata differs from its selection plan"
        raise StoreIntegrityError(msg)
    return result
