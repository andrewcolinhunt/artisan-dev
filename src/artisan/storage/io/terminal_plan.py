"""Locate the immutable selection for one exact step attempt."""

from __future__ import annotations

from typing import TYPE_CHECKING

from artisan.errors import StoreIntegrityError
from artisan.storage.io.step_result_plan import StepResultPlan, read_step_result_plan

if TYPE_CHECKING:
    from artisan.storage.io.retained_read import RetainedReadSnapshot


def selected_terminal_plan(
    read: RetainedReadSnapshot, step_run_id: str
) -> StepResultPlan | None:
    """Use the captured control's plan when present, including planned controls."""
    plan = read.selected_control_plan(f"step_result:{step_run_id}")
    if plan is None:
        return read_step_result_plan(
            read.committer.delta_root, step_run_id, read.committer.fs
        )
    if not isinstance(plan, StepResultPlan):
        msg = "Step control has an incompatible terminal plan"
        raise StoreIntegrityError(msg)
    return plan
