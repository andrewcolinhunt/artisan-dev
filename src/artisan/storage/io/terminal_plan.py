"""Locate the immutable selection for one exact step attempt."""

from __future__ import annotations

from typing import TYPE_CHECKING

from fsspec import AbstractFileSystem

from artisan.errors import StoreIntegrityError
from artisan.storage.io.curator_plan import (
    CuratorCommitPlan,
    CuratorPlan,
    read_curator_plan,
)
from artisan.storage.io.curator_reuse_plan import CuratorReusePlan
from artisan.storage.io.step_result_plan import StepResultPlan, read_step_result_plan

if TYPE_CHECKING:
    from artisan.storage.io.retained_read import RetainedReadSnapshot


def read_terminal_plan(
    delta_root: str, step_run_id: str, fs: AbstractFileSystem
) -> StepResultPlan | CuratorPlan | None:
    """Read the unique selected plan without requiring completion."""
    scientific = read_step_result_plan(delta_root, step_run_id, fs)
    curator = read_curator_plan(delta_root, step_run_id, fs)
    if scientific is not None and curator is not None:
        msg = "Step has conflicting scientific and curator result plans"
        raise StoreIntegrityError(msg)
    return scientific if scientific is not None else curator


def selected_terminal_plan(
    read: RetainedReadSnapshot, step_run_id: str
) -> StepResultPlan | CuratorPlan | None:
    """Use the captured control's plan when present, including planned controls."""
    owner = f"step_result:{step_run_id}"
    plan = read.selected_control_plan(owner)
    if plan is None:
        return read_terminal_plan(
            read.committer.delta_root, step_run_id, read.committer.fs
        )
    if not isinstance(plan, (StepResultPlan, CuratorCommitPlan, CuratorReusePlan)):
        msg = "Step control has an incompatible terminal plan"
        raise StoreIntegrityError(msg)
    return plan
