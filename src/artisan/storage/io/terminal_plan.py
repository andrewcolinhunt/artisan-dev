"""Locate the immutable selection for one exact step attempt."""

from __future__ import annotations

from fsspec import AbstractFileSystem

from artisan.errors import StoreIntegrityError
from artisan.storage.io.curator_plan import CuratorPlan, read_curator_plan
from artisan.storage.io.step_result_plan import StepResultPlan, read_step_result_plan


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
