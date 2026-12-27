"""Read the numbers that order completed commits and step rows in a store."""

from __future__ import annotations

from pathlib import Path

import polars as pl


def read_store_sequence(delta_root: str | Path) -> dict[int, str]:
    """Return what each number belongs to, after checking who must have one."""
    controls = pl.read_delta(f"{delta_root}/orchestration/logical_commits")
    steps = pl.read_delta(f"{delta_root}/orchestration/steps")
    complete = controls["state"] == "complete"
    assert (controls["store_sequence"].is_not_null() == complete).all()
    progress = steps["logical_commit_id"].is_null()
    assert (steps["store_sequence"].is_not_null() == progress).all()

    numbered = [
        *zip(controls["store_sequence"], controls["logical_commit_id"], strict=True),
        *(
            (number, f"{step}:{state}")
            for number, step, state in zip(
                *(
                    steps[name]
                    for name in ("store_sequence", "step_run_id", "state_sequence")
                ),
                strict=True,
            )
        ),
    ]
    numbered = [item for item in numbered if item[0] is not None]
    sequence = dict(numbered)
    assert len(sequence) == len(numbered)
    return sequence


def assert_sequence_extends(before: dict[int, str], after: dict[int, str]) -> None:
    """Require every number to keep its owner and every new one to be higher."""
    assert before.items() <= after.items()
    assert min(after.keys() - before.keys(), default=max(before) + 1) > max(before)
