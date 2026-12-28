"""Shared logical-commit journal shape and conditional completion."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

import polars as pl
from deltalake import DeltaTable

from artisan.errors import StoreIntegrityError
from artisan.storage.core.table_schemas import LOGICAL_COMMITS_SCHEMA
from artisan.storage.io.commit_contract import LogicalEffect

_CONTROL_STATES = frozenset({"planned", "complete", "abandoned"})


_REQUIRED_CONTROL_FIELDS = (
    "logical_commit_id",
    "commit_kind",
    "step_run_id",
    "state",
    "plan_digest",
    "created_at",
)


def validate_control_rows(controls: pl.DataFrame) -> None:
    """Reject malformed journal state; each store domain validates owner identity."""
    if controls.is_empty():
        return
    if controls["store_sequence"].drop_nulls().is_duplicated().any():
        msg = "Two completed commits have the same store sequence number"
        raise StoreIntegrityError(msg)
    seen_ids: set[str] = set()
    for row in controls.iter_rows(named=True):
        state = row["state"]
        if state not in _CONTROL_STATES or any(
            row[name] is None for name in _REQUIRED_CONTROL_FIELDS
        ):
            msg = "Logical commit control rows are inconsistent"
            raise StoreIntegrityError(msg)
        cid = row["logical_commit_id"]
        if cid in seen_ids:
            msg = "Logical commit control rows are inconsistent"
            raise StoreIntegrityError(msg)
        seen_ids.add(cid)
        completed_at = row["completed_at"]
        abandon_reason = row["abandon_reason"]
        if (
            (state == "complete" and completed_at is None)
            or (state != "complete" and completed_at is not None)
            or (state == "complete") != (row["store_sequence"] is not None)
            or (state == "abandoned" and abandon_reason is None)
            or (state != "abandoned" and abandon_reason is not None)
        ):
            msg = "Logical commit control rows are inconsistent"
            raise StoreIntegrityError(msg)


def control_for(plan: LogicalEffect, controls: pl.DataFrame) -> dict[str, Any] | None:
    """Require an existing decision to bind this exact immutable plan."""
    if controls.is_empty():
        return None
    try:
        idx = controls["logical_commit_id"].to_list().index(plan.logical_commit_id)
    except ValueError:
        return None
    row = controls.row(idx, named=True)
    if (
        row["commit_kind"] != plan.commit_kind
        or row["step_run_id"] != plan.step_run_id
        or row["plan_digest"] != plan.plan_digest
        or row["recovery_batch_id"] != plan.recovery_batch_id
    ):
        msg = f"Control row disagrees with plan {plan.logical_commit_id}"
        raise StoreIntegrityError(msg)
    return row


def planned_control(plan: LogicalEffect) -> pl.DataFrame:
    """Construct the shared journal's initial invisible plan decision."""
    return pl.DataFrame(
        [
            {
                "logical_commit_id": plan.logical_commit_id,
                "commit_kind": plan.commit_kind,
                "step_run_id": plan.step_run_id,
                "recovery_batch_id": plan.recovery_batch_id,
                "state": "planned",
                "plan_digest": plan.plan_digest,
                "created_at": datetime.now(UTC),
                "completed_at": None,
                "store_sequence": None,
                "abandon_reason": None,
            }
        ],
        schema=LOGICAL_COMMITS_SCHEMA,
    )


def completing_controls(
    controls: pl.DataFrame, plans: Sequence[LogicalEffect]
) -> pl.DataFrame:
    """Return the controls as they will read once all the plans are complete."""
    completing = [plan.logical_commit_id for plan in plans]
    return controls.with_columns(
        state=pl.when(pl.col("logical_commit_id").is_in(completing))
        .then(pl.lit("complete"))
        .otherwise(pl.col("state"))
    )


def complete_controls(
    plans: Sequence[LogicalEffect],
    path: str,
    *,
    first_sequence: int,
    storage_options: dict[str, str],
) -> None:
    """Conditionally complete exactly these planned effects in one update.

    The plans get ``first_sequence`` and the numbers after it, in their order.
    """
    table = DeltaTable(path, storage_options=storage_options)
    completed_at = datetime.now(UTC).isoformat()
    numbers = " ".join(
        f"WHEN logical_commit_id = {_sql_text(plan.logical_commit_id)} THEN {number}"
        for number, plan in enumerate(plans, start=first_sequence)
    )
    metrics = table.update(
        predicate=" OR ".join(f"({_planned_row(plan)})" for plan in plans),
        updates={
            "state": "'complete'",
            "completed_at": f"CAST('{completed_at}' AS TIMESTAMP)",
            "store_sequence": f"CASE {numbers} END",
        },
    )
    if metrics.get("num_updated_rows") != len(plans):
        commits = ", ".join(plan.logical_commit_id for plan in plans)
        msg = f"Control completion was not conditional for {commits}"
        raise StoreIntegrityError(msg)


def _planned_row(plan: LogicalEffect) -> str:
    ownership = {
        "logical_commit_id": plan.logical_commit_id,
        "commit_kind": plan.commit_kind,
        "step_run_id": plan.step_run_id,
        "recovery_batch_id": plan.recovery_batch_id,
        "plan_digest": plan.plan_digest,
    }
    clauses = ["state = 'planned'"]
    for name, value in ownership.items():
        if value is None:
            clauses.append(f"{name} IS NULL")
        else:
            clauses.append(f"{name} = {_sql_text(value)}")
    return " AND ".join(clauses)


def _sql_text(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"
