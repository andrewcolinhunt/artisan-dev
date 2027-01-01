"""Call-owned metadata selection shared by inspection and graph readers."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

import polars as pl

from artisan.errors import OutcomeSelectionError, StoreIntegrityError
from artisan.orchestration.engine.retained_artifact_query import _references_for_states
from artisan.schemas.enums import TablePath
from artisan.schemas.orchestration.step_state import StepState
from artisan.storage.core.fixed_store_view import FixedStoreView
from artisan.storage.core.step_history import (
    read_step_history,
    select_current_steps,
    select_named_step,
)
from artisan.storage.core.table_schemas import get_physical_schema_for_path
from artisan.storage.io.retained_commit import RetainedCommitter


@contextmanager
def read_view(committer: RetainedCommitter) -> Iterator[FixedStoreView]:
    """Capture one top-down pinned store view for a single inspection call."""
    yield FixedStoreView(committer, committer.capture_snapshot())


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
    """Resolve one step attempt from run plus name, number, and/or exact attempt ID."""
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
    view: FixedStoreView,
    table: str,
    artifact_ids: set[str],
    *,
    columns: list[str] | None = None,
) -> pl.DataFrame:
    """Read selected rows from a pinned table version without hydrating carriers."""
    schema = get_physical_schema_for_path(table)
    if not artifact_ids:
        if columns is not None:
            selected = list(dict.fromkeys(["artifact_id", *columns]))
            return pl.DataFrame(schema={c: schema[c] for c in selected})
        return pl.DataFrame(schema=schema)
    scan = view.scan(table).filter(pl.col("artifact_id").is_in(sorted(artifact_ids)))
    if columns is not None:
        selected = list(dict.fromkeys(["artifact_id", *columns]))
        scan = scan.select(selected)
    rows = scan.collect()
    if rows.height != len(artifact_ids) or set(rows["artifact_id"]) != artifact_ids:
        msg = "Selected artifacts have missing or duplicate registered rows"
        raise StoreIntegrityError(msg)
    return rows


def artifact_membership(
    view: FixedStoreView,
    *,
    pipeline_run_id: str | None = None,
    step_run_id: str | None = None,
    step_number: int | None = None,
    step_name: str | None = None,
    all_steps: bool = False,
    role: str | None = None,
    artifact_type: str | None = None,
) -> pl.DataFrame:
    """Select output metadata or global committed origins without content reads."""
    if pipeline_run_id is None and step_run_id is None:
        index = view.scan(TablePath.ARTIFACT_INDEX)
        if step_number is not None:
            index = index.filter(pl.col("origin_step_number") == step_number)
        if artifact_type is not None:
            index = index.filter(pl.col("artifact_type") == artifact_type)
        return index.select(
            "artifact_id",
            "artifact_type",
            "origin_step_number",
            pl.col("origin_step_number").alias("current_step_number"),
        ).collect()
    _, attempts = read_step_history(view)
    states = select_attempts(
        attempts,
        pipeline_run_id=pipeline_run_id,
        step_run_id=step_run_id,
        step_number=step_number,
    )
    if step_name is not None:
        if step_run_id is not None and states and states[0].step_name != step_name:
            msg = "Step attempt does not match the selected step name"
            raise ValueError(msg)
        if step_number is None and step_run_id is None and not all_steps:
            selected_state = select_named_step(states, step_name)
            states = [selected_state] if selected_state is not None else []
        else:
            states = [state for state in states if state.step_name == step_name]
    resolved_run_id = pipeline_run_id or (states[0].pipeline_run_id if states else "")
    if role is None:
        references = _references_for_states(
            view,
            states,
            pipeline_run_id=resolved_run_id,
            artifact_type=artifact_type,
        )
    else:
        from artisan.orchestration.engine.retained_artifact_query import (
            _references,
            _step_output_rows,
        )
        from artisan.schemas.orchestration.step_lifecycle import StepStatus

        usable = [
            state
            for state in states
            if state.status in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}
        ]
        if not usable:
            references = []
        else:
            step_num_by_run = {state.step_run_id: state.step_number for state in usable}
            exports = _step_output_rows(
                view, list(step_num_by_run), role=role, artifact_type=artifact_type
            )
            if exports.is_empty():
                references = []
            else:
                selected: dict[tuple[int, str], str] = {}
                for srid, _export_role, artifact_id, kind in exports.iter_rows():
                    key = (step_num_by_run[srid], artifact_id)
                    if key in selected and selected[key] != kind:
                        msg = "Exported content has conflicting artifact types"
                        raise StoreIntegrityError(msg)
                    selected[key] = kind
                references = _references(view, selected, resolved_run_id)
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
