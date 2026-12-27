"""One table of accepted outputs and the settings that produced them."""

from __future__ import annotations

import difflib
import json
import os
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import polars as pl

from artisan.errors import ArtisanError, ErrorCode

if TYPE_CHECKING:
    from artisan.schemas.composites.plan import ExecutionRecipe, RoleBinding
    from artisan.schemas.execution.storage_config import StorageConfig
    from artisan.schemas.orchestration.step_state import StepState
    from artisan.schemas.provenance.projection import ProjectedOccurrence
    from artisan.storage.io.retained_read import RetainedReadSnapshot

_SCHEMA: dict[str, pl.DataType | type[pl.DataType]] = {
    "pipeline_run_id": pl.String,
    "run_name": pl.String,
    "step_number": pl.Int32,
    "step_name": pl.String,
    "step_run_id": pl.String,
    "operation": pl.String,
    "params": pl.String,
    "called_params": pl.String,
    "role": pl.String,
    "artifact_type": pl.String,
    "artifact_id": pl.String,
    "produced": pl.Boolean,
    "reused_from": pl.String,
    "finished_at": pl.Datetime("us", "UTC"),
}


@dataclass(frozen=True)
class _Output:
    """One accepted output and the step attempt that first executed it."""

    role: str
    item: ProjectedOccurrence
    executed_by: str
    produced: bool


def read_history(
    store: str | os.PathLike[str],
    *,
    pipeline_run_id: str | None = None,
    run_name: str | None = None,
    operation: str | None = None,
    step_name: str | None = None,
    artifact_type: str | None = None,
    artifact_ids: list[str] | None = None,
    params: Mapping[str, Any] | None = None,
    files_root: str | None = None,
    storage: StorageConfig | None = None,
) -> pl.DataFrame:
    """List the accepted outputs of every run with the settings behind them.

    Each run contributes the current attempt at each of its steps, so content
    that several runs produced appears once for each. Steps that are not
    finished successfully add no rows. Filters combine with AND.

    ``params`` and ``called_params`` hold settings as recorded, so their names
    can differ between versions of an operation. Redacted values stay redacted.

    Args:
        store: Delta root of one store.
        pipeline_run_id: Exact run ID.
        run_name: Pipeline name given to the run. Replays have none.
        operation: Full import path or class name.
        step_name: Exact step name.
        artifact_type: Artifact type of the outputs.
        artifact_ids: Artifact IDs of the outputs.
        params: Required values of the step's own top-level parameters. Numbers
            match by value, and booleans match only booleans.
        files_root: Managed carrier root. Local stores default to sibling files.
        storage: Storage configuration for the store.

    Returns:
        One row per run, step, role and artifact, with columns
        ``pipeline_run_id``, ``run_name``, ``step_number``, ``step_name``,
        ``step_run_id``, ``operation``, ``params`` (JSON text of the step's own
        parameters), ``called_params`` (JSON text listing each inner call's
        ``path``, ``operation`` and ``params``; null without inner calls),
        ``role``, ``artifact_type``, ``artifact_id``, ``produced`` (False when
        the step passed an input through), ``reused_from`` (the run that first
        executed it, null if this run did) and ``finished_at``.

    Raises:
        ArtisanError: A name in ``params`` that no step matching the other step
            filters records.
        StoreIntegrityError: Required evidence is missing or inconsistent.
    """
    from artisan.storage.core.step_history import read_step_history
    from artisan.storage.io.retained_store import open_configured_store

    committer = open_configured_store(
        os.fspath(store), files_root=files_root, storage=storage
    )
    with committer._read_snapshot() as read:
        _, attempts = read_step_history(read)
        names = _run_names(attempts)
        steps = [
            state
            for state in _current_steps(attempts)
            if pipeline_run_id in (None, state.pipeline_run_id)
            and run_name in (None, names.get(state.pipeline_run_id))
            and step_name in (None, state.step_name)
            and operation
            in (None, state.operation_class, state.operation_class.rsplit(".", 1)[-1])
        ]
        if params:
            steps = _steps_with_params(steps, params)
        run_of = {state.step_run_id: state.pipeline_run_id for state in attempts}
        rows = [row for state in steps for row in _step_rows(read, state, names, run_of)]
    frame = pl.DataFrame(rows, schema=_SCHEMA)
    if artifact_type is not None:
        frame = frame.filter(pl.col("artifact_type") == artifact_type)
    if artifact_ids is not None:
        frame = frame.filter(pl.col("artifact_id").is_in(artifact_ids))
    return frame.sort("pipeline_run_id", "step_number", "role", "artifact_id")


def _run_names(attempts: list[StepState]) -> dict[str, str]:
    return {
        state.pipeline_run_id: name
        for state in attempts
        if (name := json.loads(state.compute_options_json).get("pipeline_name"))
    }


def _current_steps(attempts: list[StepState]) -> list[StepState]:
    from artisan.storage.core.step_history import latest_steps_by_position

    runs: dict[str, list[StepState]] = {}
    for state in attempts:
        runs.setdefault(state.pipeline_run_id, []).append(state)
    return [step for run in runs.values() for step in latest_steps_by_position(run)]


def _steps_with_params(
    steps: list[StepState], wanted: Mapping[str, Any]
) -> list[StepState]:
    recorded = [(state, json.loads(state.params_json)) for state in steps]
    known = {name for _, values in recorded for name in values}
    for name in wanted:
        if name not in known:
            raise ArtisanError(
                ErrorCode.PARAM_TYPE_MISMATCH,
                f"No step matching the other filters records a parameter named {name!r}",
                error_type="validation",
                field=f"params.{name}",
                suggestions=difflib.get_close_matches(name, known),
                recovery_hint="CHECK_INPUT",
            )
    return [
        state
        for state, values in recorded
        if all(
            name in values and _same_value(values[name], value)
            for name, value in wanted.items()
        )
    ]


def _same_value(recorded: Any, wanted: Any) -> bool:
    if isinstance(recorded, bool) or isinstance(wanted, bool):
        return recorded is wanted
    if isinstance(recorded, dict) and isinstance(wanted, Mapping):
        return recorded.keys() == wanted.keys() and all(
            _same_value(value, wanted[key]) for key, value in recorded.items()
        )
    if isinstance(recorded, list) and isinstance(wanted, (list, tuple)):
        return len(recorded) == len(wanted) and all(map(_same_value, recorded, wanted))
    return bool(recorded == wanted)


def _step_rows(
    read: RetainedReadSnapshot,
    state: StepState,
    names: Mapping[str, str],
    run_of: Mapping[str, str],
) -> Iterator[dict[str, Any]]:
    """Yield one row per role and artifact of a successfully finished step."""
    from artisan.orchestration.engine.retained_artifact_query import _accepted_source
    from artisan.schemas.orchestration.step_lifecycle import StepStatus
    from artisan.storage.io.step_result_plan import StepResultPlan

    if state.status not in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}:
        return
    source = _accepted_source(read, state)
    plan = read.completed_control_plan(f"step_result:{state.step_run_id}")
    step = {
        "pipeline_run_id": state.pipeline_run_id,
        "run_name": names.get(state.pipeline_run_id),
        "step_number": state.step_number,
        "step_name": state.step_name,
        "step_run_id": state.step_run_id,
        "operation": state.operation_class,
        "params": state.params_json,
        "called_params": (
            _called_params(plan.admission.recipe)
            if isinstance(plan, StepResultPlan)
            else None
        ),
        "finished_at": state.timestamp,
    }
    rows: dict[tuple[str, str], dict[str, Any]] = {}
    for output in _accepted_outputs(read, source):
        executed_in = run_of[output.executed_by]
        reused_from = None if executed_in == state.pipeline_run_id else executed_in
        key = output.role, output.item.artifact_id
        row = rows.get(key)
        if row is None:
            rows[key] = step | {
                "role": output.role,
                "artifact_type": output.item.artifact_type,
                "artifact_id": output.item.artifact_id,
                "produced": output.produced,
                "reused_from": reused_from,
            }
            continue
        # Equal content from several units: this run's own work takes priority.
        row["produced"] = row["produced"] or output.produced
        if reused_from is None:
            row["reused_from"] = None
    yield from rows.values()


def _accepted_outputs(read: RetainedReadSnapshot, source: Any) -> Iterator[_Output]:
    """List the outputs of an original curator completion or creator selection."""
    from artisan.storage.io.curator_admission import read_curator_admission
    from artisan.storage.io.curator_plan import CuratorCommitPlan

    if isinstance(source, CuratorCommitPlan):
        admission = read_curator_admission(
            source.admission,
            delta_root=read.committer.delta_root,
            fs=read.committer.fs,
        )
        inputs = {
            member.artifact_id for role in admission.inputs for member in role.members
        }
        items = {
            member.occurrence.address: member.occurrence
            for member in source.projection.occurrences
        }
        for group in source.projection.outputs:
            for address in group.occurrences:
                item = items[address]
                yield _Output(
                    group.role,
                    item,
                    source.step_run_id,
                    item.artifact_id not in inputs,
                )
        return
    for receipt in source.selected_receipts:
        projection = read.projection_metadata(receipt)
        passed_through = projection.boundary_addresses()
        items = {item.address: item for item in projection.occurrences}
        for group in projection.exports:
            for address in group.occurrences:
                yield _Output(
                    group.role,
                    items[address],
                    receipt.delivery.attempt.assignment.step_run_id,
                    address not in passed_through,
                )


def _called_params(recipe: ExecutionRecipe) -> str | None:
    calls = list(_inner_calls(recipe, ()))
    if not calls:
        return None
    return json.dumps(calls, sort_keys=True, separators=(",", ":"))


def _inner_calls(
    recipe: ExecutionRecipe, parents: tuple[str, ...]
) -> Iterator[dict[str, Any]]:
    """Describe composite calls and configured calls, including nested ones."""
    for call in recipe.calls:
        path = (*parents, call.name)
        definition = call.recipe.definition
        yield _call_entry(
            path,
            f"{definition.module}.{definition.qualname}",
            json.loads(call.recipe.params_json),
            call.inputs,
        )
        yield from _inner_calls(call.recipe, path)
    for called in recipe.called_operations:
        path = (*parents, called.key)
        yield _call_entry(
            path,
            f"{called.definition.module}.{called.definition.qualname}",
            json.loads(called.defaults_json) | json.loads(called.fixed_params_json),
            called.default_inputs,
        )
        if called.composite_recipe is not None:
            yield from _inner_calls(called.composite_recipe, path)


def _call_entry(
    path: tuple[str, ...],
    operation: str,
    params: dict[str, Any],
    inputs: tuple[RoleBinding, ...],
) -> dict[str, Any]:
    entry = {"path": "/".join(path), "operation": operation, "params": params}
    constants = {
        binding.role: [item.artifact_id for item in binding.constants]
        for binding in inputs
        if binding.constants is not None
    }
    return entry | {"constants": constants} if constants else entry
