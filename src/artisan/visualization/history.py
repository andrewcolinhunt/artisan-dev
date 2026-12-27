"""One table of accepted outputs and the settings that produced them."""

from __future__ import annotations

import difflib
import json
import os
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import polars as pl
from pydantic_core import to_jsonable_python

from artisan.errors import ArtisanError, ErrorCode
from artisan.schemas.provenance.projection import AcceptedOccurrence

if TYPE_CHECKING:
    from artisan.schemas.composites.plan import DefinitionIdentity, ExecutionRecipe
    from artisan.schemas.execution.curator_admission import CuratorAdmission
    from artisan.schemas.execution.storage_config import StorageConfig
    from artisan.schemas.orchestration.step_state import StepState
    from artisan.schemas.provenance.projection import ProjectedOccurrence
    from artisan.storage.io.curator_plan import CuratorCommitPlan
    from artisan.storage.io.retained_read import RetainedReadSnapshot
    from artisan.storage.io.step_result_plan import StepResultPlan

_SCHEMA: dict[str, pl.DataType | type[pl.DataType]] = {
    "pipeline_run_id": pl.String,
    "run_name": pl.String,
    "step_number": pl.Int32,
    "step_name": pl.String,
    "step_run_id": pl.String,
    "operation": pl.String,
    "params": pl.String,
    "called_params": pl.String,
    "other_settings": pl.String,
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

    ``params``, ``called_params`` and ``other_settings`` hold settings as
    recorded, so their names can differ between versions of an operation.
    Compare all three before calling two settings equal. They do not cover
    installed software. Redacted values stay redacted.

    Args:
        store: Delta root of one store.
        pipeline_run_id: Exact run ID.
        run_name: Pipeline name given to the run. Replays have none.
        operation: Full import path or class name.
        step_name: Exact step name.
        artifact_type: Artifact type of the outputs.
        artifact_ids: Artifact IDs of the outputs.
        params: Required values of the step's own top-level parameters. Numbers
            match by value, and booleans match only booleans. A nested value
            must be complete, as recorded: a model such as ``Criterion`` is
            recorded with every field, so a partial dictionary matches nothing.
        files_root: Managed carrier root. Local stores default to sibling files.
        storage: Storage configuration for the store.

    Returns:
        One row per run, step, role and artifact, with columns
        ``pipeline_run_id``, ``run_name``, ``step_number``, ``step_name``,
        ``step_run_id``, ``operation``, ``params`` (JSON text of the step's own
        parameters), ``called_params`` (JSON text listing each inner call's
        ``path``, ``operation`` and fixed ``params``; null without inner
        calls), ``other_settings`` (JSON text of every other recorded setting
        of the step and its calls, such as versions, tools and grouping),
        ``role``, ``artifact_type``, ``artifact_id``, ``produced`` (False when
        the step passed an input through; True for a stored artifact that a
        custom curator returned without receiving it), ``reused_from`` (the run that first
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
        names = {
            state.pipeline_run_id: state.run_name
            for state in attempts
            if state.run_name is not None
        }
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
            steps = _steps_with_params(steps, to_jsonable_python(dict(params)))
        run_of = {state.step_run_id: state.pipeline_run_id for state in attempts}
        rows = [
            row for state in steps for row in _step_rows(read, state, names, run_of)
        ]
    frame = pl.DataFrame(rows, schema=_SCHEMA)
    if artifact_type is not None:
        frame = frame.filter(pl.col("artifact_type") == artifact_type)
    if artifact_ids is not None:
        frame = frame.filter(pl.col("artifact_id").is_in(artifact_ids))
    return frame.sort("pipeline_run_id", "step_number", "role", "artifact_id")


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
    if isinstance(recorded, dict) and isinstance(wanted, dict):
        return recorded.keys() == wanted.keys() and all(
            _same_value(value, wanted[key]) for key, value in recorded.items()
        )
    if isinstance(recorded, list) and isinstance(wanted, list):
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
    from artisan.storage.io.curator_admission import read_curator_admission
    from artisan.storage.io.curator_plan import CuratorCommitPlan
    from artisan.storage.io.step_result_plan import StepResultPlan

    if state.status not in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}:
        return
    source = _accepted_source(read, state)
    if isinstance(source, CuratorCommitPlan):
        admission = read_curator_admission(
            source.admission,
            delta_root=read.committer.delta_root,
            fs=read.committer.fs,
        )
        called = None
        settings = _curator_settings(admission)
        outputs = _curator_outputs(read, state, source, admission)
    else:
        plan = read.completed_control_plan(f"step_result:{state.step_run_id}")
        assert isinstance(plan, StepResultPlan)
        called = called_params(plan.admission.recipe)
        settings = creator_settings(plan.admission.recipe)
        outputs = _creator_outputs(read, state, source)
    step = {
        "pipeline_run_id": state.pipeline_run_id,
        "run_name": names.get(state.pipeline_run_id),
        "step_number": state.step_number,
        "step_name": state.step_name,
        "step_run_id": state.step_run_id,
        "operation": state.operation_class,
        "params": state.params_json,
        "called_params": called,
        "other_settings": settings,
        "finished_at": state.timestamp,
    }
    rows: dict[tuple[str, str], dict[str, Any]] = {}
    for output in outputs:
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


def _curator_outputs(
    read: RetainedReadSnapshot,
    state: StepState,
    source: CuratorCommitPlan,
    admission: CuratorAdmission,
) -> Iterator[_Output]:
    from artisan.orchestration.engine.retained_artifact_query import _source_exports

    inputs = {
        member.artifact_id for role in admission.inputs for member in role.members
    }
    for _, role, item in _source_exports(read, state, source):
        yield _Output(role, item, source.step_run_id, item.artifact_id not in inputs)


def _creator_outputs(
    read: RetainedReadSnapshot, state: StepState, source: StepResultPlan
) -> Iterator[_Output]:
    from artisan.orchestration.engine.retained_artifact_query import _source_exports

    deliveries = {
        receipt.delivery.delivery_id: (
            receipt.delivery.attempt.assignment.step_run_id,
            read.projection_metadata(receipt).boundary_addresses(),
        )
        for receipt in source.selected_receipts
    }
    for reference, role, item in _source_exports(read, state, source):
        assert isinstance(reference, AcceptedOccurrence)
        executed_by, passed_through = deliveries[reference.delivery_id]
        yield _Output(role, item, executed_by, item.address not in passed_through)


def creator_settings(recipe: ExecutionRecipe) -> str:
    """Serialize everything the recipe's cache identity covers but parameters.

    ``params`` and ``called_params`` hold the parameters left out here.
    """
    return _settings_json(
        _without_keys(
            recipe.model_dump(mode="json"), {"params_json", "fixed_params_json"}
        )
    )


def _curator_settings(admission: CuratorAdmission) -> str:
    """Serialize the curator's definition, or its version when none was recorded."""
    if admission.definition is None:
        return _settings_json({"version": admission.operation_version})
    # The digest covers parameters before redaction, which ``params`` shows.
    return _settings_json(
        admission.definition.model_dump(mode="json", exclude={"params_digest"})
    )


def _without_keys(value: Any, names: set[str]) -> Any:
    if isinstance(value, list):
        return [_without_keys(item, names) for item in value]
    if not isinstance(value, dict):
        return value
    return {
        key: _without_keys(item, names)
        for key, item in value.items()
        if key not in names
    }


def _settings_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"))


def called_params(recipe: ExecutionRecipe) -> str | None:
    calls = list(_inner_calls(recipe, ()))
    return _settings_json(calls) if calls else None


def _inner_calls(
    recipe: ExecutionRecipe, parents: tuple[str, ...]
) -> Iterator[dict[str, Any]]:
    """Describe composite calls and configured calls, including nested ones."""
    for call in recipe.calls:
        path = (*parents, call.name)
        yield _call_entry(path, call.recipe.definition, call.recipe.params_json)
        yield from _inner_calls(call.recipe, path)
    for called in recipe.called_operations:
        path = (*parents, called.key)
        # The parent can supply any unfixed field on each call.
        yield _call_entry(path, called.definition, called.fixed_params_json)
        if called.composite_recipe is not None:
            yield from _inner_calls(called.composite_recipe, path)


def _call_entry(
    path: tuple[str, ...], definition: DefinitionIdentity, params_json: str
) -> dict[str, Any]:
    return {
        "path": "/".join(path),
        "operation": f"{definition.module}.{definition.qualname}",
        "params": json.loads(params_json),
    }
