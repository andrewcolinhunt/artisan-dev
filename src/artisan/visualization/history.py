"""One table of accepted outputs and the settings that produced them."""

from __future__ import annotations

import difflib
import json
import os
from collections.abc import Iterator, Mapping
from typing import TYPE_CHECKING, Any

import polars as pl
from pydantic_core import to_jsonable_python

from artisan.errors import ArtisanError, ErrorCode, StoreIntegrityError
from artisan.schemas.composites.plan import DefinitionIdentity, ExecutionRecipe
from artisan.schemas.enums import TablePath
from artisan.schemas.orchestration.step_lifecycle import StepStatus

if TYPE_CHECKING:
    from artisan.schemas.execution.storage_config import StorageConfig
    from artisan.schemas.orchestration.step_state import StepState
    from artisan.storage.core.fixed_store_view import FixedStoreView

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
    "reused_from_step_number": pl.Int32,
    "finished_at": pl.Datetime("us", "UTC"),
}


def read_history(
    store: str | os.PathLike[str],
    *,
    pipeline_run_id: str | None = None,
    run_name: str | None = None,
    operation: str | None = None,
    step_name: str | None = None,
    all_steps: bool = False,
    artifact_type: str | None = None,
    artifact_ids: list[str] | None = None,
    params: Mapping[str, Any] | None = None,
    files_root: str | os.PathLike[str] | None = None,
    storage: StorageConfig | None = None,
) -> pl.DataFrame:
    """List the accepted outputs of every run with the settings behind them.

    Reads the latest attempt at each logical step position across all runs (or
    a filtered subset) and returns one row per accepted ``(pipeline_run_id,
    step_number, role, artifact_id)`` export.

    Args:
        store: Path to the store's Delta Lake root directory.
        pipeline_run_id: Restrict rows to this exact pipeline run ID.
        run_name: Restrict rows to runs recorded with this pipeline name.
        operation: Restrict rows to steps matching this operation identifier.
            Accepts the CamelCase class name (e.g. ``"DataTransformer"``),
            the registered snake_case name (e.g. ``"data_transformer"``), or
            the full ``module.ClassName`` path.
        step_name: Restrict rows to steps with this step name. Selects each
            matching run's highest current ``step_number`` with this name
            unless ``all_steps=True``.
        all_steps: When True, include all current positions matching
            ``step_name`` in each run instead of only the highest
            ``step_number``.
        artifact_type: Restrict rows to exported artifacts of this type.
        artifact_ids: Restrict rows to these artifact IDs.
        params: Restrict rows to steps whose recorded parameters match every
            key/value pair in this mapping.
        files_root: Managed carrier root; required for nonlocal/custom storage.
        storage: Filesystem and storage options; local by default.

    Returns:
        Polars DataFrame sorted by ``("pipeline_run_id", "step_number", "role",
        "artifact_id")`` with columns:

        - ``pipeline_run_id`` (``String``): Pipeline run identifier.
        - ``run_name`` (``String``): Pipeline name recorded for the run, if any.
        - ``step_number`` (``Int32``): Logical step position in the run.
        - ``step_name`` (``String``): Human-readable step name.
        - ``step_run_id`` (``String``): Accepted step attempt identifier.
        - ``operation`` (``String``): Full ``module.ClassName`` of the step's
          operation or composite.
        - ``params`` (``String``): JSON-encoded top-level step parameters.
        - ``called_params`` (``String``): JSON-encoded parameters of nested
          composite or configured child calls, or null if none.
        - ``other_settings`` (``String``): JSON-encoded non-parameter recipe
          settings included in cache identity.
        - ``role`` (``String``): Output role under which the artifact was
          exported.
        - ``artifact_type`` (``String``): Artifact type key.
        - ``artifact_id`` (``String``): Content-addressed artifact identifier.
        - ``produced`` (``Boolean``): True if the step created the artifact,
          False if it passed through an existing boundary artifact.
        - ``reused_from`` (``String``): Origin ``pipeline_run_id`` when the
          unit was satisfied via cache hit (including same-run reuse), or null
          when freshly executed.
        - ``reused_from_step_number`` (``Int32``): Origin ``step_number`` when
          the unit was satisfied via cache hit, or null when freshly executed.
        - ``finished_at`` (``Datetime("us", "UTC")``): Step completion
          timestamp.

    Raises:
        ArtisanError: If ``params`` names a parameter not recorded by any step
            matching the other filters.
        StoreIntegrityError: If a completed step lacks a persisted recipe or a
            reused unit references a missing origin unit.
    """
    from artisan.storage.core.fixed_store_view import FixedStoreView
    from artisan.storage.core.step_history import read_step_history
    from artisan.storage.io.retained_store import open_configured_store

    committer = open_configured_store(
        os.fspath(store),
        files_root=None if files_root is None else os.fspath(files_root),
        storage=storage,
    )
    view = FixedStoreView(committer, committer.capture_snapshot())
    _, attempts = read_step_history(view)
    names = {
        state.pipeline_run_id: state.run_name
        for state in attempts
        if state.run_name is not None
    }
    steps = _select_steps(
        attempts,
        names,
        pipeline_run_id=pipeline_run_id,
        run_name=run_name,
        step_name=step_name,
        all_steps=all_steps,
        operation=operation,
    )
    if params:
        steps = _steps_with_params(steps, to_jsonable_python(dict(params)))

    # Map unit_id -> (pipeline_run_id, step_number) for reuse attribution in one scan.
    units_origin: dict[str, tuple[str, int]] = {
        uid: (origin_run_id, int(origin_step_num))
        for uid, origin_run_id, origin_step_num in (
            view.scan_raw(TablePath.UNITS)
            .select("unit_id", "pipeline_run_id", "step_number")
            .collect()
            .iter_rows()
        )
    }
    rows = [
        row for state in steps for row in _step_rows(view, state, names, units_origin)
    ]
    frame = pl.DataFrame(rows, schema=_SCHEMA)
    if artifact_type is not None:
        frame = frame.filter(pl.col("artifact_type") == artifact_type)
    if artifact_ids is not None:
        frame = frame.filter(pl.col("artifact_id").is_in(artifact_ids))
    return frame.sort("pipeline_run_id", "step_number", "role", "artifact_id")


def _matches_operation(state: StepState, operation: str | None) -> bool:
    """Match an operation filter against full path, class name, or registered name."""
    if operation is None:
        return True
    if operation in (
        state.operation_class,
        state.operation_class.rsplit(".", 1)[-1],
    ):
        return True
    if state.recipe_json:
        try:
            definition = json.loads(state.recipe_json).get("definition")
        except (ValueError, TypeError):
            definition = None
        if isinstance(definition, dict) and definition.get("name") == operation:
            return True
    return False


def _select_steps(
    attempts: list[StepState],
    names: Mapping[str, str],
    *,
    pipeline_run_id: str | None,
    run_name: str | None,
    step_name: str | None,
    all_steps: bool,
    operation: str | None,
) -> list[StepState]:
    from artisan.storage.core.step_history import (
        latest_steps_by_position,
        select_named_step,
    )

    runs: dict[str, list[StepState]] = {}
    for state in attempts:
        runs.setdefault(state.pipeline_run_id, []).append(state)
    selected: list[StepState] = []
    for run_id, run_attempts in runs.items():
        if pipeline_run_id not in (None, run_id):
            continue
        if run_name not in (None, names.get(run_id)):
            continue
        run_states = latest_steps_by_position(run_attempts)
        if step_name is not None:
            if all_steps:
                run_states = [s for s in run_states if s.step_name == step_name]
            else:
                highest = select_named_step(run_states, step_name)
                run_states = [highest] if highest is not None else []
        selected.extend(s for s in run_states if _matches_operation(s, operation))
    return selected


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
    view: FixedStoreView,
    state: StepState,
    names: Mapping[str, str],
    units_origin: Mapping[str, tuple[str, int]],
) -> Iterator[dict[str, Any]]:
    """Yield one row per role and artifact of a successfully finished step."""
    if state.status not in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}:
        return
    if not state.recipe_json:
        msg = f"Completed step {state.step_run_id} lacks a persisted ExecutionRecipe"
        raise StoreIntegrityError(msg)
    recipe = ExecutionRecipe.model_validate_json(state.recipe_json)
    step = {
        "pipeline_run_id": state.pipeline_run_id,
        "run_name": names.get(state.pipeline_run_id),
        "step_number": state.step_number,
        "step_name": state.step_name,
        "step_run_id": state.step_run_id,
        "operation": state.operation_class,
        "params": state.params_json,
        "called_params": called_params(recipe),
        "other_settings": recipe_settings(recipe),
        "finished_at": state.timestamp,
    }
    settled_units = (
        view.scan_raw(TablePath.UNITS)
        .filter(
            (pl.col("step_run_id") == state.step_run_id)
            & pl.col("status").is_in(["completed", "reused"])
        )
        .select("unit_id", "unit_index", "reused_from_unit_id")
        .collect()
    )
    if settled_units.is_empty():
        return
    reused_by_unit = {
        uid: origin_uid for uid, _uidx, origin_uid in settled_units.iter_rows()
    }
    unit_ids = list(reused_by_unit)
    occ_df = (
        view.scan_raw(TablePath.PROVENANCE_OCCURRENCES)
        .filter(pl.col("unit_id").is_in(unit_ids))
        .select(
            "unit_id", "kind", "role", "occurrence_key", "artifact_id", "artifact_type"
        )
        .collect()
        .join(settled_units.select("unit_id", "unit_index"), on="unit_id", how="inner")
        .sort("unit_index", "occurrence_key")
    )
    boundary_keys = {
        (uid, okey)
        for uid, kind, _role, okey, _aid, _atype, _uidx in occ_df.iter_rows()
        if kind in {"input", "context"}
    }
    rows: dict[tuple[str, str], dict[str, Any]] = {}
    for uid, kind, role, okey, artifact_id, artifact_type, _uidx in occ_df.iter_rows():
        if kind != "output" or role is None:
            continue
        origin_uid = reused_by_unit[uid]
        if origin_uid is None:
            reused_from: str | None = None
            reused_from_step_number: int | None = None
        else:
            origin = units_origin.get(origin_uid)
            if origin is None:
                msg = f"Reused unit {uid} references missing origin unit {origin_uid}"
                raise StoreIntegrityError(msg)
            reused_from, reused_from_step_number = origin
        produced = (uid, okey) not in boundary_keys
        key = (role, artifact_id)
        row = rows.get(key)
        if row is None:
            rows[key] = step | {
                "role": role,
                "artifact_type": artifact_type,
                "artifact_id": artifact_id,
                "produced": produced,
                "reused_from": reused_from,
                "reused_from_step_number": reused_from_step_number,
            }
            continue
        row["produced"] = row["produced"] or produced
        if reused_from is None:
            row["reused_from"] = None
            row["reused_from_step_number"] = None
    yield from rows.values()


def recipe_settings(recipe: ExecutionRecipe) -> str:
    """Serialize everything the recipe's cache identity covers but parameters."""
    return _settings_json(
        _without_keys(
            recipe.model_dump(mode="json"), {"params_json", "fixed_params_json"}
        )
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
