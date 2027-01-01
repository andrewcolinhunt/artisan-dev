"""Explain why a step's units ran instead of reusing an earlier attempt."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

import polars as pl
from pydantic import BaseModel, ConfigDict, Field

from artisan.errors import OutcomeSelectionError
from artisan.schemas.composites.plan import ExecutionRecipe
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.cache_reuse import CACHE_REUSE_KEY, CacheReuse
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.orchestration.step_lifecycle import StepDisposition, StepStatus

if TYPE_CHECKING:
    from artisan.schemas.orchestration.step_state import StepState
    from artisan.storage.core.fixed_store_view import FixedStoreView


class ReuseExplanation(BaseModel):
    """Why one step's units ran, compared against the latest earlier attempt."""

    model_config = ConfigDict(extra="forbid")

    pipeline_run_id: str
    step_name: str
    step_number: int
    step_run_id: str
    operation: str
    cache_reuse: CacheReuse | None
    compared_pipeline_run_id: str | None = None
    compared_step_run_id: str | None = None
    software_changed: bool | None = None
    settings_changed: list[str] = Field(default_factory=list)
    inputs_changed: list[str] = Field(default_factory=list)
    note: str | None = None


@dataclass(frozen=True)
class _Attempt:
    """What one attempt's cache keys covered, by name."""

    software_digest: str | None
    settings: dict[str, Any]
    inputs: dict[str, list[tuple[str, ...]]]


def explain_reuse(
    delta_root: str | os.PathLike[str],
    pipeline_run_id: str,
    *,
    step_name: str | None = None,
    step_number: int | None = None,
    step_run_id: str | None = None,
    files_root: str | os.PathLike[str] | None = None,
    storage: StorageConfig | None = None,
) -> ReuseExplanation:
    """Explain why a step's units did not reuse an earlier attempt."""
    from artisan.orchestration.engine.retained_run_status import (
        started_at_by_attempt,
    )
    from artisan.storage.core.fixed_store_view import FixedStoreView
    from artisan.storage.core.step_history import read_step_history
    from artisan.storage.io.retained_store import open_configured_store

    if not pipeline_run_id or not pipeline_run_id.strip():
        msg = "Explain reuse requires an explicit pipeline run"
        raise OutcomeSelectionError(msg, field="pipeline_run_id")

    committer = open_configured_store(
        os.fspath(delta_root),
        files_root=None if files_root is None else os.fspath(files_root),
        storage=storage,
    )
    view = FixedStoreView(committer, committer.capture_snapshot())
    rows, attempts = read_step_history(view)
    selected = [
        state
        for state in attempts
        if state.pipeline_run_id == pipeline_run_id
        and step_name in (None, state.step_name)
        and step_number in (None, state.step_number)
        and step_run_id in (None, state.step_run_id)
    ]
    if not selected:
        msg = "No step of this run matches the selection"
        raise OutcomeSelectionError(msg, field="step_name")
    started = started_at_by_attempt(rows)
    state = max(
        selected, key=lambda item: started.get(item.step_run_id, item.timestamp)
    )
    recorded = state.metadata.get(CACHE_REUSE_KEY)
    cache_reuse = None if recorded is None else CacheReuse.model_validate(recorded)
    comparison = _comparison(view, state, attempts, started)
    return ReuseExplanation(
        pipeline_run_id=pipeline_run_id,
        step_name=state.step_name,
        step_number=state.step_number,
        step_run_id=state.step_run_id,
        operation=state.operation_class,
        cache_reuse=cache_reuse,
        **comparison,
    )


def _comparison(
    view: FixedStoreView,
    state: StepState,
    attempts: list[StepState],
    started: dict[str, Any],
) -> dict[str, Any]:
    recorded = state.metadata.get(CACHE_REUSE_KEY)
    if recorded is None:
        if state.status in {StepStatus.SUCCEEDED, StepStatus.PARTIAL} and (
            state.disposition == StepDisposition.CACHE_HIT
            or (state.reused_count is not None and state.reused_count > 0)
        ):
            origin = _reused_origin_attempt(view, state, started)
            result: dict[str, Any] = {"note": "Step reused as a whole from cache."}
            if origin is not None:
                result["compared_pipeline_run_id"], result["compared_step_run_id"] = (
                    origin
                )
            return result
        return {
            "note": "No reuse counts are stored: the step stopped before it "
            "looked for earlier results, or did not record per-unit reuse counts."
        }
    counts = CacheReuse.model_validate(recorded)
    if counts.searched_store:
        return {"note": "The curator searches the store, so it runs again each time."}
    if not counts.no_match:
        return {"note": "No unit ran for lack of a matching earlier result."}
    state_started = started.get(state.step_run_id, state.timestamp)
    earlier = [
        item
        for item in attempts
        if item.operation_class == state.operation_class
        and item.replay_of_execution_run_id is None
        and item.recipe_json is not None
        and started.get(item.step_run_id, item.timestamp) < state_started
    ]
    if not earlier:
        return {"note": "There is no earlier attempt of this operation."}
    same_name = [item for item in earlier if item.step_name == state.step_name]
    previous = max(
        same_name or earlier,
        key=lambda item: started.get(item.step_run_id, item.timestamp),
    )
    old, new = _attempt(view, previous), _attempt(view, state)
    settings = _changed(old.settings, new.settings)
    inputs = sorted(
        role
        for role in old.inputs.keys() | new.inputs.keys()
        if old.inputs.get(role) != new.inputs.get(role)
    )
    software = old.software_digest != new.software_digest
    note = None
    if not (settings or inputs or software):
        note = (
            "Settings, software and inputs match the earlier attempt, so it had "
            "no result to reuse, for example because its units failed."
        )
    return {
        "compared_pipeline_run_id": previous.pipeline_run_id,
        "compared_step_run_id": previous.step_run_id,
        "software_changed": software,
        "settings_changed": settings,
        "inputs_changed": inputs,
        "note": note,
    }


def _reused_origin_attempt(
    view: FixedStoreView,
    state: StepState,
    started: dict[str, Any],
) -> tuple[str, str] | None:
    """Resolve the origin (pipeline_run_id, step_run_id) for reused units."""
    reused_ids = (
        view.scan_raw(TablePath.UNITS)
        .filter(
            (pl.col("step_run_id") == state.step_run_id)
            & pl.col("reused_from_unit_id").is_not_null()
        )
        .select("reused_from_unit_id")
        .unique()
        .collect()["reused_from_unit_id"]
        .to_list()
    )
    if not reused_ids:
        return None
    origins = (
        view.scan_raw(TablePath.UNITS)
        .filter(pl.col("unit_id").is_in(reused_ids))
        .select("pipeline_run_id", "step_run_id")
        .unique()
        .collect()
        .rows()
    )
    if not origins:
        return None
    if len(origins) == 1:
        return str(origins[0][0]), str(origins[0][1])
    epoch = datetime.min.replace(tzinfo=UTC)
    latest = max(
        origins,
        key=lambda pair: (started.get(pair[1], epoch), pair[1]),
    )
    return str(latest[0]), str(latest[1])


def _attempt(view: FixedStoreView, state: StepState) -> _Attempt:
    from artisan.visualization.history import called_params, recipe_settings

    assert state.recipe_json is not None
    recipe = ExecutionRecipe.model_validate_json(state.recipe_json)
    units_df = (
        view.scan_raw(TablePath.UNITS)
        .filter(pl.col("step_run_id") == state.step_run_id)
        .sort("unit_index")
        .select("unit_id", "unit_index", "input_roles_json")
        .collect()
    )
    occ_df = (
        view.scan_raw(TablePath.PROVENANCE_OCCURRENCES)
        .filter(
            (pl.col("step_run_id") == state.step_run_id) & (pl.col("kind") == "input")
        )
        .sort("position")
        .select("unit_id", "role", "artifact_id")
        .collect()
    )
    occ_by_unit_role: dict[tuple[str, str], list[str]] = {}
    for uid, role, aid in occ_df.iter_rows():
        if role is not None:
            occ_by_unit_role.setdefault((uid, role), []).append(aid)

    inputs: dict[str, list[tuple[str, ...]]] = {}
    for uid, _idx, roles_json in units_df.iter_rows():
        for role in json.loads(roles_json):
            inputs.setdefault(role, []).append(
                tuple(occ_by_unit_role.get((uid, role), ()))
            )

    called = json.loads(called_params(recipe) or "[]")
    settings = {
        "params": json.loads(state.params_json),
        "called_params": {call["path"]: call["params"] for call in called},
        "other_settings": json.loads(recipe_settings(recipe)),
    }
    return _Attempt(state.software_digest, settings, inputs)


def _changed(old: dict[str, Any], new: dict[str, Any]) -> list[str]:
    """Name what differs: parameters by name, other settings by their section."""
    params = [f"params.{name}" for name in _keys(old["params"], new["params"])]
    called_old, called_new = old["called_params"], new["called_params"]
    called = [
        f"called_params.{path}.{name}"
        for path in _keys(called_old, called_new)
        for name in _keys(called_old.get(path, {}), called_new.get(path, {}))
    ]
    other = [
        f"other_settings.{name}"
        for name in _keys(old["other_settings"], new["other_settings"])
    ]
    return params + called + other


def _keys(old: dict[str, Any], new: dict[str, Any]) -> list[str]:
    return sorted(
        name
        for name in old.keys() | new.keys()
        if name not in old or name not in new or old[name] != new[name]
    )
