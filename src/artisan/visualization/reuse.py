"""Explain why a step's units ran instead of reusing an earlier attempt."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from pydantic import BaseModel, ConfigDict, Field

from artisan.errors import OutcomeSelectionError
from artisan.schemas.execution.cache_reuse import CACHE_REUSE_KEY, CacheReuse
from artisan.schemas.execution.step_admission import ADMISSION_DIGEST
from artisan.schemas.execution.storage_config import StorageConfig

if TYPE_CHECKING:
    from artisan.schemas.orchestration.step_state import StepState
    from artisan.storage.io.retained_read import RetainedReadSnapshot


class ReuseExplanation(BaseModel):
    """Why one step's units ran, compared against the latest earlier attempt.

    Attributes:
        pipeline_run_id: Pipeline run containing the inspected step.
        step_name: Name of the inspected step.
        step_number: Position of the inspected step within the run.
        step_run_id: Exact step attempt identifier.
        operation: Operation class recorded on the step attempt.
        cache_reuse: Per-unit reuse counts recorded for the step, or None when
            the step was reused as a whole or stopped before cache lookup.
        compared_pipeline_run_id: Earlier run compared against, or None.
        compared_step_run_id: Earlier step attempt compared against, or None.
        software_changed: Whether the recorded software digest changed, or None.
        settings_changed: Sorted names of parameters or settings that differed.
        inputs_changed: Sorted input role names whose bound artifact IDs differed.
        note: Explanation when no comparison applies or inputs/settings matched.
    """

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
    """What one creator attempt's cache keys covered, by name."""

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
    files_root: str | None = None,
    storage: StorageConfig | None = None,
) -> ReuseExplanation:
    """Explain why a step's units did not reuse an earlier attempt.

    Names changed settings, input roles, and software changes without exposing
    raw parameter values. When no step selector is supplied, inspects the most
    recently started step attempt in ``pipeline_run_id``.

    Args:
        delta_root: Delta Lake root path of the store.
        pipeline_run_id: Pipeline run containing the step to explain.
        step_name: Optional step name filter.
        step_number: Optional step number filter.
        step_run_id: Optional exact step attempt identifier.
        files_root: Managed carrier root. Local stores default to sibling files.
        storage: Storage configuration for the store.

    Returns:
        Structured explanation naming any software, setting, or input-role
        differences relative to the latest earlier attempt of the same operation.

    Raises:
        OutcomeSelectionError: If ``pipeline_run_id`` is empty or no step of
            the run matches the selection.
    """
    from artisan.orchestration.engine.retained_run_status import (
        started_at_by_attempt,
    )
    from artisan.storage.core.step_history import read_step_history
    from artisan.storage.io.retained_store import open_configured_store

    if not pipeline_run_id or not pipeline_run_id.strip():
        msg = "Explain reuse requires an explicit pipeline run"
        raise OutcomeSelectionError(msg, field="pipeline_run_id")

    committer = open_configured_store(
        os.fspath(delta_root), files_root=files_root, storage=storage
    )
    with committer._read_snapshot() as read:
        rows, attempts = read_step_history(read)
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
        comparison = _comparison(read, state, attempts, started)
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
    read: RetainedReadSnapshot,
    state: StepState,
    attempts: list[StepState],
    started: dict[str, Any],
) -> dict[str, Any]:
    recorded = state.metadata.get(CACHE_REUSE_KEY)
    if recorded is None:
        return {
            "note": "No reuse counts are stored: the step was reused as a whole, "
            "or stopped before it looked for earlier results."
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
        and ADMISSION_DIGEST in item.metadata
        and started.get(item.step_run_id, item.timestamp) < state_started
    ]
    if not earlier:
        return {"note": "There is no earlier attempt of this operation."}
    # One pipeline may use an operation twice; compare like with like.
    same_name = [item for item in earlier if item.step_name == state.step_name]
    previous = max(
        same_name or earlier,
        key=lambda item: started.get(item.step_run_id, item.timestamp),
    )
    old, new = _attempt(read, previous), _attempt(read, state)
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


def _attempt(read: RetainedReadSnapshot, state: StepState) -> _Attempt:
    from artisan.orchestration.engine.retained_step_tracker import (
        read_step_admission_for,
    )
    from artisan.storage.cache.retained_identity import input_artifact_ids
    from artisan.storage.io.admission import read_admission_record
    from artisan.visualization.history import called_params, recipe_settings

    committer = read.committer
    admission = read_step_admission_for(committer, state)
    inputs: dict[str, list[tuple[str, ...]]] = {}
    for reference in admission.assignments:
        record = read_admission_record(
            reference, delta_root=committer.delta_root, fs=committer.fs
        )
        for role, artifact_ids in input_artifact_ids(record.boundary).items():
            inputs.setdefault(role, []).append(artifact_ids)
    called = json.loads(called_params(admission.recipe) or "[]")
    settings = {
        "params": json.loads(state.params_json),
        "called_params": {call["path"]: call["params"] for call in called},
        "other_settings": json.loads(recipe_settings(admission.recipe)),
    }
    return _Attempt(admission.software_digest, settings, inputs)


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
