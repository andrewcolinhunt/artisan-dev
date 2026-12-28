"""Compare a step whose units matched nothing with the previous attempt."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from artisan.inspection._boundary import invalid_input
from artisan.inspection._evidence import ensure_fits
from artisan.schemas.execution.cache_reuse import CACHE_REUSE_KEY, CacheReuse
from artisan.schemas.execution.step_admission import ADMISSION_DIGEST
from artisan.schemas.execution.storage_config import StorageConfig

if TYPE_CHECKING:
    from artisan.schemas.orchestration.step_state import StepState
    from artisan.storage.io.retained_read import RetainedReadSnapshot

_MAX_NAMES = 50


@dataclass(frozen=True)
class _Attempt:
    """What one creator attempt's cache keys covered, by name."""

    software_digest: str | None
    settings: dict[str, Any]
    inputs: dict[str, list[tuple[str, ...]]]


def explain_reuse_payload(
    root: str,
    *,
    pipeline_run_id: str,
    step_name: str | None = None,
    step_number: int | None = None,
    step_run_id: str | None = None,
    files_root: str | None = None,
    storage: StorageConfig | None = None,
) -> dict[str, Any]:
    """Explain one step, naming changed settings and inputs but never values."""
    from artisan.orchestration.engine.retained_run_status import (
        started_at_by_attempt,
    )
    from artisan.storage.core.step_history import read_step_history
    from artisan.storage.io.retained_store import open_configured_store

    committer = open_configured_store(root, files_root=files_root, storage=storage)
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
            invalid_input("step_name", "No step of this run matches the selection")
        started = started_at_by_attempt(rows)
        state = max(selected, key=lambda item: started[item.step_run_id])
        payload: dict[str, Any] = {
            "projection_version": "1",
            "follow_up": None,
            "pipeline_run_id": pipeline_run_id,
            "step_name": state.step_name,
            "step_number": state.step_number,
            "step_run_id": state.step_run_id,
            "operation": state.operation_class,
            "cache_reuse": state.metadata.get(CACHE_REUSE_KEY),
        }
        payload |= _comparison(read, state, attempts, started)
    return ensure_fits(payload)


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
        return {
            "note": "The curator searches the store, so it runs again each time."
        }
    if not counts.no_match:
        return {"note": "No unit ran for lack of a matching earlier result."}
    earlier = [
        item
        for item in attempts
        if item.operation_class == state.operation_class
        and item.replay_of_execution_run_id is None
        and ADMISSION_DIGEST in item.metadata
        and started[item.step_run_id] < started[state.step_run_id]
    ]
    if not earlier:
        return {"note": "There is no earlier attempt of this operation."}
    # One pipeline may use an operation twice; compare like with like.
    same_name = [item for item in earlier if item.step_name == state.step_name]
    previous = max(same_name or earlier, key=lambda item: started[item.step_run_id])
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
        "settings_changed": settings[:_MAX_NAMES],
        "omitted_setting_count": max(0, len(settings) - _MAX_NAMES),
        "inputs_changed": inputs,
        "note": note,
    }


def _attempt(read: RetainedReadSnapshot, state: StepState) -> _Attempt:
    from artisan.orchestration.engine.retained_step_tracker import (
        read_step_admission_for,
    )
    from artisan.storage.cache.retained_identity import input_artifact_ids
    from artisan.storage.io.admission import read_admission_record
    from artisan.visualization.history import called_params, creator_settings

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
        "other_settings": json.loads(creator_settings(admission.recipe)),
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
