"""One table of accepted outputs and the settings that produced them."""

from __future__ import annotations

import difflib
import json
import logging
import os
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, cast

import polars as pl
from pydantic_core import to_jsonable_python

from artisan.errors import ArtisanError, ErrorCode, PersistenceIntegrityError

if TYPE_CHECKING:
    from artisan.schemas.composites.plan import DefinitionIdentity, ExecutionRecipe
    from artisan.schemas.execution.storage_config import StorageConfig
    from artisan.schemas.orchestration.step_state import StepState
    from artisan.schemas.provenance.projection import ProjectedOccurrence
    from artisan.storage.io.retained_read import RetainedReadSnapshot
    from artisan.storage.io.step_result_plan import StepResultPlan

logger = logging.getLogger(__name__)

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

_HISTORIES_SCHEMA: dict[str, pl.DataType | type[pl.DataType]] = {
    "store": pl.String,
    **_SCHEMA,
}

_UNREADABLE_SCHEMA: dict[str, pl.DataType | type[pl.DataType]] = {
    "store": pl.String,
    "error_type": pl.String,
    "message": pl.String,
}


@dataclass(frozen=True, slots=True)
class StoreHistories:
    """Accepted output histories across several stores, with unreadable entries.

    Attributes:
        rows: Accepted outputs from every readable store, with ``store`` as the
            first column followed by the columns of :func:`read_history`.
            Preserves input store order, with each store's rows sorted
            identically to :func:`read_history`. Carries all 16 columns even
            when empty.
        unreadable: Stores that could not be opened or read, with columns
            ``store`` (caller-supplied path), ``error_type`` (exception class
            name), and ``message``. Preserves input store order and carries all
            3 columns even when empty.
    """

    rows: pl.DataFrame
    unreadable: pl.DataFrame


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
    artifact_ids: Iterable[str] | None = None,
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
        artifact_ids: Artifact IDs of the outputs. Bare strings and bytes are
            rejected.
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
        TypeError: Invalid query argument types, such as a bare string for
            ``artifact_ids`` or a non-mapping for ``params``.
        ValueError: Invalid storage configuration, remote store URI, or invalid
            ``files_root`` or ``params`` value.
        ArtisanError: A name in ``params`` that no step matching the other step
            filters records.
        StoreIntegrityError: Required evidence is missing or inconsistent.
    """
    store_path = _normalize_store_path(store)
    normalized_ids = _normalize_artifact_ids(artifact_ids)
    wanted_params = _normalize_params(params)
    validated_storage, resolved_files_root = _validate_query_storage(
        storage, files_root, roots=(store_path,)
    )
    frame, known_params = _read_store_history(
        store_path,
        pipeline_run_id=pipeline_run_id,
        run_name=run_name,
        operation=operation,
        step_name=step_name,
        artifact_type=artifact_type,
        artifact_ids=normalized_ids,
        wanted_params=wanted_params,
        files_root=resolved_files_root,
        storage=validated_storage,
    )
    if wanted_params:
        _require_known_params(wanted_params, known_params)
    return frame


def read_histories(
    stores: Iterable[str | os.PathLike[str]],
    *,
    pipeline_run_id: str | None = None,
    run_name: str | None = None,
    operation: str | None = None,
    step_name: str | None = None,
    artifact_type: str | None = None,
    artifact_ids: Iterable[str] | None = None,
    params: Mapping[str, Any] | None = None,
    files_root: str | None = None,
    storage: StorageConfig | None = None,
) -> StoreHistories:
    """List accepted outputs across several stores, recording unreadable ones.

    Reads each store sequentially in input order, preserving each store's
    caller-supplied path (``os.fspath``) and deduplicating exact repeated paths
    by first occurrence. Each readable store contributes the same rows as
    :func:`read_history`, preceded by a ``store`` column. Stores that cannot be
    opened or read are listed in :attr:`StoreHistories.unreadable` rather than
    ending the query, and one summary warning is logged when any store is
    unreadable.

    Query mistakes raise immediately instead of being reported as unreadable
    stores. When ``params`` is provided, a parameter name recorded by at least
    one readable store returns rows only from stores that match it; a name
    recorded by no readable store raises :class:`ArtisanError` (when at least
    one store was readable).

    Args:
        stores: Iterable of Delta roots. Bare strings, bytes, and single
            path-like objects are rejected.
        pipeline_run_id: Exact run ID.
        run_name: Pipeline name given to the run. Replays have none.
        operation: Full import path or class name.
        step_name: Exact step name.
        artifact_type: Artifact type of the outputs.
        artifact_ids: Artifact IDs of the outputs. Bare strings and bytes are
            rejected.
        params: Required values of the step's own top-level parameters.
        files_root: Managed carrier root applied to every store. Local stores
            default to their own sibling ``files`` folder when omitted.
        storage: Storage configuration applied to every store.

    Returns:
        A :class:`StoreHistories` with ``rows`` (16 columns even when empty)
        and ``unreadable`` (3 columns even when empty).

    Raises:
        TypeError: Invalid query argument types, such as a single path for
            ``stores``, a bare string for ``artifact_ids``, or a non-mapping
            for ``params``.
        ValueError: Invalid storage configuration, remote store URI, or invalid
            ``files_root`` or ``params`` value.
        ArtisanError: At least one store was readable, and no step matching the
            other step filters across readable stores records a name in
            ``params``.
    """
    from deltalake.exceptions import DeltaError

    store_paths = _normalize_stores(stores)
    normalized_ids = _normalize_artifact_ids(artifact_ids)
    wanted_params = _normalize_params(params)
    validated_storage, resolved_files_root = _validate_query_storage(
        storage, files_root, roots=store_paths
    )

    frames: list[pl.DataFrame] = []
    unreadable_rows: list[dict[str, str]] = []
    known_params: set[str] = set()
    readable_count = 0

    for store_path in store_paths:
        try:
            frame, store_known = _read_store_history(
                store_path,
                pipeline_run_id=pipeline_run_id,
                run_name=run_name,
                operation=operation,
                step_name=step_name,
                artifact_type=artifact_type,
                artifact_ids=normalized_ids,
                wanted_params=wanted_params,
                files_root=resolved_files_root,
                storage=validated_storage,
            )
        except (ArtisanError, OSError, DeltaError) as exc:
            unreadable_rows.append(
                {
                    "store": store_path,
                    "error_type": type(exc).__name__,
                    "message": str(exc),
                }
            )
            continue
        readable_count += 1
        known_params.update(store_known)
        if not frame.is_empty():
            frames.append(
                frame.select(
                    pl.lit(store_path, dtype=pl.String).alias("store"), pl.all()
                )
            )

    if wanted_params and readable_count > 0:
        _require_known_params(wanted_params, known_params)
    if unreadable_rows:
        logger.warning(
            "Could not read %d of %d store(s); inspect StoreHistories.unreadable for details",
            len(unreadable_rows),
            len(store_paths),
        )

    rows = (
        pl.concat(frames, how="vertical")
        if frames
        else pl.DataFrame(schema=_HISTORIES_SCHEMA)
    )
    unreadable = pl.DataFrame(unreadable_rows, schema=_UNREADABLE_SCHEMA)
    return StoreHistories(rows=rows, unreadable=unreadable)


def _normalize_store_path(store: object) -> str:
    if not isinstance(store, (str, os.PathLike)):
        msg = f"Store path must be str or str PathLike, got {type(store).__name__}"
        raise TypeError(msg)
    path = os.fspath(store)
    if not isinstance(path, str):
        msg = "Store path must be str or str PathLike, not bytes"
        raise TypeError(msg)
    return path


def _normalize_stores(stores: object) -> list[str]:
    if isinstance(stores, (str, bytes, os.PathLike)):
        msg = "stores must be an iterable of store paths, not a single path"
        raise TypeError(msg)
    if not isinstance(stores, Iterable):
        msg = f"stores must be an iterable of store paths, got {type(stores).__name__}"
        raise TypeError(msg)
    seen: dict[str, None] = {}
    for store in stores:
        seen.setdefault(_normalize_store_path(store), None)
    return list(seen)


def _normalize_artifact_ids(artifact_ids: object) -> list[str] | None:
    if artifact_ids is None:
        return None
    if isinstance(artifact_ids, (str, bytes)):
        msg = "artifact_ids must be an iterable of strings, not str or bytes"
        raise TypeError(msg)
    if not isinstance(artifact_ids, Iterable):
        msg = (
            "artifact_ids must be an iterable of strings, "
            f"got {type(artifact_ids).__name__}"
        )
        raise TypeError(msg)
    ids = list(artifact_ids)
    if not all(isinstance(item, str) for item in ids):
        msg = "artifact_ids must contain only strings"
        raise TypeError(msg)
    return ids


def _normalize_params(params: object) -> dict[str, Any] | None:
    if params is None:
        return None
    if not isinstance(params, Mapping):
        msg = f"params must be a mapping, got {type(params).__name__}"
        raise TypeError(msg)
    raw = dict(params)
    if not all(isinstance(key, str) for key in raw):
        msg = "params keys must be strings"
        raise TypeError(msg)
    return cast(dict[str, Any], to_jsonable_python(raw))


def _validate_query_storage(
    storage: object,
    files_root: object,
    *,
    roots: Sequence[str] = (),
) -> tuple[StorageConfig | None, str | None]:
    from fsspec.implementations.local import LocalFileSystem

    from artisan.schemas.artifact.external import validate_persistable_uri
    from artisan.schemas.execution.storage_config import StorageConfig
    from artisan.storage.io.retained_store import (
        require_local_storage,
        resolve_store_files_root,
    )

    if storage is not None and not isinstance(storage, StorageConfig):
        msg = f"storage must be a StorageConfig or None, got {type(storage).__name__}"
        raise TypeError(msg)
    resolved_files_root: str | None = None
    if files_root is not None:
        resolved_files_root = _normalize_store_path(files_root)
        if not resolved_files_root.strip():
            msg = "Storage requires nonempty Delta and files roots"
            raise ValueError(msg)
        validate_persistable_uri(resolved_files_root)
    effective_storage = StorageConfig() if storage is None else storage
    all_roots = (
        (*roots, resolved_files_root)
        if resolved_files_root is not None
        else tuple(roots)
    )
    require_local_storage(effective_storage, roots=all_roots)
    for root in roots:
        resolve_store_files_root(
            root, resolved_files_root, protocols=LocalFileSystem.protocol
        )
    return storage, resolved_files_root


def _read_store_history(
    store_path: str,
    *,
    pipeline_run_id: str | None,
    run_name: str | None,
    operation: str | None,
    step_name: str | None,
    artifact_type: str | None,
    artifact_ids: list[str] | None,
    wanted_params: Mapping[str, Any] | None,
    files_root: str | None,
    storage: StorageConfig | None,
) -> tuple[pl.DataFrame, set[str]]:
    from artisan.storage.core.step_history import read_step_history
    from artisan.storage.io.retained_store import open_configured_store

    committer = open_configured_store(
        store_path, files_root=files_root, storage=storage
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
        known_params: set[str] = set()
        if wanted_params:
            steps, known_params = _filter_steps_by_params(steps, wanted_params)
        run_of = {state.step_run_id: state.pipeline_run_id for state in attempts}
        rows = [
            row for state in steps for row in _step_rows(read, state, names, run_of)
        ]
    frame = pl.DataFrame(rows, schema=_SCHEMA)
    if artifact_type is not None:
        frame = frame.filter(pl.col("artifact_type") == artifact_type)
    if artifact_ids is not None:
        frame = frame.filter(pl.col("artifact_id").is_in(artifact_ids))
    return (
        frame.sort("pipeline_run_id", "step_number", "role", "artifact_id"),
        known_params,
    )


def _current_steps(attempts: list[StepState]) -> list[StepState]:
    from artisan.storage.core.step_history import latest_steps_by_position

    runs: dict[str, list[StepState]] = {}
    for state in attempts:
        runs.setdefault(state.pipeline_run_id, []).append(state)
    return [step for run in runs.values() for step in latest_steps_by_position(run)]


def _parse_params_json(params_json: str) -> dict[str, Any]:
    try:
        parsed = json.loads(params_json)
    except (TypeError, json.JSONDecodeError) as exc:
        msg = "Recorded step parameters are not valid JSON"
        raise PersistenceIntegrityError(msg) from exc
    if not isinstance(parsed, dict):
        msg = "Recorded step parameters must be a JSON object"
        raise PersistenceIntegrityError(msg)
    return parsed


def _filter_steps_by_params(
    steps: list[StepState], wanted: Mapping[str, Any]
) -> tuple[list[StepState], set[str]]:
    recorded = [(state, _parse_params_json(state.params_json)) for state in steps]
    known = {name for _, values in recorded for name in values}
    matching = [
        state
        for state, values in recorded
        if all(
            name in values and _same_value(values[name], value)
            for name, value in wanted.items()
        )
    ]
    return matching, known


def _require_known_params(wanted: Mapping[str, Any], known: set[str]) -> None:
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
    from artisan.storage.io.step_result_plan import StepResultPlan

    if state.status not in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}:
        return
    source = _accepted_source(read, state)
    plan = read.completed_control_plan(f"step_result:{state.step_run_id}")
    assert isinstance(plan, StepResultPlan)
    step = {
        "pipeline_run_id": state.pipeline_run_id,
        "run_name": names.get(state.pipeline_run_id),
        "step_number": state.step_number,
        "step_name": state.step_name,
        "step_run_id": state.step_run_id,
        "operation": state.operation_class,
        "params": state.params_json,
        "called_params": called_params(plan.admission.recipe),
        "other_settings": recipe_settings(plan.admission.recipe),
        "finished_at": state.timestamp,
    }
    rows: dict[tuple[str, str], dict[str, Any]] = {}
    for output in _outputs(read, state, source):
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


def _outputs(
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
    for reference, role, item in _source_exports(read, state):
        executed_by, passed_through = deliveries[reference.delivery_id]
        yield _Output(role, item, executed_by, item.address not in passed_through)


def recipe_settings(recipe: ExecutionRecipe) -> str:
    """Serialize everything the recipe's cache identity covers but parameters.

    ``params`` and ``called_params`` hold the parameters left out here.
    """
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
        "params": _parse_params_json(params_json),
    }
