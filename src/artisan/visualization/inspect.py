"""Human-readable inspect helpers for Delta Lake pipeline data.

Read-only functions that present Delta Lake tables as clean Polars DataFrames
for use in tutorials and interactive exploration.

Usage::

    inspect_pipeline(delta_root)          # one row per step
    inspect_step(delta_root, 0)           # one row per artifact at step 0
    inspect_metrics(delta_root, 2)        # parsed metric values at step 2
    inspect_csv(delta_root, name="d0")   # actual CSV content of a CSVArtifact
    inspect_arrays(delta_root, 2)         # array metadata without loading payloads
"""

from __future__ import annotations

import io
import json
import os
import re
from contextlib import nullcontext
from pathlib import Path
from typing import TYPE_CHECKING, Any

import polars as pl
from fsspec import AbstractFileSystem
from fsspec.implementations.local import LocalFileSystem

from artisan.errors import OutcomeSelectionError, StoreIntegrityError
from artisan.schemas.artifact.array import ArrayArtifact
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.artifact.types import ArtifactTypes
from artisan.schemas.enums import TablePath
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.storage.core.accepted_membership import ACCEPTED_MEMBERSHIP_SCHEMA
from artisan.utils.dicts import flatten_dict
from artisan.utils.log_paths import worker_log_path

if TYPE_CHECKING:
    from polars.datatypes import DataType, DataTypeClass

    from artisan.schemas.execution.delivery_diagnostics import DeliveryDiagnostics
    from artisan.schemas.execution.storage_config import StorageConfig
    from artisan.storage._retained_publication import PublicationExport
    from artisan.storage.core.artifact_store import ArtifactStore
    from artisan.storage.core.fixed_store_view import FixedStoreView
from artisan.storage.io.retained_store import open_configured_store
from artisan.visualization._read import (
    artifact_membership,
    read_view,
    registered_rows,
    select_attempts,
    select_step_attempt,
)


def inspect_worker_log(
    delta_root: str | os.PathLike[str],
    execution_run_id: str,
    *,
    fs: AbstractFileSystem | None = None,
    files_root: str | os.PathLike[str] | None = None,
    storage_options: dict[str, str] | None = None,
) -> str | None:
    """Read an exact execution's provider log, including uncommitted attempts.

    Separate provider diagnostics take precedence over a committed embedded log.
    Missing logs return None. The ID must be a literal path component.

    Args:
        delta_root: Store root containing execution records and diagnostics.
        execution_run_id: Original execution attempt ID.
        fs: Filesystem for the store; defaults to the local filesystem.
        files_root: Managed carrier root; required for nonlocal/custom storage.
        storage_options: Delta-rs options for reading embedded diagnostics.
    """
    root = os.fspath(delta_root)
    resolved_files_root = None if files_root is None else os.fspath(files_root)
    path = worker_log_path(root, execution_run_id)
    committer = open_configured_store(
        root, files_root=resolved_files_root, fs=fs, storage_options=storage_options
    )
    if committer.fs.exists(path):
        with committer.fs.open(path, "rb") as stream:
            return bytes(stream.read()).decode("utf-8")
    return None


def inspect_commands(
    delta_root: str | os.PathLike[str],
    execution_run_id: str,
    *,
    fs: AbstractFileSystem | None = None,
    files_root: str | os.PathLike[str] | None = None,
    storage_options: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Read the canonical command evidence for exactly one committed execution.

    Args:
        delta_root: Root of the current-format Artisan store.
        execution_run_id: Execution attempt to inspect.
        fs: Filesystem for store access; defaults to local storage.
        files_root: Managed carrier root; required for nonlocal/custom storage.
        storage_options: Delta-rs options for cloud storage.

    Returns:
        Validated command recording, including omissions and missing invocations.

    Raises:
        FileNotFoundError: No committed execution has this ID.
        StoreIntegrityError: The ID is duplicated or its evidence is malformed.
    """
    from artisan.visualization.retained_inspect import retained_commands

    return retained_commands(
        open_configured_store(
            os.fspath(delta_root),
            files_root=None if files_root is None else os.fspath(files_root),
            fs=fs,
            storage_options=storage_options,
        ),
        execution_run_id,
    ).model_dump(mode="json")


def inspect_delivery_diagnostics(
    delta_root: str | os.PathLike[str],
    execution_run_id: str,
    *,
    fs: AbstractFileSystem | None = None,
    files_root: str | os.PathLike[str] | None = None,
    storage_options: dict[str, str] | None = None,
) -> DeliveryDiagnostics | None:
    """Read validated optional ``DeliveryDiagnostics`` for one completed execution.

    Args:
        delta_root: Root of the current-format Artisan store.
        execution_run_id: Completed execution attempt ID.
        fs: Filesystem for store access; defaults to local storage.
        files_root: Managed carrier root; required for nonlocal/custom storage.
        storage_options: Delta-rs options for cloud storage.

    Returns:
        Validated ``DeliveryDiagnostics`` (including ``gpu_host``,
        ``execution_resources``, ``duration_seconds``, and per-invocation
        ``tool_output`` / timings / commands), or ``None`` when optional
        diagnostics are absent.

    Raises:
        FileNotFoundError: No completed execution has this ID.
        StoreIntegrityError: The seal or diagnostic payload is inconsistent.
    """
    from artisan.visualization.retained_inspect import retained_delivery_diagnostics

    return retained_delivery_diagnostics(
        open_configured_store(
            os.fspath(delta_root),
            files_root=None if files_root is None else os.fspath(files_root),
            fs=fs,
            storage_options=storage_options,
        ),
        execution_run_id,
    )


def inspect_membership(
    store_or_root: ArtifactStore | PublicationExport | str | os.PathLike[str],
    *,
    pipeline_run_id: str | None = None,
    step_name: str | None = None,
    step_number: int | None = None,
    step_run_id: str | None = None,
    all_steps: bool = False,
    role: str | None = None,
    artifact_type: str | None = None,
    include_metadata: bool = False,
    files_root: str | os.PathLike[str] | None = None,
    storage: StorageConfig | None = None,
) -> pl.DataFrame:
    """Return run-scoped accepted step exports with optional artifact metadata.

    Works transparently across an open ``ArtifactStore``, a ``PublicationExport``,
    a path to a publication export directory, or a live store root. When both
    ``pipeline_run_id`` and ``step_run_id`` are None, defaults to the latest
    run (matching ``ArtifactStore.provenance.load_accepted_membership_df``).

    Args:
        store_or_root: Open ``ArtifactStore``, ``PublicationExport``, or store
            root path.
        pipeline_run_id: Exact pipeline run to query. Latest run when omitted
            and ``step_run_id`` is None.
        step_name: Optional step name filter. Selects the highest current
            ``step_number`` with this name unless ``step_number``,
            ``step_run_id``, or ``all_steps=True`` is specified.
        step_number: Optional logical step number filter.
        step_run_id: Optional exact step attempt ID (resolves historical
            attempts on live stores and current attempts on publication
            exports).
        all_steps: When True, include all current positions matching
            ``step_name`` instead of only the highest ``step_number``. Cannot
            be combined with ``step_number`` or ``step_run_id``.
        role: Optional output role filter.
        artifact_type: Optional artifact type filter.
        include_metadata: When True, left-join raw JSON ``metadata`` (``pl.String``)
            from ``artifact_index``.
        files_root: Managed carrier root when opening a live store path.
        storage: Storage configuration when opening a live store path.

    Returns:
        DataFrame with columns ``[pipeline_run_id, step_number, step_name,
        step_run_id, role, artifact_type, artifact_id, origin_step_number]``
        (plus ``metadata`` when ``include_metadata=True``), sorted by
        ``(step_number, role, artifact_id)``.

    Raises:
        OutcomeSelectionError: If an explicit ``step_run_id`` is unknown,
            mismatched, or unavailable in a ``PublicationExport``.
        ValueError: If ``all_steps=True`` is combined with ``step_number`` or
            ``step_run_id``, if ``files_root`` or ``storage`` is supplied with
            an already-open ``ArtifactStore``, or if a remote store root is
            passed.
    """
    _validate_all_steps(all_steps, step_number=step_number, step_run_id=step_run_id)
    store = _open_membership_store(
        store_or_root, files_root=files_root, storage=storage
    )
    if step_run_id is not None:
        return _membership_for_step_run(
            store,
            pipeline_run_id=pipeline_run_id,
            step_name=step_name,
            step_number=step_number,
            step_run_id=step_run_id,
            role=role,
            artifact_type=artifact_type,
            include_metadata=include_metadata,
        )
    scope_ctx = (
        store._read_scope.activate() if store._read_scope is not None else nullcontext()
    )
    with scope_ctx:
        resolved_step_numbers = [step_number] if step_number is not None else None
        if step_name is not None and step_number is None and not all_steps:
            name_map = store.provenance.load_step_name_map(pipeline_run_id)
            highest = max(
                (num for num, name in name_map.items() if name == step_name),
                default=None,
            )
            if highest is None:
                df = pl.DataFrame(schema=ACCEPTED_MEMBERSHIP_SCHEMA)
                if include_metadata:
                    df = _attach_artifact_metadata(store, df)
                return df
            resolved_step_numbers = [highest]
        df = store.provenance.load_accepted_membership_df(
            pipeline_run_id=pipeline_run_id,
            step_numbers=resolved_step_numbers,
            step_names=[step_name] if step_name is not None else None,
            artifact_type=artifact_type,
            role=role,
        )
        if include_metadata:
            df = _attach_artifact_metadata(store, df)
    return df


def _validate_all_steps(
    all_steps: bool, *, step_number: int | None, step_run_id: str | None
) -> None:
    if all_steps and (step_number is not None or step_run_id is not None):
        msg = "all_steps=True cannot be combined with step_number or step_run_id"
        raise ValueError(msg)


def _open_membership_store(
    store_or_root: ArtifactStore | PublicationExport | str | os.PathLike[str],
    *,
    files_root: str | os.PathLike[str] | None,
    storage: StorageConfig | None,
) -> ArtifactStore:
    from artisan.storage._retained_publication import PublicationExport
    from artisan.storage.core.artifact_store import ArtifactStore
    from artisan.storage.io.retained_store import require_local_storage
    from artisan.storage.publication import is_publication_export

    if isinstance(store_or_root, ArtifactStore):
        if files_root is not None or storage is not None:
            msg = "files_root and storage cannot be combined with an open ArtifactStore"
            raise ValueError(msg)
        return store_or_root
    if isinstance(store_or_root, PublicationExport):
        return store_or_root.open_store()
    root = os.fspath(store_or_root)
    resolved_files_root = None if files_root is None else os.fspath(files_root)
    require_local_storage(
        storage,
        roots=(root,) if resolved_files_root is None else (root, resolved_files_root),
    )
    if is_publication_export(root):
        local_path = Path(LocalFileSystem._strip_protocol(root))
        return PublicationExport(local_path).open_store()
    return ArtifactStore(
        root,
        fs=storage.filesystem() if storage is not None else None,
        storage_options=storage.delta_storage_options()
        if storage is not None
        else None,
        files_root=resolved_files_root,
    )


def _attach_artifact_metadata(store: ArtifactStore, df: pl.DataFrame) -> pl.DataFrame:
    if df.is_empty():
        return df.with_columns(pl.lit(None, dtype=pl.String).alias("metadata"))
    ids = df["artifact_id"].unique().to_list()
    meta_df = (
        store._scan(TablePath.ARTIFACT_INDEX)
        .filter(pl.col("artifact_id").is_in(ids))
        .select("artifact_id", "metadata")
        .collect()
    )
    return df.join(meta_df, on="artifact_id", how="left")


def _membership_for_step_run(
    store: ArtifactStore,
    *,
    pipeline_run_id: str | None,
    step_name: str | None,
    step_number: int | None,
    step_run_id: str,
    role: str | None,
    artifact_type: str | None,
    include_metadata: bool,
) -> pl.DataFrame:
    from artisan.orchestration.engine.publication_runs import _validate_run_rows
    from artisan.orchestration.engine.retained_artifact_query import (
        query_step_artifacts,
    )
    from artisan.storage.core.publication_view import PublicationReadScope
    from artisan.storage.core.step_history import (
        read_step_history,
        select_current_steps,
    )
    from artisan.storage.core.store_read_scope import RetainedStoreReadScope

    scope = store._read_scope
    if isinstance(scope, RetainedStoreReadScope):
        committer = scope.committer
        resolved_run_id = pipeline_run_id
        if resolved_run_id is None:
            _, attempts = read_step_history(committer)
            matched = next(
                (item for item in attempts if item.step_run_id == step_run_id), None
            )
            if matched is None:
                msg = "No attempt matches the supplied step_run_id"
                raise OutcomeSelectionError(msg, field="step_run_id")
            resolved_run_id = matched.pipeline_run_id
        result = query_step_artifacts(
            committer,
            pipeline_run_id=resolved_run_id,
            step_name=step_name,
            step_number=step_number,
            step_run_id=step_run_id,
            role=role,
            artifact_type=artifact_type,
        )
        if not result.items or result.state is None:
            df = pl.DataFrame(schema=ACCEPTED_MEMBERSHIP_SCHEMA)
        else:
            rows = [
                (
                    result.state.pipeline_run_id,
                    result.state.step_number,
                    result.state.step_name,
                    result.state.step_run_id,
                    export_role,
                    ref.artifact_type,
                    ref.artifact_id,
                    ref.origin_step_number,
                )
                for export_role, ref in result.items
            ]
            df = pl.DataFrame(rows, schema=ACCEPTED_MEMBERSHIP_SCHEMA, orient="row")
        if include_metadata:
            with scope.activate():
                df = _attach_artifact_metadata(store, df)
        return df

    if isinstance(scope, PublicationReadScope):
        with scope.activate():
            view = scope.view
            assert view is not None
            attempts = _validate_run_rows(view.manifest, view._lifecycle().collect())
            matched = next(
                (item for item in attempts if item.step_run_id == step_run_id), None
            )
            if matched is None:
                msg = "No attempt matches the supplied step_run_id"
                raise OutcomeSelectionError(msg, field="step_run_id")
            state = select_step_attempt(
                attempts,
                pipeline_run_id=pipeline_run_id or matched.pipeline_run_id,
                step_name=step_name,
                step_number=step_number,
                step_run_id=step_run_id,
            )
            assert state is not None
            current_ids = {
                item.step_run_id
                for item in select_current_steps(attempts, state.pipeline_run_id)
            }
            if state.step_run_id not in current_ids:
                msg = (
                    f"Historical step attempt {step_run_id!r} is not available in "
                    "a PublicationExport; inspect the live store instead"
                )
                raise OutcomeSelectionError(msg, field="step_run_id")
            df = store.provenance.load_accepted_membership_df(
                pipeline_run_id=state.pipeline_run_id,
                step_numbers=[state.step_number],
                artifact_type=artifact_type,
                role=role,
            ).filter(pl.col("step_run_id") == step_run_id)
            if include_metadata:
                df = _attach_artifact_metadata(store, df)
            return df

    df = store.provenance.load_accepted_membership_df(
        pipeline_run_id=pipeline_run_id,
        step_numbers=[step_number] if step_number is not None else None,
        step_names=[step_name] if step_name is not None else None,
        artifact_type=artifact_type,
        role=role,
    ).filter(pl.col("step_run_id") == step_run_id)
    if include_metadata:
        df = _attach_artifact_metadata(store, df)
    return df


def inspect_executions(
    delta_root: str | os.PathLike[str],
    *,
    pipeline_run_id: str | None = None,
    step_name: str | None = None,
    step_number: int | None = None,
    step_run_id: str | None = None,
    files_root: str | os.PathLike[str] | None = None,
    storage: StorageConfig | None = None,
) -> pl.DataFrame:
    """List outer executions for a run or step, including succeeded, failed, and cached units.

    Args:
        delta_root: Root path for Delta Lake tables.
        pipeline_run_id: Exact pipeline run to inspect. Defaults to the latest
            run when omitted and ``step_run_id`` is None.
        step_name: Optional step name selector.
        step_number: Optional step number selector.
        step_run_id: Optional exact step attempt ID (including historical
            attempts).
        files_root: Managed carrier root; required for nonlocal/custom storage.
        storage: Storage configuration for the store.

    Returns:
        DataFrame with columns ``pipeline_run_id``, ``step_number``,
        ``step_name``, ``step_run_id``, ``execution_run_id``,
        ``operation_name``, ``unit_index``, ``status`` (``"succeeded"`` or
        ``"failed"``), ``cache_hit``, ``outcome``, ``duration_seconds``,
        ``diagnostics_status``, ``gpu_host``, and ``execution_resources``.

    Raises:
        OutcomeSelectionError: If an explicit ``step_run_id`` is unknown,
            mismatched, or selects a diagnostic replay.
        ValueError: If ``pipeline_run_id`` is empty.
    """
    from artisan.visualization.retained_inspect import retained_executions

    return retained_executions(
        open_configured_store(
            os.fspath(delta_root),
            files_root=None if files_root is None else os.fspath(files_root),
            storage=storage,
        ),
        pipeline_run_id=pipeline_run_id,
        step_name=step_name,
        step_number=step_number,
        step_run_id=step_run_id,
    )


def inspect_step_logs(
    delta_root: str | os.PathLike[str],
    pipeline_run_id: str,
    *,
    step_name: str | None = None,
    step_number: int | None = None,
    step_run_id: str | None = None,
    tail_lines: int | None = None,
    files_root: str | os.PathLike[str] | None = None,
    storage: StorageConfig | None = None,
) -> dict[str, str]:
    """Read failure logs for one selected step attempt in oldest-first execution order.

    Args:
        delta_root: Root path for Delta Lake tables.
        pipeline_run_id: Pipeline run containing the step to inspect.
        step_name: Optional step name selector.
        step_number: Optional step number selector.
        step_run_id: Optional exact step attempt ID.
        tail_lines: Optional positive line limit keeping the last ``tail_lines``
            lines of each failure log. None returns full untruncated text.
        files_root: Managed carrier root; required for nonlocal/custom storage.
        storage: Storage configuration for the store.

    Returns:
        Dict mapping relative failure-log path (``row["log"]``) to log text in
        oldest-first execution order. Empty dict when no failure logs exist.

    Raises:
        OutcomeSelectionError: If ``pipeline_run_id`` is empty, none of
            ``step_name``/``step_number``/``step_run_id`` is supplied, or an
            explicit ``step_run_id`` is invalid or mismatched.
        ValueError: If ``tail_lines`` is not an integer >= 1.
    """
    from artisan.visualization.retained_inspect import retained_step_logs

    if tail_lines is not None and (type(tail_lines) is not int or tail_lines < 1):
        msg = "tail_lines must be an integer >= 1"
        raise ValueError(msg)
    if not pipeline_run_id or not pipeline_run_id.strip():
        msg = "Provide a nonempty pipeline_run_id"
        raise OutcomeSelectionError(msg, field="pipeline_run_id")
    if step_name is None and step_number is None and step_run_id is None:
        msg = "Provide at least one of step_name, step_number, or step_run_id"
        raise OutcomeSelectionError(msg)

    committer = open_configured_store(
        os.fspath(delta_root),
        files_root=None if files_root is None else os.fspath(files_root),
        storage=storage,
    )
    return retained_step_logs(
        committer,
        pipeline_run_id=pipeline_run_id,
        step_name=step_name,
        step_number=step_number,
        step_run_id=step_run_id,
        tail_lines=tail_lines,
    )


def inspect_pipeline(
    delta_root: str | os.PathLike[str],
    *,
    pipeline_run_id: str | None = None,
    storage_options: dict[str, str] | None = None,
    fs: AbstractFileSystem | None = None,
    files_root: str | os.PathLike[str] | None = None,
) -> pl.DataFrame:
    """Pipeline-level overview — one row per step.

    Args:
        delta_root: Path to Delta Lake root.
        pipeline_run_id: Filter to a specific run. Latest if None.
        storage_options: Delta-rs storage options for cloud backends.
        fs: Filesystem for existence checks. Local if None.
        files_root: Managed carrier root; required for nonlocal/custom storage.

    Returns:
        DataFrame with columns: step, operation, status, progress, produced,
        duration, error. ``status`` uses the authoritative lifecycle vocabulary,
        including pending and running attempts. ``error`` is a shortened, single
        line summary of why units or the step failed; ``inspect_failures``
        returns the full text.

    Raises:
        FileNotFoundError: If steps table doesn't exist.
    """
    from collections import Counter

    from artisan.orchestration.engine.retained_artifact_query import (
        _references_for_states,
    )
    from artisan.orchestration.engine.retained_run_status import (
        build_retained_step_statuses,
    )
    from artisan.orchestration.run_status import format_step_progress
    from artisan.storage.core.step_history import (
        read_step_history,
        select_current_steps,
    )

    committer = open_configured_store(
        os.fspath(delta_root),
        files_root=None if files_root is None else os.fspath(files_root),
        fs=fs,
        storage_options=storage_options,
    )
    with read_view(committer) as view:
        rows, attempts = read_step_history(view)
        states = select_current_steps(attempts, pipeline_run_id)
        counts: dict[int, Counter[str]] = {}
        if states:
            for reference in _references_for_states(
                view, states, pipeline_run_id=states[0].pipeline_run_id
            ):
                assert reference.current_step_number is not None
                counts.setdefault(reference.current_step_number, Counter())[
                    reference.artifact_type
                ] += 1
        summaries = build_retained_step_statuses(committer, rows, states, counts)
    errors = {state.step_number: state.error for state in states}
    return pl.DataFrame(
        [
            {
                "step": item.step_number,
                "operation": item.step_name,
                "status": item.status.value,
                "progress": format_step_progress(item),
                "produced": item.produced,
                "duration": item.duration,
                "error": _short_error(errors[item.step_number]),
            }
            for item in summaries
        ],
        schema={
            "step": pl.Int32,
            "operation": pl.String,
            "status": pl.String,
            "progress": pl.String,
            "produced": pl.String,
            "duration": pl.String,
            "error": pl.String,
        },
    )


_MAX_SHORT_ERROR = 200
_TRACEBACK_FRAMES = re.compile(
    r"Traceback \(most recent call last\):|^  File \".*\", line \d+.*(?:\n    .*)*",
    re.MULTILINE,
)


def _short_error(error: str | None) -> str | None:
    """Reduce a step error to one bounded line without its traceback frames.

    A step joins its units' errors with ``"; "``, so repeated parts are kept once.
    """
    if error is None:
        return None
    message = " ".join(_TRACEBACK_FRAMES.sub("", error).split())
    message = "; ".join(dict.fromkeys(message.split("; ")))
    if len(message) <= _MAX_SHORT_ERROR:
        return message
    return message[: _MAX_SHORT_ERROR - 3] + "..."


_FAILURES_SCHEMA: dict[str, DataType | DataTypeClass] = {
    "step": pl.Int32,
    "operation": pl.String,
    "scope": pl.String,
    "pipeline_run_id": pl.String,
    "step_name": pl.String,
    "execution_run_id": pl.String,
    "timestamp_start": pl.Datetime("us", "UTC"),
    "code": pl.String,
    "field": pl.String,
    "suggestions": pl.List(pl.String),
    "units": pl.String,
    "error": pl.String,
    "log": pl.String,
}


def inspect_failures(
    delta_root: str | os.PathLike[str],
    *,
    pipeline_run_id: str | None = None,
    storage_options: dict[str, str] | None = None,
    fs: AbstractFileSystem | None = None,
    files_root: str | os.PathLike[str] | None = None,
) -> pl.DataFrame:
    """Report every failure and its reason, once, at its narrowest scope.

    ``scope`` says what a row describes:

    - ``execution``: one failed execution. Optional diagnostics supply its
      structured fields and log reference.
    - ``unit``: units that failed without an execution record, such as those of
      a crashed worker. Units of a step that share an error share a row, and
      ``units`` lists their indexes, such as ``"0-3, 7"``. A long list is cut
      short and ends with the number of units.
    - ``step``: a step that failed for a reason that none of its other rows
      state, such as invalid inputs found before any unit ran.

    Unit and step rows have no execution ID, structured fields or log. Units that
    a cancellation stopped are reported too. A step cancelled before its units
    were recorded can have no stored reason. It has no row, and
    ``inspect_pipeline`` shows it as ``cancelled``.

    Args:
        delta_root: Path to Delta Lake root.
        pipeline_run_id: Exact run to inspect. Only the current attempt of each
            step number counts. A step submitted again after ``resume()`` gets
            a new number, so the failed step keeps its rows. Reused
            executions appear at their current logical positions while
            retaining source execution/log identity. None reports the failures
            of every attempt in every run at their origin steps, including
            attempts that a later one replaced.
        storage_options: Delta-rs storage options for cloud backends.
        fs: Filesystem for existence checks. Local if None.
        files_root: Managed carrier root; required for nonlocal/custom storage.

    Returns:
        DataFrame with columns: step, operation, scope, pipeline_run_id,
        step_name, execution_run_id, timestamp_start, code, field, suggestions,
        units, error, log. ``error`` is the full stored text and is never empty.
        ``operation`` is the step name when the step failed before an operation
        was recorded.
        ``timestamp_start`` is when the execution started, or the step attempt
        for unit and step rows; it is null when it was not recorded. ``log`` is
        the relative fragment ``YYYYMMDD/YYYYMMDDTHHMMSSffffffZ_executionID.log``;
        prefix it with ``<runs_dir>/logs/failures/``. Rows sort by start time,
        execution ID, then current step, oldest first.

    Raises:
        IncompatibleStoreError: The root lacks the current store-format contract.
        StoreIntegrityError: Required source or lifecycle evidence is incomplete.
            An initialized store without failures returns an empty frame.
    """
    from artisan.visualization.retained_inspect import retained_failures

    return retained_failures(
        open_configured_store(
            os.fspath(delta_root),
            files_root=None if files_root is None else os.fspath(files_root),
            fs=fs,
            storage_options=storage_options,
        ),
        pipeline_run_id=pipeline_run_id,
    )


def inspect_step(
    delta_root: str | os.PathLike[str],
    step_number: int,
    *,
    pipeline_run_id: str | None = None,
    step_run_id: str | None = None,
    storage_options: dict[str, str] | None = None,
    fs: AbstractFileSystem | None = None,
    files_root: str | os.PathLike[str] | None = None,
) -> pl.DataFrame:
    """One-row-per-artifact human-display summary for a given step.

    This helper is intended for quick terminal or notebook inspection and
    omits exact artifact IDs, roles, and metadata. For exact programmatic
    analysis, use ``ArtifactStore.provenance.load_accepted_membership_df``,
    ``read_metric_observations(...).to_dataframe()``, or ``project_lineage``.

    Args:
        delta_root: Path to Delta Lake root.
        step_number: Origin step by default, or current logical step when a
            run is selected.
        pipeline_run_id: Exact run whose accepted outputs to inspect. None
            selects artifacts by origin step across all runs.
        step_run_id: Exact attempt, including history. Must match the required
            step_number and any supplied pipeline_run_id.
        storage_options: Delta-rs storage options for cloud backends.
        fs: Filesystem for existence checks. Local if None.
        files_root: Managed carrier root; required for nonlocal/custom storage.

    Returns:
        DataFrame with columns: name, artifact_type, step, details.

    Raises:
        ValueError: An explicit attempt is unknown or conflicts with run/step.
    """
    empty = pl.DataFrame(
        schema={
            "name": pl.String,
            "artifact_type": pl.String,
            "step": pl.Int32,
            "details": pl.String,
        }
    )

    committer = open_configured_store(
        os.fspath(delta_root),
        files_root=None if files_root is None else os.fspath(files_root),
        fs=fs,
        storage_options=storage_options,
    )
    all_rows: list[dict[str, Any]] = []
    with read_view(committer) as view:
        membership = artifact_membership(
            view,
            pipeline_run_id=pipeline_run_id,
            step_run_id=step_run_id,
            step_number=step_number,
        )
        for kind in sorted(set(membership["artifact_type"])):
            ids = set(membership.filter(pl.col("artifact_type") == kind)["artifact_id"])
            if kind not in ArtifactTypes:
                all_rows.extend(
                    {
                        "name": artifact_id[:16],
                        "artifact_type": kind,
                        "step": step_number,
                        "details": "type not registered",
                    }
                    for artifact_id in ids
                )
                continue
            columns = (
                _INSPECT_STEP_ARRAY_COLUMNS
                if issubclass(ArtifactTypeDef.get_model(kind), ArrayArtifact)
                else None
            )
            rows = registered_rows(
                view, ArtifactTypeDef.get_table_path(kind), ids, columns=columns
            )
            for row in rows.iter_rows(named=True):
                all_rows.append(
                    {
                        "name": row.get("original_name") or row["artifact_id"][:16],
                        "artifact_type": kind,
                        "step": step_number,
                        "details": _build_details(kind, row),
                    }
                )

    if not all_rows:
        return empty

    return pl.DataFrame(all_rows).sort("name")


_METRICS_IDENTITY_SCHEMA: dict[str, DataType | DataTypeClass] = {
    "name": pl.String,
    "step": pl.Int32,
    "role": pl.String,
    "artifact_id": pl.String,
    "origin_step_number": pl.Int32,
}
_METRICS_RESERVED_COLUMNS = frozenset(_METRICS_IDENTITY_SCHEMA)


def inspect_metrics(
    delta_root: ArtifactStore | PublicationExport | str | os.PathLike[str],
    step_number: int | None = None,
    *,
    pipeline_run_id: str | None = None,
    step_name: str | None = None,
    step_run_id: str | None = None,
    all_steps: bool = False,
    role: str | None = None,
    round_digits: int | None = None,
    storage_options: dict[str, str] | None = None,
    fs: AbstractFileSystem | None = None,
    files_root: str | os.PathLike[str] | None = None,
) -> pl.DataFrame:
    """Parse metric artifacts into a Polars DataFrame with identity and values.

    Works transparently across a live store root, an open ``ArtifactStore``, a
    ``PublicationExport``, or a path to a publication export directory.
    Returns exact unrounded metric values by default alongside leading identity
    columns ``name``, ``step``, ``role``, ``artifact_id``, and
    ``origin_step_number``, trimming trailing ``_metrics`` from ``name``. When
    run-scoped (``pipeline_run_id`` or ``step_run_id`` provided), populates
    exact output ``role`` and logical ``step``. When unscoped, scans all metric
    artifacts at their origin steps with ``role=None``.

    Args:
        delta_root: Live Delta Lake root, open ``ArtifactStore``,
            ``PublicationExport``, or publication export directory path.
        step_number: Origin step by default, or current logical step when a
            run is selected. None includes all steps in the selected scope.
        pipeline_run_id: Exact run whose accepted metric outputs to inspect.
            None includes metrics across all runs at their origin steps.
        step_name: Optional step name filter (requires ``pipeline_run_id`` or
            ``step_run_id``). Selects the highest current ``step_number`` with
            this name unless ``step_number``, ``step_run_id``, or
            ``all_steps=True`` is specified.
        step_run_id: Exact attempt, including history on live stores or current
            attempts on publication exports. Must match any supplied run, step
            name, or step number.
        all_steps: When True, include all current positions matching
            ``step_name`` instead of only the highest ``step_number``. Cannot
            be combined with ``step_number`` or ``step_run_id``.
        role: Optional output role filter (requires ``pipeline_run_id`` or
            ``step_run_id``).
        round_digits: Decimal places for float rounding, or None (default) to
            preserve exact unrounded values.
        storage_options: Delta-rs storage options for cloud backends.
        fs: Filesystem for existence checks. Local if None.
        files_root: Managed carrier root; required for nonlocal/custom storage.

    Returns:
        DataFrame with leading columns ``name``, ``step``, ``role``,
        ``artifact_id``, ``origin_step_number``, followed by flattened metric
        keys, sorted by ``("step", "name", "role", "artifact_id")``.

    Raises:
        FileNotFoundError: If metrics table doesn't exist.
        ValueError: If ``all_steps=True`` is combined with ``step_number`` or
            ``step_run_id``, if ``step_name`` or ``role`` is passed without
            ``pipeline_run_id`` or ``step_run_id``, if an explicit attempt is
            unknown or conflicts with run/step/name, or if a flattened metric
            key collides with a reserved identity column.
    """
    _validate_all_steps(all_steps, step_number=step_number, step_run_id=step_run_id)
    if (step_name is not None or role is not None) and (
        pipeline_run_id is None and step_run_id is None
    ):
        msg = (
            "Filtering inspect_metrics by step_name or role requires "
            "pipeline_run_id or step_run_id"
        )
        raise ValueError(msg)

    store = _maybe_open_metrics_store(
        delta_root,
        files_root=files_root,
        fs=fs,
        storage_options=storage_options,
    )
    if store is not None:
        df = _read_metrics_from_store(
            store,
            pipeline_run_id=pipeline_run_id,
            step_name=step_name,
            step_number=step_number,
            step_run_id=step_run_id,
            all_steps=all_steps,
            role=role,
        )
    else:
        assert isinstance(delta_root, (str, os.PathLike))
        committer = open_configured_store(
            os.fspath(delta_root),
            files_root=None if files_root is None else os.fspath(files_root),
            fs=fs,
            storage_options=storage_options,
        )
        with read_view(committer) as view:
            membership = _metric_membership(
                view,
                pipeline_run_id=pipeline_run_id,
                step_name=step_name,
                step_number=step_number,
                step_run_id=step_run_id,
                all_steps=all_steps,
                role=role,
            )
            rows = registered_rows(
                view,
                ArtifactTypeDef.get_table_path("metric"),
                set(membership["artifact_id"]),
            )
            df = membership.join(rows, on="artifact_id")

    if df.is_empty():
        return pl.DataFrame(schema=_METRICS_IDENTITY_SCHEMA)

    parsed_rows = [
        _parse_metric_row(row, round_digits=round_digits)
        for row in df.iter_rows(named=True)
    ]
    result = pl.DataFrame(
        parsed_rows,
        infer_schema_length=None,
        schema_overrides=_METRICS_IDENTITY_SCHEMA,
    )

    if round_digits is not None:
        float_cols = [
            c for c in result.columns if result[c].dtype in (pl.Float64, pl.Float32)
        ]
        if float_cols:
            result = result.with_columns(
                [pl.col(c).round(round_digits) for c in float_cols]
            )

    return result.sort("step", "name", "role", "artifact_id")


def _maybe_open_metrics_store(
    delta_root: ArtifactStore | PublicationExport | str | os.PathLike[str],
    *,
    files_root: str | os.PathLike[str] | None,
    fs: AbstractFileSystem | None,
    storage_options: dict[str, str] | None,
) -> ArtifactStore | None:
    from fsspec.utils import get_protocol

    from artisan.storage._retained_publication import PublicationExport
    from artisan.storage.core.artifact_store import ArtifactStore
    from artisan.storage.publication import is_publication_export

    if isinstance(delta_root, ArtifactStore):
        if files_root is not None or fs is not None or storage_options is not None:
            msg = (
                "files_root, fs, and storage_options cannot be combined with "
                "an open ArtifactStore"
            )
            raise ValueError(msg)
        return delta_root
    if isinstance(delta_root, PublicationExport):
        return delta_root.open_store()
    root = os.fspath(delta_root)
    if (
        (fs is None or isinstance(fs, LocalFileSystem))
        and get_protocol(root) in {"file", "local"}
        and is_publication_export(root, fs=fs)
    ):
        local_path = Path(LocalFileSystem._strip_protocol(root))
        return PublicationExport(local_path).open_store()
    return None


def _read_metrics_from_store(
    store: ArtifactStore,
    *,
    pipeline_run_id: str | None,
    step_name: str | None,
    step_number: int | None,
    step_run_id: str | None,
    all_steps: bool = False,
    role: str | None,
) -> pl.DataFrame:
    from artisan.storage.core.store_read_scope import RetainedStoreReadScope

    scope = store._read_scope
    if isinstance(scope, RetainedStoreReadScope):
        with read_view(scope.committer) as view:
            membership = _metric_membership(
                view,
                pipeline_run_id=pipeline_run_id,
                step_name=step_name,
                step_number=step_number,
                step_run_id=step_run_id,
                all_steps=all_steps,
                role=role,
            )
            rows = registered_rows(
                view,
                ArtifactTypeDef.get_table_path("metric"),
                set(membership["artifact_id"]),
            )
            return membership.join(rows, on="artifact_id")

    scope_ctx = scope.activate() if scope is not None else nullcontext()
    with scope_ctx:
        if pipeline_run_id is None and step_run_id is None:
            index = store._scan(TablePath.ARTIFACT_INDEX).filter(
                pl.col("artifact_type") == "metric"
            )
            if step_number is not None:
                index = index.filter(pl.col("origin_step_number") == step_number)
            membership = index.select(
                "artifact_id",
                pl.col("origin_step_number")
                .cast(pl.Int32)
                .alias("current_step_number"),
                pl.lit(None, dtype=pl.String).alias("role"),
            ).collect()
        elif step_run_id is not None:
            raw_mem = _membership_for_step_run(
                store,
                pipeline_run_id=pipeline_run_id,
                step_name=step_name,
                step_number=step_number,
                step_run_id=step_run_id,
                role=role,
                artifact_type="metric",
                include_metadata=False,
            )
            membership = raw_mem.select(
                "artifact_id",
                pl.col("step_number").cast(pl.Int32).alias("current_step_number"),
                "role",
            )
        else:
            resolved_step_numbers = [step_number] if step_number is not None else None
            if step_name is not None and step_number is None and not all_steps:
                name_map = store.provenance.load_step_name_map(pipeline_run_id)
                highest = max(
                    (num for num, name in name_map.items() if name == step_name),
                    default=None,
                )
                if highest is None:
                    return pl.DataFrame(schema=_METRICS_IDENTITY_SCHEMA)
                resolved_step_numbers = [highest]
            raw_mem = store.provenance.load_accepted_membership_df(
                pipeline_run_id=pipeline_run_id,
                step_numbers=resolved_step_numbers,
                step_names=[step_name] if step_name is not None else None,
                artifact_type="metric",
                role=role,
            )
            membership = raw_mem.select(
                "artifact_id",
                pl.col("step_number").cast(pl.Int32).alias("current_step_number"),
                "role",
            )

        ids = set(membership["artifact_id"])
        if not ids:
            return pl.DataFrame(schema=_METRICS_IDENTITY_SCHEMA)
        metric_path = ArtifactTypeDef.get_table_path("metric")
        rows = (
            store._scan(metric_path)
            .filter(pl.col("artifact_id").is_in(sorted(ids)))
            .collect()
        )
        if rows.height != len(ids) or set(rows["artifact_id"]) != ids:
            msg = "Selected artifacts have missing or duplicate registered rows"
            raise StoreIntegrityError(msg)
        return membership.join(rows, on="artifact_id")


def _metric_membership(
    view: FixedStoreView,
    *,
    pipeline_run_id: str | None,
    step_name: str | None,
    step_number: int | None,
    step_run_id: str | None,
    all_steps: bool = False,
    role: str | None,
) -> pl.DataFrame:
    membership_schema: dict[str, DataType | DataTypeClass] = {
        "artifact_id": pl.String,
        "current_step_number": pl.Int32,
        "role": pl.String,
    }
    if pipeline_run_id is None and step_run_id is None:
        base = artifact_membership(
            view,
            pipeline_run_id=None,
            step_run_id=None,
            step_number=step_number,
            artifact_type="metric",
        )
        return base.select(
            "artifact_id",
            pl.col("current_step_number").cast(pl.Int32),
            pl.lit(None, dtype=pl.String).alias("role"),
        )

    from artisan.orchestration.engine.retained_artifact_query import _step_output_rows
    from artisan.storage.core.step_history import read_step_history, select_named_step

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

    usable = {
        state.step_run_id: state.step_number
        for state in states
        if state.status in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}
    }
    if not usable:
        return pl.DataFrame(schema=membership_schema)
    exports = _step_output_rows(view, list(usable), role=role, artifact_type="metric")
    if exports.is_empty():
        return pl.DataFrame(schema=membership_schema)
    selected: dict[tuple[int, str, str], str] = {}
    for srid, export_role, artifact_id, kind in exports.iter_rows():
        key = (usable[srid], export_role, artifact_id)
        if key in selected and selected[key] != kind:
            msg = "Exported content has conflicting artifact types"
            raise StoreIntegrityError(msg)
        selected[key] = kind

    return pl.DataFrame(
        [
            {
                "artifact_id": artifact_id,
                "current_step_number": current_step,
                "role": export_role,
            }
            for current_step, export_role, artifact_id in sorted(selected)
        ],
        schema=membership_schema,
    )


def _parse_metric_row(
    row: dict[str, Any], *, round_digits: int | None
) -> dict[str, Any]:
    name = row.get("original_name") or row["artifact_id"][:16]
    current_step = row.get("current_step_number")
    display_step = (
        current_step if current_step is not None else row["origin_step_number"]
    )
    if name.endswith("_metrics"):
        name = name[: -len("_metrics")]

    entry: dict[str, Any] = {
        "name": name,
        "step": display_step,
        "role": row.get("role"),
        "artifact_id": row["artifact_id"],
        "origin_step_number": row["origin_step_number"],
    }
    content = row.get("content")
    if content is None:
        return entry

    values = json.loads(
        content.decode("utf-8") if isinstance(content, bytes) else content
    )
    flat = flatten_dict(values)
    collisions = sorted(_METRICS_RESERVED_COLUMNS.intersection(flat))
    if collisions:
        cols = ", ".join(repr(col) for col in collisions)
        msg = (
            f"Metric key(s) {cols} collide with reserved columns "
            f"{sorted(_METRICS_RESERVED_COLUMNS)!r}; "
            "use read_metric_observations(..., layout='tidy')"
        )
        raise ValueError(msg)

    for key, value in flat.items():
        if round_digits is not None and isinstance(value, float):
            entry[key] = round(value, round_digits)
        else:
            entry[key] = value
    return entry


def inspect_csv(
    delta_root: str | os.PathLike[str],
    name: str | None = None,
    step_number: int | None = None,
    *,
    pipeline_run_id: str | None = None,
    step_name: str | None = None,
    step_run_id: str | None = None,
    all_steps: bool = False,
    storage_options: dict[str, str] | None = None,
    fs: AbstractFileSystem | None = None,
    files_root: str | os.PathLike[str] | None = None,
) -> pl.DataFrame:
    """Read CSVArtifact CSV content as a display-oriented Polars DataFrame.

    This helper concatenates CSV rows for quick inspection using ``_source``
    names rather than artifact IDs. For exact artifact identity and lineage
    joins, use ``ArtifactStore`` or ``project_lineage``.

    Args:
        delta_root: Path to Delta Lake root.
        name: Filter by original_name. Takes the first match.
        step_number: Origin step by default, or current logical step when a
            run is selected. None includes all steps in the selected scope.
        pipeline_run_id: Exact run whose accepted CSV outputs may match.
            None selects artifacts across all runs by origin step.
        step_name: Optional step name filter (requires ``pipeline_run_id`` or
            ``step_run_id``). Selects the highest current ``step_number`` with
            this name unless ``step_number``, ``step_run_id``, or
            ``all_steps=True`` is specified.
        step_run_id: Exact attempt, including history. Must match any supplied
            run, step name, or step; omitted positions are inferred from this
            attempt.
        all_steps: When True, include all current positions matching
            ``step_name`` instead of only the highest ``step_number``. Cannot
            be combined with ``step_number`` or ``step_run_id``.
        storage_options: Delta-rs storage options for cloud backends.
        fs: Filesystem for existence checks. Local if None.
        files_root: Managed carrier root; required for nonlocal/custom storage.

    Returns:
        DataFrame with the actual CSV data content.

    Raises:
        FileNotFoundError: If CSV table doesn't exist.
        ValueError: If ``all_steps=True`` is combined with ``step_number`` or
            ``step_run_id``, if ``step_name`` is passed without
            ``pipeline_run_id`` or ``step_run_id``, if no matching artifacts
            found, content is None, or an explicit attempt is unknown or
            conflicts with run/step/name.
    """
    _validate_all_steps(all_steps, step_number=step_number, step_run_id=step_run_id)
    if step_name is not None and pipeline_run_id is None and step_run_id is None:
        msg = (
            "Filtering inspect_csv by step_name requires pipeline_run_id or step_run_id"
        )
        raise ValueError(msg)

    committer = open_configured_store(
        os.fspath(delta_root),
        files_root=None if files_root is None else os.fspath(files_root),
        fs=fs,
        storage_options=storage_options,
    )
    with read_view(committer) as view:
        membership = artifact_membership(
            view,
            pipeline_run_id=pipeline_run_id,
            step_run_id=step_run_id,
            step_number=step_number,
            step_name=step_name,
            all_steps=all_steps,
            artifact_type="csv",
        )
        selected = view.scan(ArtifactTypeDef.get_table_path("csv")).filter(
            pl.col("artifact_id").is_in(membership["artifact_id"].to_list())
        )
        if name is not None:
            selected = selected.filter(pl.col("original_name") == name)
        ids = set(selected.select("artifact_id").collect()["artifact_id"])
        df = registered_rows(view, ArtifactTypeDef.get_table_path("csv"), ids)
    if df.is_empty():
        msg = "No matching CSV artifacts found"
        raise ValueError(msg)

    if name is not None:
        content = df["content"][0]
        if content is None:
            msg = f"Artifact '{name}' has no content (not hydrated)"
            raise ValueError(msg)
        return pl.read_csv(io.BytesIO(content))

    frames: list[pl.DataFrame] = []
    for row in df.iter_rows(named=True):
        content = row["content"]
        if content is None:
            continue
        source_name = row.get("original_name") or row["artifact_id"][:16]
        frame = pl.read_csv(io.BytesIO(content)).with_columns(
            pl.lit(source_name).alias("_source")
        )
        frames.append(frame)

    if not frames:
        msg = "All matching artifacts have no content (not hydrated)"
        raise ValueError(msg)

    return pl.concat(frames)


_INSPECT_STEP_ARRAY_COLUMNS = [
    "artifact_id",
    "original_name",
    "array_name",
    "dtype",
    "shape",
    "layout",
]

_INSPECT_ARRAY_COLUMNS = [
    "artifact_id",
    "origin_step_number",
    "original_name",
    "array_name",
    "n_body",
    "layout",
    "dtype",
    "shape",
    "value_shape",
    "axis_types",
    "axes",
    "units",
    "symmetry",
    "missing_semantics",
    "categories",
]

_INSPECT_ARRAYS_SCHEMA: dict[str, DataType | DataTypeClass] = {
    "name": pl.String,
    "artifact_type": pl.String,
    "step": pl.Int32,
    "array_name": pl.String,
    "n_body": pl.Int32,
    "layout": pl.String,
    "dtype": pl.String,
    "shape": pl.List(pl.Int64),
    "value_shape": pl.List(pl.Int64),
    "axis_types": pl.List(pl.String),
    "axis_names": pl.List(pl.String),
    "units": pl.String,
    "symmetry": pl.String,
    "missing_semantics": pl.String,
    "categories": pl.List(pl.String),
    "artifact_id": pl.String,
}


def inspect_arrays(
    delta_root: str | os.PathLike[str],
    step_number: int | None = None,
    *,
    array_name: str | None = None,
    artifact_type: str | None = None,
    pipeline_run_id: str | None = None,
    step_name: str | None = None,
    step_run_id: str | None = None,
    all_steps: bool = False,
    role: str | None = None,
    storage_options: dict[str, str] | None = None,
    fs: AbstractFileSystem | None = None,
    files_root: str | os.PathLike[str] | None = None,
) -> pl.DataFrame:
    """Inspect ArrayArtifact and subclass descriptors without reading payloads.

    An artifact whose type is not registered in this process may be an array.
    Unless ``artifact_type`` is given, it has a row with only ``name``,
    ``artifact_type``, ``step`` and ``artifact_id``, whatever ``array_name`` is
    selected. Load the module that registers the type to read the rest.

    Args:
        delta_root: Path to Delta Lake root.
        step_number: Origin step by default, or current logical step when a
            run is selected. None includes all steps in the selected scope.
        array_name: Optional filter matching ``array_name``.
        artifact_type: Optional registered ``ArrayArtifact`` (or subclass) type
            key. When None, discovers all registered ``ArrayArtifact`` subclasses.
        pipeline_run_id: Exact run whose accepted array outputs to inspect.
            None includes arrays across all runs at their origin steps.
        step_name: Optional step name filter (requires ``pipeline_run_id`` or
            ``step_run_id``). Selects the highest current ``step_number`` with
            this name unless ``step_number``, ``step_run_id``, or
            ``all_steps=True`` is specified.
        step_run_id: Exact attempt, including history. Must match any supplied
            run, step name, or step; omitted positions are inferred from this
            attempt.
        all_steps: When True, include all current positions matching
            ``step_name`` instead of only the highest ``step_number``. Cannot
            be combined with ``step_number`` or ``step_run_id``.
        role: Optional output role filter (requires ``pipeline_run_id`` or
            ``step_run_id``).
        storage_options: Delta-rs storage options for cloud backends.
        fs: Filesystem for existence checks. Local if None.
        files_root: Managed carrier root; required for nonlocal/custom storage.

    Returns:
        DataFrame with columns: name, artifact_type, step, array_name, n_body,
        layout, dtype, shape, value_shape, axis_types, axis_names, units,
        symmetry, missing_semantics, categories, artifact_id, sorted by
        ``("step", "name", "array_name")``.

    Raises:
        ApplicationRegistrationError: If ``artifact_type`` is unknown.
        ValueError: If ``all_steps=True`` is combined with ``step_number`` or
            ``step_run_id``, if ``step_name`` or ``role`` is passed without
            ``pipeline_run_id`` or ``step_run_id``, if ``artifact_type`` is not
            an ``ArrayArtifact`` subclass, or if an explicit attempt is unknown
            or conflicts with run/step/name.
    """
    _validate_all_steps(all_steps, step_number=step_number, step_run_id=step_run_id)
    if (step_name is not None or role is not None) and (
        pipeline_run_id is None and step_run_id is None
    ):
        msg = (
            "Filtering inspect_arrays by step_name or role requires "
            "pipeline_run_id or step_run_id"
        )
        raise ValueError(msg)

    target_types: tuple[str, ...]
    if artifact_type is not None:
        model = ArtifactTypeDef.get_model(artifact_type)
        if not issubclass(model, ArrayArtifact):
            msg = f"Artifact type {artifact_type!r} is not an ArrayArtifact"
            raise ValueError(msg)
        target_types = (str(artifact_type),)
    else:
        target_types = tuple(
            sorted(
                str(key)
                for key, defn in ArtifactTypeDef.get_all().items()
                if issubclass(defn.model, ArrayArtifact)
            )
        )

    committer = open_configured_store(
        os.fspath(delta_root),
        files_root=None if files_root is None else os.fspath(files_root),
        fs=fs,
        storage_options=storage_options,
    )
    entries: list[dict[str, Any]] = []
    with read_view(committer) as view:
        membership = artifact_membership(
            view,
            pipeline_run_id=pipeline_run_id,
            step_run_id=step_run_id,
            step_number=step_number,
            step_name=step_name,
            all_steps=all_steps,
            role=role,
            artifact_type=str(artifact_type) if artifact_type is not None else None,
        )
        for kind in sorted(set(membership["artifact_type"])):
            sub = membership.filter(pl.col("artifact_type") == kind)
            if kind not in ArtifactTypes:
                entries.extend(
                    {
                        "name": row["artifact_id"][:16],
                        "artifact_type": kind,
                        "step": row["current_step_number"],
                        "artifact_id": row["artifact_id"],
                    }
                    for row in sub.iter_rows(named=True)
                )
                continue
            if kind not in target_types:
                continue
            ids = set(sub["artifact_id"])
            rows = registered_rows(
                view,
                ArtifactTypeDef.get_table_path(kind),
                ids,
                columns=_INSPECT_ARRAY_COLUMNS,
            )
            joined = sub.select("artifact_id", "current_step_number").join(
                rows, on="artifact_id"
            )
            for row in joined.iter_rows(named=True):
                if array_name is not None and row.get("array_name") != array_name:
                    continue
                current_step = row.get("current_step_number")
                display_step = (
                    current_step
                    if current_step is not None
                    else row["origin_step_number"]
                )
                axes_raw = row.get("axes")
                axis_names = (
                    [axis.get("name") for axis in json.loads(axes_raw)]
                    if axes_raw is not None
                    else None
                )
                entries.append(
                    {
                        "name": row.get("original_name") or row["artifact_id"][:16],
                        "artifact_type": kind,
                        "step": display_step,
                        "array_name": row.get("array_name"),
                        "n_body": row.get("n_body"),
                        "layout": row.get("layout"),
                        "dtype": row.get("dtype"),
                        "shape": json.loads(row["shape"])
                        if row.get("shape") is not None
                        else None,
                        "value_shape": json.loads(row["value_shape"])
                        if row.get("value_shape") is not None
                        else None,
                        "axis_types": json.loads(row["axis_types"])
                        if row.get("axis_types") is not None
                        else None,
                        "axis_names": axis_names,
                        "units": row.get("units"),
                        "symmetry": row.get("symmetry"),
                        "missing_semantics": row.get("missing_semantics"),
                        "categories": json.loads(row["categories"])
                        if row.get("categories") is not None
                        else None,
                        "artifact_id": row["artifact_id"],
                    }
                )

    if not entries:
        return pl.DataFrame(schema=_INSPECT_ARRAYS_SCHEMA)

    return pl.DataFrame(entries, schema=_INSPECT_ARRAYS_SCHEMA).sort(
        "step", "name", "array_name"
    )


def _format_size(size: int) -> str:
    """Format a byte count as a human-readable string."""
    if size >= 1_000_000:
        return f"{size / 1_000_000:.1f} MB"
    if size >= 1_000:
        return f"{size / 1_000:.1f} KB"
    return f"{size} B"


def _build_details(artifact_type: str, row: dict[str, Any]) -> str:
    """Return a type-specific summary string for an artifact row."""
    if artifact_type == "csv":
        row_count = row.get("row_count")
        columns_json = row.get("columns")
        if row_count is not None and columns_json:
            cols = (
                json.loads(columns_json)
                if isinstance(columns_json, str)
                else columns_json
            )
            return f"{row_count} rows, {len(cols)} cols"
        size = row.get("size_bytes")
        if size is not None:
            return _format_size(size)
        return "-"

    if artifact_type == "metric":
        content = row.get("content")
        if content is None:
            return "-"
        try:
            values = json.loads(
                content.decode("utf-8") if isinstance(content, bytes) else content
            )
            keys = list(values.keys())[:4]
            suffix = ", ..." if len(values) > 4 else ""
            return ", ".join(keys) + suffix
        except (json.JSONDecodeError, UnicodeDecodeError):
            return "-"

    elif artifact_type == "config":
        content = row.get("content")
        if content is None:
            return "-"
        try:
            values = json.loads(
                content.decode("utf-8") if isinstance(content, bytes) else content
            )
            return f"{len(values)} params"
        except (json.JSONDecodeError, UnicodeDecodeError):
            return "-"

    elif artifact_type == "file_ref":
        size = row.get("size_bytes")
        if size is not None:
            return _format_size(size)
        return "-"

    elif artifact_type == "appendable":
        record_id = row.get("record_id")
        if record_id is not None:
            return str(record_id)
        return "-"

    if artifact_type in ArtifactTypes:
        model = ArtifactTypeDef.get_model(artifact_type)
        if issubclass(model, ArrayArtifact):
            array_name = row.get("array_name")
            dtype = row.get("dtype")
            shape_raw = row.get("shape")
            layout = row.get("layout")
            if (
                array_name is not None
                and dtype is not None
                and shape_raw is not None
                and layout is not None
            ):
                shape = (
                    json.loads(shape_raw) if isinstance(shape_raw, str) else shape_raw
                )
                return f"{array_name} {dtype} {shape} {layout}"
            return "-"

    return "-"
