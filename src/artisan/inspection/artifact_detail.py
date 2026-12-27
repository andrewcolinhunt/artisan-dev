"""Bounded single-artifact inspection and zero-payload ArrayArtifact listings."""

from __future__ import annotations

import io
import json
from typing import Any

import polars as pl
from pydantic import StrictInt

from artisan.errors import ArtifactIntegrityError, StoreIntegrityError
from artisan.inspection._boundary import invalid_input, validate_int_range
from artisan.inspection._evidence import ensure_fits
from artisan.inspection._pagination import paginate, reject_cursor
from artisan.schemas.artifact.array import ArrayArtifact
from artisan.schemas.artifact.execution_config import find_artifact_references
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.storage.core.artifact_query import _parse_metadata
from artisan.storage.core.committed_scan import (
    filter_committed_rows,
    verify_snapshot_effect,
)
from artisan.storage.core.step_history import read_step_history
from artisan.storage.io.retained_store import open_configured_store
from artisan.visualization._read import (
    read_view,
    registered_rows,
    select_step_attempt,
)
from artisan.visualization.inspect import _INSPECT_ARRAY_COLUMNS, inspect_arrays
from artisan.visualization.outcomes import (
    _decode_content,
    _json_value_type,
    _walk_metric_object,
)

_INLINE_CONTENT_TYPES = frozenset({"metric", "config", "csv"})
_SAFE_SCALAR_FIELDS = (
    "size_bytes",
    "length",
    "row_count",
    "record_id",
    "num_residues",
    "num_atoms",
    "num_chains",
    "model_family",
)


def inspect_artifact_payload(
    root: str,
    *,
    artifact_id: str,
    view: str = "summary",
    metadata_keys: list[str] | None = None,
    row_limit: StrictInt = 25,
    cursor: str | None = None,
    files_root: str | None = None,
    storage: StorageConfig | None = None,
) -> dict[str, Any]:
    """Inspect one committed artifact's bounded descriptor summary or inline content."""
    committer = open_configured_store(root, files_root=files_root, storage=storage)
    keys = sorted(set(metadata_keys or []))

    with read_view(committer) as (snapshot, _view):
        index_table = TablePath.ARTIFACT_INDEX.value
        physical_index = snapshot.snapshot(index_table)
        frames = [
            frame.filter(pl.col("artifact_id") == artifact_id)
            for frame in physical_index.iter_frames()
        ]
        index_rows = (
            pl.concat(frames) if frames else pl.DataFrame(schema=physical_index.schema)
        )
        index_rows = filter_committed_rows(index_rows, index_table, snapshot.controls)
        if index_rows.height == 0:
            invalid_input(
                "artifact_id",
                "Artifact not found in store; verify the ID with query_artifacts or get_step_result.",
            )
        if index_rows.height > 1:
            msg = "Artifact index contains duplicate entries for the same artifact_id"
            raise StoreIntegrityError(msg)
        owner = index_rows["logical_commit_id"][0]
        verify_snapshot_effect(
            snapshot.completed_control_plan(owner),
            index_table,
            physical_index,
            snapshot.controls,
        )
        index_row = index_rows.row(0, named=True)
        artifact_type = str(index_row["artifact_type"])
        origin_step_number = index_row["origin_step_number"]
        index_metadata = _parse_metadata(index_row["metadata"])

        table_path = ArtifactTypeDef.get_table_path(artifact_type)
        model = ArtifactTypeDef.get_model(artifact_type)
        is_array = issubclass(model, ArrayArtifact)
        columns = [*_INSPECT_ARRAY_COLUMNS, "metadata"] if is_array else None
        rows = registered_rows(snapshot, table_path, {artifact_id}, columns=columns)
        row = rows.row(0, named=True)

    metadata = (
        _parse_metadata(row["metadata"])
        if "metadata" in row and row["metadata"] is not None
        else index_metadata
    )
    metadata_keys_present = sorted(metadata.keys())
    selected_metadata = (
        {key: metadata[key] for key in keys if key in metadata} if keys else None
    )
    content_available_inline = artifact_type in _INLINE_CONTENT_TYPES
    header: dict[str, Any] = {
        "artifact_id": artifact_id,
        "artifact_type": artifact_type,
        "original_name": row.get("original_name"),
        "extension": row.get("extension"),
        "origin_step_number": origin_step_number,
        "metadata_keys_present": metadata_keys_present,
        "metadata": selected_metadata,
        "content_available_inline": content_available_inline,
    }

    if view == "summary":
        reject_cursor(cursor)
        summary = _build_artifact_summary(artifact_type, model, is_array, row)
        return ensure_fits(
            {
                "projection_version": "1",
                "follow_up": None,
                **header,
                "view": "summary",
                "summary": summary,
            },
            hint="Inspect this artifact directly with Python ArtifactStore.",
        )

    if not content_available_inline:
        invalid_input(
            "view",
            f"Inline content is not supported for artifact type {artifact_type!r}; "
            "use view='summary' or hydrate in Python with ArtifactStore.get_artifact(artifact_id, hydrate=True).",
        )

    raw_content = row.get("content")
    if not isinstance(raw_content, bytes):
        msg = "Persisted artifact content bytes are missing or invalid"
        raise ArtifactIntegrityError(msg)

    if artifact_type == "metric":
        reject_cursor(cursor)
        values = _decode_json_bytes(raw_content)
        return ensure_fits(
            {
                "projection_version": "1",
                "follow_up": None,
                **header,
                "view": "content",
                "content_kind": "metric",
                "artifact_references": None,
                "content": values,
            },
            hint="Use view='summary' or inspect this metric with Python ArtifactStore.",
        )

    if artifact_type == "config":
        reject_cursor(cursor)
        values = _decode_json_bytes(raw_content)
        refs = sorted(set(find_artifact_references(values)))
        return ensure_fits(
            {
                "projection_version": "1",
                "follow_up": None,
                **header,
                "view": "content",
                "content_kind": "config",
                "artifact_references": refs,
                "content": values,
            },
            hint="Use view='summary' or inspect this config with Python ArtifactStore.",
        )

    validate_int_range(row_limit, field="row_limit", minimum=1, maximum=100)
    frame = pl.read_csv(io.BytesIO(raw_content))
    dtypes = {col: str(dtype) for col, dtype in frame.schema.items()}
    csv_header = {
        **header,
        "view": "content",
        "content_kind": "csv",
        "columns": list(frame.columns),
        "dtypes": dtypes,
        "row_count": frame.height,
    }
    return paginate(
        frame.to_dicts(),
        row_limit,
        cursor,
        capability="inspect_artifact",
        arguments={
            "artifact_id": artifact_id,
            "view": "content",
            "metadata_keys": keys,
        },
        scope=root,
        header=csv_header,
        limit_key="row_limit",
        hint="Request a smaller row_limit or inspect this CSV with Python inspect_csv().",
    )


def _decode_json_bytes(raw: bytes) -> dict[str, Any]:
    values, reason = _decode_content(raw)
    if reason is not None or values is None:
        msg = f"Persisted JSON content is invalid ({reason})"
        raise ArtifactIntegrityError(msg)
    return values


def _decode_json_list(raw: Any) -> list[Any] | None:
    if raw is None:
        return None
    if isinstance(raw, list):
        return raw
    if isinstance(raw, str):
        parsed = json.loads(raw)
        return parsed if isinstance(parsed, list) else None
    return None


def _build_artifact_summary(
    artifact_type: str,
    model: type[Any],
    is_array: bool,
    row: dict[str, Any],
) -> dict[str, Any]:
    if artifact_type == "metric":
        raw = row.get("content")
        if not isinstance(raw, bytes):
            return {"size_bytes": 0, "top_level_keys": [], "fields": []}
        values = _decode_json_bytes(raw)
        leaves: dict[tuple[str, ...], Any] = {}
        _walk_metric_object(values, (), leaves)
        return {
            "size_bytes": len(raw),
            "top_level_keys": sorted(values.keys()),
            "fields": [
                {"path": list(path), "value_type": _json_value_type(leaves[path])}
                for path in sorted(leaves)
            ],
        }

    if artifact_type == "config":
        raw = row.get("content")
        if not isinstance(raw, bytes):
            return {"size_bytes": 0, "top_level_keys": [], "artifact_references": []}
        values = _decode_json_bytes(raw)
        return {
            "size_bytes": len(raw),
            "top_level_keys": sorted(values.keys()),
            "artifact_references": sorted(set(find_artifact_references(values))),
        }

    if artifact_type == "csv":
        raw = row.get("content")
        columns = _decode_json_list(row.get("columns"))
        dtypes: dict[str, str] = {}
        row_count = row.get("row_count")
        size_bytes = row.get("size_bytes")
        if isinstance(raw, bytes):
            size_bytes = len(raw) if size_bytes is None else size_bytes
            frame = pl.read_csv(io.BytesIO(raw))
            columns = list(frame.columns)
            dtypes = {col: str(dtype) for col, dtype in frame.schema.items()}
            row_count = frame.height if row_count is None else row_count
        return {
            "columns": columns or [],
            "dtypes": dtypes,
            "row_count": row_count,
            "size_bytes": size_bytes,
        }

    if is_array:
        return {
            "array_name": row.get("array_name"),
            "n_body": row.get("n_body"),
            "layout": row.get("layout"),
            "dtype": row.get("dtype"),
            "shape": _decode_json_list(row.get("shape")),
            "value_shape": _decode_json_list(row.get("value_shape")),
            "axis_types": _decode_json_list(row.get("axis_types")),
            "units": row.get("units"),
            "symmetry": row.get("symmetry"),
            "missing_semantics": row.get("missing_semantics"),
            "categories": _decode_json_list(row.get("categories")),
        }

    locator_fields = set(getattr(model, "LOCATOR_FIELDS", ()))
    summary: dict[str, Any] = {}
    for field in _SAFE_SCALAR_FIELDS:
        if field in locator_fields or field not in row:
            continue
        value = row[field]
        if value is not None and isinstance(value, (int, float, str, bool)):
            summary[field] = value
    return summary


def inspect_arrays_payload(
    root: str,
    *,
    pipeline_run_id: str,
    step_name: str | None = None,
    step_number: int | None = None,
    step_run_id: str | None = None,
    array_name: str | None = None,
    artifact_type: str | None = None,
    limit: StrictInt = 50,
    cursor: str | None = None,
    files_root: str | None = None,
    storage: StorageConfig | None = None,
) -> dict[str, Any]:
    """List ArrayArtifact descriptors for a run or step without reading binary payloads."""
    validate_int_range(limit, field="limit", minimum=1, maximum=100)
    committer = open_configured_store(root, files_root=files_root, storage=storage)

    resolved_name = step_name
    resolved_number = step_number
    resolved_run_id = step_run_id

    has_step_filter = (
        step_name is not None or step_number is not None or step_run_id is not None
    )
    if has_step_filter:
        with committer._read_snapshot() as snapshot:
            _, attempts = read_step_history(snapshot)
            state = select_step_attempt(
                attempts,
                pipeline_run_id=pipeline_run_id,
                step_name=step_name,
                step_number=step_number,
                step_run_id=step_run_id,
                allow_missing=True,
            )
        if state is None:
            header = {
                "pipeline_run_id": pipeline_run_id,
                "step_name": resolved_name,
                "step_number": resolved_number,
                "step_run_id": resolved_run_id,
            }
            return paginate(
                [],
                limit,
                cursor,
                capability="inspect_arrays",
                arguments={
                    **header,
                    "array_name": array_name,
                    "artifact_type": artifact_type,
                },
                scope=root,
                header=header,
            )
        resolved_name = state.step_name
        resolved_number = state.step_number
        resolved_run_id = state.step_run_id

    try:
        frame = inspect_arrays(
            root,
            step_number=resolved_number,
            array_name=array_name,
            artifact_type=artifact_type,
            pipeline_run_id=pipeline_run_id,
            step_run_id=resolved_run_id,
            fs=storage.filesystem() if storage is not None else None,
            storage_options=storage.delta_storage_options()
            if storage is not None
            else None,
            files_root=files_root,
        )
    except ValueError as exc:
        invalid_input("artifact_type", str(exc))

    header = {
        "pipeline_run_id": pipeline_run_id,
        "step_name": resolved_name,
        "step_number": resolved_number,
        "step_run_id": resolved_run_id,
    }
    return paginate(
        frame.to_dicts(),
        limit,
        cursor,
        capability="inspect_arrays",
        arguments={
            **header,
            "array_name": array_name,
            "artifact_type": artifact_type,
        },
        scope=root,
        header=header,
        hint="Filter by step_number, array_name, or artifact_type to narrow results.",
    )
