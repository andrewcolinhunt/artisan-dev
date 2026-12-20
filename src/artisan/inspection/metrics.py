"""Bounded metric schema discovery and exact unrounded metric value views."""

from __future__ import annotations

from typing import Any

from pydantic import StrictInt

from artisan.inspection._boundary import validate_int_range
from artisan.inspection._evidence import ensure_fits
from artisan.inspection._pagination import paginate, reject_cursor
from artisan.schemas.execution.storage_config import StorageConfig


def inspect_metrics_payload(
    root: str,
    *,
    pipeline_run_id: str,
    step_name: str | None = None,
    step_number: int | None = None,
    step_run_id: str | None = None,
    role: str | None = None,
    view: str = "schema",
    metric_paths: list[list[str]] | None = None,
    metadata_keys: list[str] | None = None,
    limit: StrictInt = 50,
    cursor: str | None = None,
    files_root: str | None = None,
    storage: StorageConfig | None = None,
) -> dict[str, Any]:
    """Discover exact metric schema or page exact unrounded metric values."""
    from artisan.storage.io.retained_store import open_configured_store
    from artisan.visualization.retained_outcomes import (
        read_retained_metric_schema,
        read_retained_metric_values,
    )

    committer = open_configured_store(root, files_root=files_root, storage=storage)
    if view == "schema":
        reject_cursor(cursor)
        schema = read_retained_metric_schema(
            committer,
            pipeline_run_id=pipeline_run_id,
            step_name=step_name,
            step_number=step_number,
            step_run_id=step_run_id,
            role=role,
        )
        return ensure_fits(
            {
                "projection_version": "1",
                "follow_up": None,
                "view": "schema",
                **schema.model_dump(mode="json"),
            },
            hint="Inspect this step's metrics directly with Python read_metric_schema().",
        )

    validate_int_range(limit, field="limit", minimum=1, maximum=100)
    keys = sorted(set(metadata_keys or []))
    values_set = read_retained_metric_values(
        committer,
        pipeline_run_id=pipeline_run_id,
        step_name=step_name,
        step_number=step_number,
        step_run_id=step_run_id,
        role=role,
        metric_paths=metric_paths,
        metadata_keys=keys,
    )
    rows: list[dict[str, Any]] = []
    for record in values_set.records:
        row: dict[str, Any] = {
            "artifact_id": record.artifact_id,
            "original_name": record.original_name,
            "origin_step_number": record.origin_step_number,
            "values": record.values,
        }
        if keys:
            row["metadata"] = record.metadata if record.metadata is not None else {}
        rows.append(row)

    header = {
        "view": "values",
        "selection": values_set.selection.model_dump(mode="json"),
        "available_roles": values_set.available_roles,
        "population_status": values_set.population_status,
        "role_validation": values_set.role_validation,
        "reason": values_set.reason,
    }
    arguments: dict[str, Any] = {
        "pipeline_run_id": values_set.selection.pipeline_run_id,
        "step_name": values_set.selection.step_name,
        "step_number": values_set.selection.step_number,
        "step_run_id": values_set.selection.step_run_id,
        "role": values_set.selection.role,
        "view": "values",
        "metric_paths": metric_paths,
        "metadata_keys": keys,
    }
    return paginate(
        rows,
        limit,
        cursor,
        capability="inspect_metrics",
        arguments=arguments,
        scope=root,
        header=header,
        omitted_fields=["items.metadata"]
        if not keys
        else ["items.metadata.unselected_keys"],
        hint="Select narrower metric_paths, use view='schema', or inspect with Python ArtifactStore.",
    )
