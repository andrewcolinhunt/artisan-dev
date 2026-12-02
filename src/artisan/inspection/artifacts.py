"""Bounded artifact references preserving accepted occurrence membership."""

from __future__ import annotations

from typing import Any

from pydantic import StrictInt

from artisan.inspection._boundary import validate_int_range
from artisan.inspection._pagination import paginate
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.storage.core.artifact_query import ArtifactRef


def artifact_payload(
    root: str,
    artifact_type: str | None,
    pipeline_run_id: str | None,
    metadata_keys: list[str] | None,
    limit: StrictInt,
    cursor: str | None,
    *,
    files_root: str | None = None,
    storage: StorageConfig | None = None,
) -> dict[str, Any]:
    """Project accepted references with selected top-level metadata keys."""
    from artisan.storage.core.artifact_query import query_artifacts

    validate_int_range(limit, field="limit", minimum=1, maximum=100)
    refs = query_artifacts(
        root,
        artifact_type=artifact_type,
        pipeline_run_id=pipeline_run_id,
        files_root=files_root,
        storage=storage,
    )
    return _artifact_page(
        refs,
        root=root,
        capability="query_artifacts",
        arguments={"artifact_type": artifact_type, "pipeline_run_id": pipeline_run_id},
        metadata_keys=metadata_keys,
        limit=limit,
        cursor=cursor,
    )


def named_step_artifact_payload(
    root: str,
    *,
    pipeline_run_id: str,
    step_name: str,
    artifact_type: str | None,
    metadata_keys: list[str] | None,
    limit: StrictInt,
    cursor: str | None,
    files_root: str | None = None,
    storage: StorageConfig | None = None,
) -> dict[str, Any]:
    """Project accepted references from the highest matching current position."""
    from artisan.orchestration.engine.retained_artifact_query import (
        query_named_step_artifacts,
    )
    from artisan.storage.io.retained_store import open_configured_store

    validate_int_range(limit, field="limit", minimum=1, maximum=100)
    refs = query_named_step_artifacts(
        open_configured_store(root, files_root=files_root, storage=storage),
        pipeline_run_id=pipeline_run_id,
        step_name=step_name,
        artifact_type=artifact_type,
    )
    return _artifact_page(
        refs,
        root=root,
        capability="get_step_result",
        arguments={
            "artifact_type": artifact_type,
            "pipeline_run_id": pipeline_run_id,
            "step_name": step_name,
        },
        metadata_keys=metadata_keys,
        limit=limit,
        cursor=cursor,
    )


def _artifact_page(
    refs: list[ArtifactRef],
    *,
    root: str,
    capability: str,
    arguments: dict[str, str | None],
    metadata_keys: list[str] | None,
    limit: int,
    cursor: str | None,
) -> dict[str, Any]:
    keys = sorted(set(metadata_keys or []))
    rows = []
    for ref in refs:
        row = ref.model_dump(exclude={"metadata"})
        if keys:
            row["metadata"] = {
                key: ref.metadata[key] for key in keys if key in ref.metadata
            }
        rows.append(row)
    return paginate(
        rows,
        limit,
        cursor,
        capability=capability,
        arguments={**arguments, "metadata_keys": keys},
        scope=root,
        omitted_fields=["items.metadata"]
        if not keys
        else ["items.metadata.unselected_keys"],
        hint="Request fewer metadata_keys, or omit metadata; inspect the source/Python reference if identity cannot fit.",
    )
