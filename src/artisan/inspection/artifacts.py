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
    step_name: str | None = None,
    step_number: int | None = None,
    step_run_id: str | None = None,
    role: str | None = None,
    artifact_type: str | None = None,
    metadata_keys: list[str] | None = None,
    limit: StrictInt = 50,
    cursor: str | None = None,
    files_root: str | None = None,
    storage: StorageConfig | None = None,
) -> dict[str, Any]:
    """Project accepted step exports preserving output role and exact attempt identity."""
    from artisan.orchestration.engine.retained_artifact_query import (
        query_step_artifacts,
    )
    from artisan.storage.io.retained_store import open_configured_store

    validate_int_range(limit, field="limit", minimum=1, maximum=100)
    result = query_step_artifacts(
        open_configured_store(root, files_root=files_root, storage=storage),
        pipeline_run_id=pipeline_run_id,
        step_name=step_name,
        step_number=step_number,
        step_run_id=step_run_id,
        role=role,
        artifact_type=artifact_type,
    )
    resolved_name = result.state.step_name if result.state is not None else step_name
    resolved_number = (
        result.state.step_number if result.state is not None else step_number
    )
    resolved_run_id = (
        result.state.step_run_id if result.state is not None else step_run_id
    )
    keys = sorted(set(metadata_keys or []))
    rows: list[dict[str, Any]] = []
    for export_role, ref in result.items:
        row = ref.model_dump(exclude={"metadata"})
        row["role"] = export_role
        if keys:
            row["metadata"] = {
                key: ref.metadata[key] for key in keys if key in ref.metadata
            }
        rows.append(row)

    header = {
        "pipeline_run_id": pipeline_run_id,
        "step_name": resolved_name,
        "step_number": resolved_number,
        "step_run_id": resolved_run_id,
        "available_roles": list(result.available_roles),
    }
    return paginate(
        rows,
        limit,
        cursor,
        capability="get_step_result",
        arguments={
            "pipeline_run_id": pipeline_run_id,
            "step_name": resolved_name,
            "step_number": resolved_number,
            "step_run_id": resolved_run_id,
            "role": role,
            "artifact_type": artifact_type,
            "metadata_keys": keys,
        },
        scope=root,
        header=header,
        omitted_fields=["items.metadata"]
        if not keys
        else ["items.metadata.unselected_keys"],
        hint="Request fewer metadata_keys, filter by role, or inspect the source in Python.",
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
