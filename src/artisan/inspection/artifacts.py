"""Bounded artifact references preserving accepted occurrence membership."""

from __future__ import annotations

from typing import Any

from pydantic import StrictInt

from artisan.inspection._boundary import validate_int_range
from artisan.inspection._pagination import paginate
from artisan.schemas.execution.storage_config import StorageConfig


def artifact_payload(
    root: str,
    artifact_type: str | None,
    pipeline_run_id: str | None,
    metadata_keys: list[str] | None,
    limit: StrictInt,
    cursor: str | None,
    *,
    step_name: str | None = None,
    files_root: str | None = None,
    storage: StorageConfig | None = None,
) -> dict[str, Any]:
    """Project accepted references with selected top-level metadata keys."""
    from artisan.orchestration.engine.retained_artifact_query import (
        _references_for_states,
    )
    from artisan.orchestration.engine.retained_run_status import read_named_current_step
    from artisan.storage.core.artifact_query import query_artifacts
    from artisan.storage.io.retained_store import open_configured_store

    validate_int_range(limit, field="limit", minimum=1, maximum=100)
    keys = sorted(set(metadata_keys or []))
    args = {
        "artifact_type": artifact_type,
        "pipeline_run_id": pipeline_run_id,
        "metadata_keys": keys,
    }
    capability = "query_artifacts"
    if step_name is None:
        refs = query_artifacts(
            root,
            artifact_type=artifact_type,
            pipeline_run_id=pipeline_run_id,
            files_root=files_root,
            storage=storage,
        )
    else:
        assert pipeline_run_id is not None
        args["step_name"] = step_name
        capability = "get_step_result"
        committer = open_configured_store(root, files_root=files_root, storage=storage)
        with committer._read_snapshot() as snapshot:
            state = read_named_current_step(snapshot, pipeline_run_id, step_name)
            refs = (
                _references_for_states(
                    snapshot,
                    [state],
                    pipeline_run_id=pipeline_run_id,
                    artifact_type=artifact_type,
                )
                if state is not None
                else []
            )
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
        arguments=args,
        scope=root,
        omitted_fields=["items.metadata"]
        if not keys
        else ["items.metadata.unselected_keys"],
        hint="Request fewer metadata_keys, or omit metadata; inspect the source/Python reference if identity cannot fit.",
    )
