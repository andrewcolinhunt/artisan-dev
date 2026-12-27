"""Bounded run history and lineage rows from the DataFrame readers."""

from __future__ import annotations

from typing import Any

from pydantic import StrictInt

from artisan.inspection._pagination import paginate
from artisan.provenance.projection import AncestorSpec, AnchorSpec, DescendantSpec
from artisan.schemas.execution.storage_config import StorageConfig


def history_payload(
    root: str,
    *,
    limit: StrictInt,
    cursor: str | None,
    files_root: str | None = None,
    storage: StorageConfig | None = None,
    **filters: Any,
) -> dict[str, Any]:
    """Page the rows of ``read_history`` for one store."""
    from artisan.visualization.history import read_history

    rows = read_history(root, files_root=files_root, storage=storage, **filters)
    return paginate(
        rows.to_dicts(),
        limit,
        cursor,
        capability="query_history",
        arguments=filters,
        scope=root,
        hint="Inspect the source with read_history in Python.",
    )


def lineage_payload(
    root: str,
    *,
    anchor: AnchorSpec,
    ancestors: dict[str, AncestorSpec] | None,
    descendants: dict[str, DescendantSpec] | None,
    limit: StrictInt,
    cursor: str | None,
    files_root: str | None = None,
    storage: StorageConfig | None = None,
) -> dict[str, Any]:
    """Page the rows of ``project_lineage`` for one store."""
    from artisan.provenance.projection import project_lineage
    from artisan.storage.core.artifact_store import ArtifactStore

    storage = storage or StorageConfig()
    store = ArtifactStore(
        root,
        fs=storage.filesystem(),
        storage_options=storage.delta_storage_options(),
        files_root=files_root,
    )
    rows = project_lineage(
        store, anchor=anchor, ancestors=ancestors, descendants=descendants
    )
    specs = {"anchor": anchor, "ancestors": ancestors, "descendants": descendants}
    return paginate(
        rows.to_dicts(),
        limit,
        cursor,
        capability="project_lineage",
        arguments={
            name: _explicit_fields(value)
            for name, value in specs.items()
            if value is not None
        },
        scope=root,
        hint="Request fewer metadata_keys or metrics, or use project_lineage in Python.",
    )


def _explicit_fields(value: Any) -> Any:
    """Return the caller's own selection, which a follow-up request can repeat."""
    if isinstance(value, dict):
        return {name: _explicit_fields(item) for name, item in value.items()}
    return value.model_dump(mode="json", exclude_unset=True)
