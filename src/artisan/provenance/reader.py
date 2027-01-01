"""Store-aware provenance reading: bounded edge-list neighborhoods.

Sits between ``traversal.py`` (pure DataFrame joins over pre-loaded
edges) and ``visualization/graph/`` (rendering): it loads edges from the
store and walks them, but emits plain edge data for the CLI ``provenance``
command and MCP provenance tool to shape.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from contextlib import nullcontext
from typing import TYPE_CHECKING, Literal

from pydantic import BaseModel

if TYPE_CHECKING:
    from artisan.schemas.execution.storage_config import StorageConfig


class ProvenanceEdges(BaseModel):
    """Bounded edge-list neighborhood around one artifact.

    Attributes:
        artifact_id: The artifact the walk started from.
        artifact_type: Registered type key for ``artifact_id``, or None if not
            found in the store index.
        original_name: Original filename/stem for ``artifact_id``, or None when
            not recorded or when its type is unregistered in this process.
        direction: Walk direction the edges were collected in.
        depth: Maximum number of hops walked.
        edges: One dict per traversed edge with source/target IDs, types, and
            original names, deduplicated.
        truncated: True when unvisited neighbors remained past ``depth``.
    """

    artifact_id: str
    artifact_type: str | None = None
    original_name: str | None = None
    direction: Literal["backward", "forward"]
    depth: int
    edges: list[dict[str, str | None]]
    truncated: bool


def provenance_edges(
    delta_root: str,
    artifact_id: str,
    *,
    direction: Literal["backward", "forward"] = "backward",
    depth: int = 3,
    storage: StorageConfig | None = None,
    files_root: str | None = None,
) -> ProvenanceEdges:
    """Walk the provenance graph around one artifact, bounded by depth.

    Loads the full adjacency for ``direction`` in one Delta scan
    (``ProvenanceStore.load_backward_map`` / ``load_forward_map``) and
    BFS-walks up to ``depth`` hops from ``artifact_id``, enriching root and
    edge endpoints with ``artifact_type`` and ``original_name`` inside one
    read scope. An unknown artifact yields empty edges with ``artifact_type``
    set to None; incomplete stores fail validation.

    Args:
        delta_root: Root path for Delta Lake tables.
        artifact_id: Artifact to walk from.
        direction: ``"backward"`` toward ancestors, ``"forward"`` toward
            descendants. Defaults to ``"backward"``.
        depth: Maximum hops from ``artifact_id``. Defaults to 3.
        storage: Storage configuration for cloud backends. Defaults to
            local filesystem.
        files_root: Managed carrier root; required for nonlocal/custom storage.

    Returns:
        ``ProvenanceEdges`` with enriched root/edge metadata and a
        ``truncated`` flag set when the walk stopped at ``depth`` with
        frontier left.
    """
    from artisan.schemas.artifact.types import ArtifactTypes
    from artisan.schemas.execution.storage_config import StorageConfig
    from artisan.storage.core.artifact_store import ArtifactStore
    from artisan.storage.io.retained_store import require_local_storage

    storage = storage or StorageConfig()
    require_local_storage(
        storage,
        roots=(delta_root,) if files_root is None else (delta_root, files_root),
    )
    store = ArtifactStore(
        delta_root,
        fs=storage.filesystem(),
        storage_options=storage.delta_storage_options(),
        files_root=files_root,
    )
    scope = (
        store._read_scope.activate() if store._read_scope is not None else nullcontext()
    )
    with scope:
        adjacency = (
            store.provenance.load_backward_map()
            if direction == "backward"
            else store.provenance.load_forward_map()
        )
        walked = _walk_edges(adjacency, artifact_id, direction=direction, depth=depth)
        all_ids = sorted(
            {
                artifact_id,
                *(
                    edge["source_artifact_id"]
                    for edge in walked.edges
                    if edge["source_artifact_id"]
                ),
                *(
                    edge["target_artifact_id"]
                    for edge in walked.edges
                    if edge["target_artifact_id"]
                ),
            }
        )
        type_map = store.provenance.load_type_map(all_ids)
        registered_ids = [
            aid for aid, kind in type_map.items() if kind in ArtifactTypes
        ]
        name_map = store.load_original_names(registered_ids) if registered_ids else {}
    enriched_edges: list[dict[str, str | None]] = [
        {
            "source_artifact_id": edge["source_artifact_id"],
            "source_artifact_type": type_map.get(edge["source_artifact_id"] or ""),
            "source_original_name": name_map.get(edge["source_artifact_id"] or ""),
            "target_artifact_id": edge["target_artifact_id"],
            "target_artifact_type": type_map.get(edge["target_artifact_id"] or ""),
            "target_original_name": name_map.get(edge["target_artifact_id"] or ""),
        }
        for edge in walked.edges
    ]
    return ProvenanceEdges(
        artifact_id=artifact_id,
        artifact_type=type_map.get(artifact_id),
        original_name=name_map.get(artifact_id),
        direction=walked.direction,
        depth=walked.depth,
        edges=enriched_edges,
        truncated=walked.truncated,
    )


def _walk_edges(
    adjacency: Mapping[str, Sequence[str]],
    artifact_id: str,
    *,
    direction: Literal["backward", "forward"],
    depth: int,
) -> ProvenanceEdges:
    """Walk already selected adjacency without reopening its source store."""
    edges: list[dict[str, str | None]] = []
    seen_edges: set[tuple[str, str]] = set()
    visited = {artifact_id}
    frontier = [artifact_id]
    for _ in range(depth):
        next_frontier: list[str] = []
        for node in frontier:
            for neighbor in adjacency.get(node, []):
                pair = (neighbor, node) if direction == "backward" else (node, neighbor)
                if pair not in seen_edges:
                    seen_edges.add(pair)
                    edges.append(
                        {"source_artifact_id": pair[0], "target_artifact_id": pair[1]}
                    )
                if neighbor not in visited:
                    visited.add(neighbor)
                    next_frontier.append(neighbor)
        frontier = next_frontier
        if not frontier:
            break

    truncated = any(
        neighbor not in visited
        for node in frontier
        for neighbor in adjacency.get(node, [])
    )
    return ProvenanceEdges(
        artifact_id=artifact_id,
        direction=direction,
        depth=depth,
        edges=edges,
        truncated=truncated,
    )
