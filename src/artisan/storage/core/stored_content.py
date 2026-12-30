"""Read stored artifacts by ID using a FixedStoreView."""

from __future__ import annotations

from collections.abc import Mapping

from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.storage.core.artifact_store import ArtifactStore
from artisan.storage.core.fixed_store_view import FixedStoreView
from artisan.storage.io.retained_commit import RetainedCommitter


def read_stored_content(
    types: Mapping[str, str],
    committer: RetainedCommitter,
    *,
    view: FixedStoreView | None = None,
    include_raw_inputs: bool = False,
) -> dict[str, Artifact]:
    """Hydrate artifacts by ID and type from the store.

    Artifacts whose type is not registered are skipped. When ``include_raw_inputs``
    is True (e.g. replaying a failed unit whose raw inputs never settled in a
    completed unit), the requested IDs are injected into ``view.unit_inputs`` so
    ``ArtifactStore`` can hydrate them directly.
    """
    if not types:
        return {}
    if view is None:
        view = FixedStoreView(committer, committer.capture_snapshot())
    if include_raw_inputs:
        existing = view.unit_inputs or frozenset()
        view.unit_inputs = existing | frozenset(types)
    store = ArtifactStore(
        committer.delta_root,
        fs=committer.fs,
        storage_options=committer.storage_options,
        files_root=committer.files_root,
        _view=view,
    )
    registered = ArtifactTypeDef.get_all()
    content: dict[str, Artifact] = {}
    for kind in sorted(set(types.values()) & registered.keys()):
        ids = sorted(key for key, value in types.items() if value == kind)
        content.update(store.get_artifacts_by_type(ids, kind))
    return content
