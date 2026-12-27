"""Read accepted artifacts by ID, whichever completed commit first stored them."""

from __future__ import annotations

from collections.abc import Collection, Mapping
from typing import cast

import polars as pl

from artisan.errors import StoreIntegrityError
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.enums import TablePath
from artisan.schemas.provenance.projection import ProjectedOccurrence
from artisan.storage.core.artifact_store import ArtifactStore
from artisan.storage.core.curator_view import CuratorView, capture_curator_view
from artisan.storage.io.curator_plan import CuratorCommitPlan
from artisan.storage.io.input_registration_plan import InputRegistrationPlan
from artisan.storage.io.retained_plan import RetainedCommitPlan
from artisan.storage.io.retained_read import RetainedReadSnapshot
from artisan.utils.hashing import compute_stream_digest
from artisan.utils.path import uri_join


def read_stored_content(
    items: Collection[ProjectedOccurrence],
    read: RetainedReadSnapshot,
    *,
    verified: str | None = None,
) -> dict[str, Artifact]:
    """Verify and hydrate the selected artifacts, without unrelated outputs.

    Artifacts whose type is not registered are left out. The caller has already
    verified the effects of the ``verified`` commit.
    """
    committer = read.committer
    view = CuratorView(
        committer, capture_curator_view(committer, _read=read), _read=read
    )
    _verify_content_owners(items, view, read, verified)
    store = ArtifactStore(
        committer.delta_root,
        fs=committer.fs,
        storage_options=committer.storage_options,
        files_root=committer.files_root,
        _view=view,
    )
    registered = ArtifactTypeDef.get_all()
    content: dict[str, Artifact] = {}
    for kind in sorted({item.artifact_type for item in items} & registered.keys()):
        ids = sorted({item.artifact_id for item in items if item.artifact_type == kind})
        content.update(store.get_artifacts_by_type(ids, kind))
    _verify_hydrated_carriers(content, view, read)
    return content


def _verify_content_owners(
    items: Collection[ProjectedOccurrence],
    view: CuratorView,
    read: RetainedReadSnapshot,
    verified: str | None,
) -> None:
    """Verify the commits that own the selected rows."""
    paths: dict[str, set[str]] = {
        TablePath.ARTIFACT_INDEX.value: set(),
        TablePath.ARTIFACT_LOCATIONS.value: set(),
    }
    registered = ArtifactTypeDef.get_all()
    for item in items:
        paths[TablePath.ARTIFACT_INDEX.value].add(item.artifact_id)
        if item.artifact_type not in registered:
            continue
        paths.setdefault(ArtifactTypeDef.get_table_path(item.artifact_type), set()).add(
            item.artifact_id
        )
        model = cast(type[Artifact], ArtifactTypeDef.get_model(item.artifact_type))
        if model.EXTERNALLY_BACKED:
            paths[TablePath.ARTIFACT_LOCATIONS.value].add(item.artifact_id)
    for path, ids in paths.items():
        columns = ["artifact_id", "logical_commit_id"]
        if path == TablePath.ARTIFACT_LOCATIONS.value:
            columns.append("uri")
        rows = (
            view.committed(path)
            .filter(pl.col("artifact_id").is_in(ids))
            .select(columns)
            .collect()
        )
        if set(rows["artifact_id"]) != ids or (
            path != TablePath.ARTIFACT_LOCATIONS.value and rows.height != len(ids)
        ):
            msg = "Selected content has missing or duplicate physical rows"
            raise StoreIntegrityError(msg)
        for owner in rows["logical_commit_id"].unique():
            source = read.completed_control_plan(owner)
            if owner != verified:
                read.verify_effect(source, path)


def _verify_hydrated_carriers(
    content: Mapping[str, Artifact], view: CuratorView, read: RetainedReadSnapshot
) -> None:
    """Bind only the readable URI selected by ordinary artifact hydration."""
    selected = pl.DataFrame(
        [
            (artifact_id, artifact._managed_location)
            for artifact_id, artifact in content.items()
            if artifact.EXTERNALLY_BACKED
        ],
        schema={"artifact_id": pl.String, "uri": pl.String},
        orient="row",
    )
    if selected.is_empty():
        return
    rows = (
        view.committed(TablePath.ARTIFACT_LOCATIONS.value)
        .join(selected.lazy(), on=["artifact_id", "uri"], how="inner")
        .select("artifact_id", "uri", "logical_commit_id")
        .collect()
    )
    if rows.height != selected.height:
        msg = "Selected carrier lacks one exact physical location owner"
        raise StoreIntegrityError(msg)
    for owner in rows["logical_commit_id"].unique():
        source = read.completed_control_plan(owner)
        if not isinstance(
            source, (RetainedCommitPlan, CuratorCommitPlan, InputRegistrationPlan)
        ):
            msg = "Selected external content lacks a complete carrier inventory"
            raise StoreIntegrityError(msg)
        uris = set(rows.filter(pl.col("logical_commit_id") == owner)["uri"])
        _verify_selected_carriers(source, uris, read)


def _verify_selected_carriers(
    plan: RetainedCommitPlan | CuratorCommitPlan | InputRegistrationPlan,
    uris: set[str],
    read: RetainedReadSnapshot,
) -> None:
    """Bind the complete selected carrier, beyond appendable record identity."""
    committer = read.committer
    carriers = {
        uri_join(committer.files_root, carrier.relative_path): carrier
        for carrier in plan.carriers
    }
    for uri in uris:
        carrier = carriers.get(uri)
        if carrier is None:
            msg = "Selected location has no managed carrier identity"
            raise StoreIntegrityError(msg)
        with committer.fs.open(uri, "rb", cache_type="none") as stream:
            observed = compute_stream_digest(stream)
        if observed != (carrier.digest, carrier.size_bytes):
            msg = "Selected full carrier changed"
            raise StoreIntegrityError(msg)
