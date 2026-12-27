"""Read accepted artifacts by ID, whichever completed commit first stored them."""

from __future__ import annotations

from collections.abc import Collection, Mapping
from functools import cache
from typing import cast

import polars as pl

from artisan.errors import StoreIntegrityError
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.enums import TablePath
from artisan.storage.core.artifact_hydration import ordered_locations
from artisan.storage.core.artifact_store import ArtifactStore
from artisan.storage.core.curator_view import CuratorView, capture_curator_view
from artisan.storage.io.curator_plan import CuratorCommitPlan
from artisan.storage.io.input_registration_plan import InputRegistrationPlan
from artisan.storage.io.retained_plan import RetainedCommitPlan
from artisan.storage.io.retained_read import RetainedReadSnapshot
from artisan.utils.hashing import compute_stream_digest
from artisan.utils.path import uri_join


def read_stored_content(
    types: Mapping[str, str],
    read: RetainedReadSnapshot,
    *,
    verified: str | None = None,
) -> dict[str, Artifact]:
    """Verify and hydrate the selected artifacts, without unrelated outputs.

    ``types`` gives the type of each selected artifact by ID. Artifacts whose type
    is not registered are left out. The caller has already verified the effects of
    the ``verified`` commit.
    """
    committer = read.committer
    view = _content_view(read)
    _verify_content_owners(types, view, read, verified)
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
    _verify_located_carriers(
        {
            artifact_id: cast(str, artifact._managed_location)
            for artifact_id, artifact in content.items()
            if artifact.EXTERNALLY_BACKED
        },
        view,
        read,
    )
    return content


def verify_stored_content(types: Mapping[str, str], read: RetainedReadSnapshot) -> None:
    """Verify the rows and files of the selected artifacts without loading them.

    ``types`` gives the type of each selected artifact by ID. Rows are read in
    batches and files in blocks, so memory does not grow with the content.
    """
    view = _content_view(read)
    _verify_content_owners(types, view, read, None)
    registered = ArtifactTypeDef.get_all()
    backed = [
        artifact_id
        for artifact_id, kind in types.items()
        if kind in registered
        and cast(type[Artifact], ArtifactTypeDef.get_model(kind)).EXTERNALLY_BACKED
    ]
    if backed:
        _verify_located_carriers(_readable_locations(backed, view, read), view, read)


def _content_view(read: RetainedReadSnapshot) -> CuratorView:
    committer = read.committer
    return CuratorView(
        committer, capture_curator_view(committer, _read=read), _read=read
    )


def _readable_locations(
    artifact_ids: Collection[str], view: CuratorView, read: RetainedReadSnapshot
) -> dict[str, str]:
    """Choose the location that hydration would read for each external artifact."""
    committer = read.committer
    rows = (
        view.committed(TablePath.ARTIFACT_LOCATIONS.value)
        .filter(pl.col("artifact_id").is_in(artifact_ids))
        .group_by("artifact_id")
        .agg("uri")
        .collect()
    )
    exists = cache(committer.fs.exists)
    chosen: dict[str, str] = {}
    for artifact_id, uris in rows.iter_rows():
        location = next(
            filter(exists, ordered_locations(uris, committer.files_root)), None
        )
        if location is None:
            msg = f"The file of artifact {artifact_id} is missing"
            raise StoreIntegrityError(msg)
        chosen[artifact_id] = location
    return chosen


def _verify_content_owners(
    types: Mapping[str, str],
    view: CuratorView,
    read: RetainedReadSnapshot,
    verified: str | None,
) -> None:
    """Verify the commits that own the selected rows."""
    paths: dict[str, set[str]] = {
        TablePath.ARTIFACT_INDEX.value: set(types),
        TablePath.ARTIFACT_LOCATIONS.value: set(),
    }
    registered = ArtifactTypeDef.get_all()
    for artifact_id, kind in types.items():
        if kind not in registered:
            continue
        paths.setdefault(ArtifactTypeDef.get_table_path(kind), set()).add(artifact_id)
        model = cast(type[Artifact], ArtifactTypeDef.get_model(kind))
        if model.EXTERNALLY_BACKED:
            paths[TablePath.ARTIFACT_LOCATIONS.value].add(artifact_id)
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
            read.check_cancelled()
            source = read.completed_control_plan(owner)
            if owner != verified:
                read.verify_effect(source, path)


def _verify_located_carriers(
    locations: Mapping[str, str], view: CuratorView, read: RetainedReadSnapshot
) -> None:
    """Verify the complete file at the one location selected for each artifact."""
    selected = pl.DataFrame(
        list(locations.items()),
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
        read.check_cancelled()
        carrier = carriers.get(uri)
        if carrier is None:
            msg = "Selected location has no managed carrier identity"
            raise StoreIntegrityError(msg)
        with committer.fs.open(uri, "rb", cache_type="none") as stream:
            observed = compute_stream_digest(stream)
        if observed != (carrier.digest, carrier.size_bytes):
            msg = "Selected full carrier changed"
            raise StoreIntegrityError(msg)
