"""Check staged artifact evidence before selecting a curator completion."""

from __future__ import annotations

from collections.abc import Iterator, Mapping

import polars as pl

from artisan.errors import ArtifactIntegrityError
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.enums import TablePath
from artisan.storage.core.artifact_hydration import hydrate_artifact_row
from artisan.storage.core.committed_scan import filter_committed_rows
from artisan.storage.core.store_format import assert_retained_store
from artisan.storage.core.table_schemas import get_schema
from artisan.storage.io.bounded_evidence import DiskTable
from artisan.storage.io.retained_read import RetainedReadSnapshot


def _validate_curator_artifacts(
    read: RetainedReadSnapshot,
    *,
    admitted_controls: pl.DataFrame,
    tables: Mapping[str, DiskTable],
    references: Mapping[str, set[str]],
    per_execution_artifact_ids: Mapping[str, set[str]],
) -> dict[str, str]:
    """Check each worker's eligibility and verify selected artifact rows."""
    assert_retained_store(read.committer.delta_root, read.committer.fs)
    referenced_ids = set().union(*references.values())
    for table in tables.values():
        if "artifact_id" in table.schema:
            for frame in table.iter_frames(columns=["artifact_id"]):
                referenced_ids.update(frame["artifact_id"].to_list())

    types: dict[str, str] = {}
    for frame in _visible_rows(
        read,
        admitted_controls,
        TablePath.ARTIFACT_INDEX.value,
        ["artifact_id", "artifact_type"],
        referenced_ids,
    ):
        _update_types(types, frame)
    for execution_id, artifact_ids in references.items():
        missing = artifact_ids - types.keys() - per_execution_artifact_ids[execution_id]
        if missing:
            msg = f"Missing staged artifact references for {execution_id}: {sorted(missing)!r}"
            raise ArtifactIntegrityError(msg)

    index = tables.get(TablePath.ARTIFACT_INDEX.value)
    if index is not None:
        for frame in index.iter_frames(columns=["artifact_id", "artifact_type"]):
            _update_types(types, frame)
    missing = referenced_ids - types.keys()
    if missing:
        msg = f"Missing staged artifact references: {sorted(missing)!r}"
        raise ArtifactIntegrityError(msg)

    locations = _candidate_locations(read, admitted_controls, tables, referenced_ids)
    for artifact_type in sorted(set(types.values())):
        definition = ArtifactTypeDef.get(artifact_type)
        ids = {key for key, kind in types.items() if kind == artifact_type}
        _validate_content(
            read,
            admitted_controls,
            definition,
            ids,
            staged=tables.get(definition.table_path),
            locations=locations,
        )
    for definition in ArtifactTypeDef.get_all().values():
        candidate = tables.get(definition.table_path)
        if candidate is not None and any(
            types.get(key[0]) != definition.key for key in candidate.keys
        ):
            msg = "Staged content disagrees with its artifact index"
            raise ArtifactIntegrityError(msg)
    return types


def _update_types(types: dict[str, str], frame: pl.DataFrame) -> None:
    for artifact_id, artifact_type in frame.select(
        "artifact_id", "artifact_type"
    ).iter_rows():
        if not isinstance(artifact_type, str) or not artifact_type:
            msg = "Invalid staged artifact type"
            raise ArtifactIntegrityError(msg)
        ArtifactTypeDef.get(artifact_type)
        if types.setdefault(artifact_id, artifact_type) != artifact_type:
            msg = f"Conflicting staged artifact type for {artifact_id}"
            raise ArtifactIntegrityError(msg)


def _visible_rows(
    read: RetainedReadSnapshot,
    admitted_controls: pl.DataFrame,
    table_path: str,
    columns: list[str],
    ids: set[str],
) -> Iterator[pl.DataFrame]:
    """Read current physical rows, decoding payload only for admitted owners."""
    snapshot = read.snapshot(table_path)
    selected: dict[str, set[int]] = {}
    for path, positions, frame in snapshot.iter_located(
        ["artifact_id", "logical_commit_id"]
    ):
        visible = filter_committed_rows(frame, table_path, admitted_controls)
        owners = set(visible["logical_commit_id"].to_list())
        keep = {
            position
            for position, (artifact_id, owner) in zip(
                positions, frame.iter_rows(), strict=True
            )
            if artifact_id in ids and owner in owners
        }
        if keep:
            selected.setdefault(path, set()).update(keep)
    yield from snapshot.iter_frames(columns=columns, rows_by_file=selected)


def _candidate_locations(
    read: RetainedReadSnapshot,
    admitted_controls: pl.DataFrame,
    tables: Mapping[str, DiskTable],
    ids: set[str],
) -> pl.DataFrame:
    path = TablePath.ARTIFACT_LOCATIONS.value
    frames = list(
        _visible_rows(read, admitted_controls, path, ["artifact_id", "uri"], ids)
    )
    if path in tables:
        frames.extend(tables[path].iter_frames())
    return (
        pl.concat(frames).unique()
        if frames
        else pl.DataFrame(schema=get_schema(TablePath.ARTIFACT_LOCATIONS))
    )


def _validate_content(
    read: RetainedReadSnapshot,
    admitted_controls: pl.DataFrame,
    definition: type[ArtifactTypeDef],
    ids: set[str],
    *,
    staged: DiskTable | None,
    locations: pl.DataFrame,
) -> None:
    def location_uris(artifact_id: str) -> list[str]:
        return locations.filter(pl.col("artifact_id") == artifact_id)["uri"].to_list()

    sources = [
        _visible_rows(
            read,
            admitted_controls,
            definition.table_path,
            list(definition.polars_schema()),
            ids,
        )
    ]
    if staged is not None:
        sources.append(
            staged.iter_frames(keys={(key,) for key in ids} & set(staged.keys))
        )
    seen: set[str] = set()
    for frames in sources:
        for frame in frames:
            for row in frame.iter_rows(named=True):
                hydrate_artifact_row(
                    definition.model,
                    row,
                    location_uris=location_uris,
                    fs=read.committer.fs,
                    files_root=read.committer.files_root,
                )
                seen.add(row["artifact_id"])
    if ids != seen:
        msg = f"Missing staged content for {sorted(ids - seen)!r}"
        raise ArtifactIntegrityError(msg)
