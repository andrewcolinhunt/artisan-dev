"""Convert live Artisan artifacts and results to and from callback wire messages."""

from __future__ import annotations

import shutil
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any, cast

import xxhash
from fsspec.implementations.local import LocalFileSystem

from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.file_ref import FileRefArtifact
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.execution.artifact_result import ArtifactResult
from artisan.schemas.execution.callback_wire import (
    ArtifactWireItem,
    AssociationWireItem,
    CallbackOutputArtifact,
    CallbackResponse,
    CallbackSupportEntry,
    CallbackSupportPayload,
    ConfigReferenceWireItem,
    FileItem,
    ParentRefItem,
    TypedArtifactItem,
)
from artisan.schemas.execution.result_support import ArtifactResultSupport
from artisan.schemas.provenance.occurrence import OccurrenceAddress


def confine_relative_path(
    root: Path,
    relative: str,
    *,
    required_prefix: str | None = None,
) -> Path:
    """Resolve a relative path strictly inside ``root`` without symlink escapes.

    Args:
        root: Base directory that must contain the resolved path.
        relative: POSIX relative path under ``root``.
        required_prefix: Optional top-level subdirectory prefix (e.g. ``"in"``
            or ``"out"``) that ``relative`` must fall under.

    Returns:
        Absolute resolved path inside ``root``.

    Raises:
        ValueError: If the path is absolute, traverses upward, crosses a
            symlink, or falls outside ``root`` or ``required_prefix``.
    """
    if not relative or relative.startswith("/") or "\\" in relative or "\0" in relative:
        msg = f"Callback blob path must be a relative POSIX path: {relative!r}"
        raise ValueError(msg)
    parts = Path(relative).parts
    if not parts or any(part in {"", ".", ".."} for part in parts):
        msg = f"Callback blob path escapes its directory: {relative!r}"
        raise ValueError(msg)
    if required_prefix is not None and (len(parts) < 2 or parts[0] != required_prefix):
        msg = f"Callback blob path must reside under '{required_prefix}/': {relative!r}"
        raise ValueError(msg)
    resolved_root = root.resolve()
    current = resolved_root
    for part in parts:
        current = current / part
        if current.is_symlink():
            msg = f"Callback blob path must not traverse symlinks: {relative!r}"
            raise ValueError(msg)
    resolved = current.resolve()
    if not resolved.is_relative_to(resolved_root) or resolved == resolved_root:
        msg = f"Callback blob path escapes its directory: {relative!r}"
        raise ValueError(msg)
    return resolved


def _hash_file_xxh3_128(path: Path) -> tuple[str, int]:
    hasher = xxhash.xxh3_128()
    size = 0
    with path.open("rb") as handle:
        while chunk := handle.read(1024 * 1024):
            hasher.update(chunk)
            size += len(chunk)
    return hasher.hexdigest(), size


def _safe_filename(name: str, fallback: str) -> str:
    cleaned = Path(name).name if name else ""
    if not cleaned or cleaned in {".", ".."} or "/" in cleaned or "\\" in cleaned:
        return fallback
    return cleaned


def serialize_artifact_to_wire(
    artifact: Artifact,
    *,
    call_dir: Path,
    subdir: str,
    prefix: str,
) -> TypedArtifactItem:
    """Serialize a finalized or draft Artifact into a TypedArtifactItem + blob files."""
    artifact.finalize()
    bytes_fields: set[str] = set()
    locator_fields = set(artifact.LOCATOR_FIELDS)
    blobs: dict[str, str] = {}
    blob_dir = call_dir / subdir / prefix
    for field_name in type(artifact).model_fields:
        if field_name in {"materialized_path", *locator_fields}:
            continue
        value = getattr(artifact, field_name)
        if isinstance(value, bytes):
            bytes_fields.add(field_name)
            blob_dir.mkdir(parents=True, exist_ok=True)
            rel_path = f"{subdir}/{prefix}/{field_name}.bin"
            target = confine_relative_path(call_dir, rel_path, required_prefix=subdir)
            target.write_bytes(value)
            blobs[field_name] = rel_path
    if artifact.EXTERNALLY_BACKED:
        location = artifact._managed_location
        if location is None:
            msg = f"Externally-backed artifact {artifact.artifact_id} has no file location"
            raise ValueError(msg)
        src = Path(location)
        if not src.is_file():
            msg = f"Externally-backed artifact file is missing: {src}"
            raise FileNotFoundError(msg)
        original_name = getattr(artifact, "original_name", None)
        extension = getattr(artifact, "extension", None)
        filename = _safe_filename(
            f"{original_name}{extension or ''}" if original_name else src.name,
            f"{artifact.artifact_id}.bin",
        )
        blob_dir.mkdir(parents=True, exist_ok=True)
        rel_path = f"{subdir}/{prefix}/{filename}"
        dest = confine_relative_path(call_dir, rel_path, required_prefix=subdir)
        if src.resolve() != dest.resolve():
            shutil.copy2(src, dest)
        blobs["file"] = rel_path
    excluded = {"materialized_path", *bytes_fields, *locator_fields}
    fields = artifact.model_dump(mode="json", exclude=excluded)
    return TypedArtifactItem(
        artifact_type=artifact.artifact_type,
        fields=fields,
        blobs=blobs,
    )


def serialize_output_artifact(
    artifact: Artifact,
    *,
    call_dir: Path,
    prefix: str,
) -> CallbackOutputArtifact:
    """Serialize one finalized output Artifact into CallbackOutputArtifact + out/ blobs."""
    item = serialize_artifact_to_wire(
        artifact, call_dir=call_dir, subdir="out", prefix=prefix
    )
    assert artifact.artifact_id is not None
    return CallbackOutputArtifact(
        artifact_id=artifact.artifact_id,
        artifact_type=artifact.artifact_type,
        fields=item.fields,
        blobs=item.blobs,
    )


def hydrate_wire_item(
    item: ArtifactWireItem,
    *,
    call_dir: Path,
    parent_artifacts: Mapping[str, Artifact] | None = None,
    default_step_number: int | None = None,
    required_prefix: str = "in",
) -> Artifact:
    """Convert an incoming ArtifactWireItem into a finalized concrete Artifact."""
    if isinstance(item, ParentRefItem):
        if parent_artifacts is None or item.artifact_id not in parent_artifacts:
            msg = f"Unknown parent_ref artifact_id {item.artifact_id!r}"
            raise ValueError(msg)
        return parent_artifacts[item.artifact_id]
    if isinstance(item, FileItem):
        resolved = confine_relative_path(
            call_dir, item.path, required_prefix=required_prefix
        )
        if not resolved.is_file():
            msg = f"Callback input file does not exist: {item.path!r}"
            raise FileNotFoundError(msg)
        content_hash, size_bytes = _hash_file_xxh3_128(resolved)
        original_name = (
            item.original_name if item.original_name is not None else resolved.stem
        )
        extension = item.extension if item.extension is not None else resolved.suffix
        artifact = FileRefArtifact.draft(
            path=str(resolved),
            content_hash=content_hash,
            size_bytes=size_bytes,
            step_number=default_step_number,
            metadata=dict(item.metadata),
            original_name=original_name,
            extension=extension,
        )
        artifact.finalize()
        return artifact
    return _hydrate_typed_artifact(
        item.artifact_type,
        item.fields,
        item.blobs,
        call_dir=call_dir,
        default_step_number=default_step_number,
        required_prefix=required_prefix,
    )


def _hydrate_typed_artifact(
    artifact_type: str,
    raw_fields: Mapping[str, Any],
    blobs: Mapping[str, str],
    *,
    call_dir: Path,
    default_step_number: int | None,
    required_prefix: str,
) -> Artifact:
    type_def = ArtifactTypeDef.get(artifact_type)
    model_cls = cast(type[Artifact], type_def.model)
    fields: dict[str, Any] = dict(raw_fields)
    fields.setdefault("artifact_type", artifact_type)
    if fields["artifact_type"] != artifact_type:
        msg = (
            f"Wire artifact_type {artifact_type!r} disagrees with "
            f"fields.artifact_type {fields['artifact_type']!r}"
        )
        raise ValueError(msg)
    if (
        fields.get("artifact_id") is None
        and fields.get("origin_step_number") is None
        and default_step_number is not None
    ):
        fields["origin_step_number"] = default_step_number
    for blob_key, rel_path in blobs.items():
        resolved = confine_relative_path(
            call_dir, rel_path, required_prefix=required_prefix
        )
        if not resolved.is_file():
            msg = f"Callback blob file does not exist: {rel_path!r}"
            raise FileNotFoundError(msg)
        if model_cls.EXTERNALLY_BACKED and blob_key == "file":
            locator_field = next(iter(model_cls.LOCATOR_FIELDS))
            fields[locator_field] = str(resolved)
        else:
            fields[blob_key] = resolved.read_bytes()
    artifact = model_cls.model_validate(fields)
    artifact.finalize()
    if artifact.EXTERNALLY_BACKED:
        artifact.verify_external_content(fs=LocalFileSystem())
    return artifact


def serialize_result_to_response(
    call_id: str,
    result: ArtifactResult,
    *,
    call_dir: Path,
) -> CallbackResponse:
    """Serialize an ArtifactResult (and optional support) into a CallbackResponse."""
    exported_by_obj: dict[int, CallbackOutputArtifact] = {}
    wire_artifacts: dict[str, tuple[CallbackOutputArtifact, ...]] = {}
    for role, items in result.artifacts.items():
        entries: list[CallbackOutputArtifact] = []
        for index, artifact in enumerate(items):
            wire_out = serialize_output_artifact(
                artifact, call_dir=call_dir, prefix=f"{role}_{index}"
            )
            exported_by_obj[id(artifact)] = wire_out
            entries.append(wire_out)
        wire_artifacts[role] = tuple(entries)
    wire_lineage = {role: tuple(entries) for role, entries in result.lineage.items()}
    support_payload: CallbackSupportPayload | None = None
    if result.support is not None:
        support_entries: list[CallbackSupportEntry] = []
        for idx, item in enumerate(result.support.projection.occurrences):
            artifact = result.support.artifacts[item.address]
            cached = exported_by_obj.get(id(artifact))
            if cached is None:
                cached = serialize_output_artifact(
                    artifact, call_dir=call_dir, prefix=f"support_{idx}"
                )
            support_entries.append(
                CallbackSupportEntry(address=item.address, artifact=cached)
            )
        support_payload = CallbackSupportPayload(
            projection=result.support.projection,
            artifacts=tuple(support_entries),
        )
    return CallbackResponse(
        call_id=call_id,
        artifacts=wire_artifacts,
        lineage=wire_lineage,
        metadata=dict(result.metadata),
        support=support_payload,
    )


def hydrate_response_to_result(
    response: CallbackResponse,
    *,
    call_dir: Path,
) -> ArtifactResult:
    """Reconstruct a finalized ArtifactResult (including support) from wire response."""
    hydrated_artifacts: dict[str, list[Artifact]] = {}
    for role, items in response.artifacts.items():
        hydrated_artifacts[role] = [
            _hydrate_typed_artifact(
                item.artifact_type,
                item.fields,
                item.blobs,
                call_dir=call_dir,
                default_step_number=None,
                required_prefix="out",
            )
            for item in items
        ]
    support: ArtifactResultSupport | None = None
    if response.support is not None:
        export_lookup: dict[OccurrenceAddress, Artifact] = {}
        for role, addresses in response.support.projection.export_roles().items():
            role_items = hydrated_artifacts.get(role, ())
            for index, address in enumerate(addresses):
                if index < len(role_items):
                    export_lookup[address] = role_items[index]
        support_map: dict[OccurrenceAddress, Artifact] = {}
        for entry in response.support.artifacts:
            if entry.address in export_lookup:
                support_map[entry.address] = export_lookup[entry.address]
            else:
                support_map[entry.address] = _hydrate_typed_artifact(
                    entry.artifact.artifact_type,
                    entry.artifact.fields,
                    entry.artifact.blobs,
                    call_dir=call_dir,
                    default_step_number=None,
                    required_prefix="out",
                )
        support = ArtifactResultSupport(
            projection=response.support.projection,
            artifacts=support_map,
        )
    return ArtifactResult(
        artifacts=hydrated_artifacts,
        lineage={role: list(entries) for role, entries in response.lineage.items()},
        metadata=dict(response.metadata),
        support=support,
    )


def serialize_inputs_to_wire(
    inputs: Mapping[str, Sequence[Artifact]],
    *,
    call_dir: Path,
    associations: Mapping[tuple[str, int, str], Sequence[Artifact]] | None = None,
    config_references: Mapping[tuple[str, int], Mapping[str, Artifact]] | None = None,
) -> tuple[
    dict[str, tuple[TypedArtifactItem | FileItem, ...]],
    tuple[AssociationWireItem, ...],
    tuple[ConfigReferenceWireItem, ...],
]:
    """Serialize live Artifact inputs, associations, and config_references into in/ blobs."""
    wire_inputs: dict[str, tuple[TypedArtifactItem | FileItem, ...]] = {}
    for role, items in inputs.items():
        wire_inputs[role] = tuple(
            serialize_artifact_to_wire(
                artifact, call_dir=call_dir, subdir="in", prefix=f"{role}_{index}"
            )
            for index, artifact in enumerate(items)
        )
    wire_associations: list[AssociationWireItem] = []
    for assoc_idx, ((role, index, artifact_type), items) in enumerate(
        (associations or {}).items()
    ):
        wire_associations.append(
            AssociationWireItem(
                role=role,
                index=index,
                artifact_type=artifact_type,
                items=tuple(
                    serialize_artifact_to_wire(
                        artifact,
                        call_dir=call_dir,
                        subdir="in",
                        prefix=f"assoc_{assoc_idx}_{item_idx}",
                    )
                    for item_idx, artifact in enumerate(items)
                ),
            )
        )
    wire_refs: list[ConfigReferenceWireItem] = []
    for ref_idx, ((role, index), mapping) in enumerate(
        (config_references or {}).items()
    ):
        wire_refs.append(
            ConfigReferenceWireItem(
                role=role,
                index=index,
                items={
                    ref_id: serialize_artifact_to_wire(
                        artifact,
                        call_dir=call_dir,
                        subdir="in",
                        prefix=f"ref_{ref_idx}_{entry_idx}",
                    )
                    for entry_idx, (ref_id, artifact) in enumerate(mapping.items())
                },
            )
        )
    return wire_inputs, tuple(wire_associations), tuple(wire_refs)


def hydrate_request_inputs(
    inputs: Mapping[str, Sequence[ArtifactWireItem]],
    *,
    call_dir: Path,
    parent_artifacts: Mapping[str, Artifact] | None = None,
    associations: Sequence[AssociationWireItem] = (),
    config_references: Sequence[ConfigReferenceWireItem] = (),
    default_step_number: int | None = None,
) -> tuple[
    dict[str, tuple[Artifact, ...]],
    dict[tuple[str, int, str], tuple[Artifact, ...]],
    dict[tuple[str, int], dict[str, Artifact]],
]:
    """Hydrate wire inputs, associations, and config_references into live Artifacts."""
    live_inputs: dict[str, tuple[Artifact, ...]] = {
        role: tuple(
            hydrate_wire_item(
                item,
                call_dir=call_dir,
                parent_artifacts=parent_artifacts,
                default_step_number=default_step_number,
            )
            for item in items
        )
        for role, items in inputs.items()
    }
    live_associations: dict[tuple[str, int, str], tuple[Artifact, ...]] = {
        (entry.role, entry.index, entry.artifact_type): tuple(
            hydrate_wire_item(
                item,
                call_dir=call_dir,
                parent_artifacts=parent_artifacts,
                default_step_number=default_step_number,
            )
            for item in entry.items
        )
        for entry in associations
    }
    live_refs: dict[tuple[str, int], dict[str, Artifact]] = {
        (entry.role, entry.index): {
            ref_id: hydrate_wire_item(
                item,
                call_dir=call_dir,
                parent_artifacts=parent_artifacts,
                default_step_number=default_step_number,
            )
            for ref_id, item in entry.items.items()
        }
        for entry in config_references
    }
    return live_inputs, live_associations, live_refs


def collect_blob_paths(
    inputs: Mapping[str, Sequence[ArtifactWireItem]],
    associations: Sequence[AssociationWireItem] = (),
    config_references: Sequence[ConfigReferenceWireItem] = (),
) -> tuple[str, ...]:
    """Collect every relative blob path referenced in an invocation payload."""
    paths: list[str] = []

    def _collect(item: ArtifactWireItem) -> None:
        if isinstance(item, FileItem):
            paths.append(item.path)
        elif isinstance(item, TypedArtifactItem):
            paths.extend(item.blobs.values())

    for items in inputs.values():
        for item in items:
            _collect(item)
    for assoc in associations:
        for item in assoc.items:
            _collect(item)
    for ref in config_references:
        for item in ref.items.values():
            _collect(item)
    return tuple(dict.fromkeys(paths))


def collect_response_blob_paths(response: CallbackResponse) -> tuple[str, ...]:
    """Collect every relative output blob path referenced in a CallbackResponse."""
    paths: list[str] = []
    for items in response.artifacts.values():
        for item in items:
            paths.extend(item.blobs.values())
    if response.support is not None:
        for entry in response.support.artifacts:
            paths.extend(entry.artifact.blobs.values())
    return tuple(dict.fromkeys(paths))
