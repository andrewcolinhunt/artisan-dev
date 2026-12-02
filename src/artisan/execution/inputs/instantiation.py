"""Hydrate captured curator input associations."""

from __future__ import annotations

from typing import TYPE_CHECKING

from artisan.execution.inputs._validation import is_hex_id
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.execution.replay import ReplayAssociation
from artisan.schemas.specs.input_spec import InputSpec

if TYPE_CHECKING:
    from artisan.storage.core.artifact_store import ArtifactStore


def hydrate_associated(
    inputs: dict[str, list[str]],
    artifact_store: ArtifactStore,
    input_specs: dict[str, InputSpec],
    recorded: list[ReplayAssociation] | None,
) -> dict[tuple[str, str], list[Artifact]]:
    """Load complete frozen association membership without live rediscovery."""
    expected = {
        (primary, kind)
        for role, ids in inputs.items()
        for primary in ids
        for kind in (input_specs[role].with_associated if role in input_specs else ())
    }
    captures = recorded or []
    owners = [(item.primary_id, item.artifact_type) for item in captures]
    if len(set(owners)) != len(owners) or set(owners) != expected:
        msg = "Associated inputs require a complete frozen primary/type snapshot"
        raise ValueError(msg)
    ids_by_type: dict[str, set[str]] = {}
    for item in captures:
        if len(set(item.artifact_ids)) != len(item.artifact_ids) or any(
            not is_hex_id(artifact_id) for artifact_id in item.artifact_ids
        ):
            msg = "Frozen associated artifact IDs are invalid or duplicated"
            raise ValueError(msg)
        ids_by_type.setdefault(item.artifact_type, set()).update(item.artifact_ids)
    loaded: dict[str, Artifact] = {}
    for kind, ids in ids_by_type.items():
        if ids:
            artifacts = artifact_store.get_artifacts_by_type(sorted(ids), kind)
            if set(artifacts) != ids:
                msg = f"Recorded associated artifacts are missing: {sorted(ids - set(artifacts))!r}"
                raise ValueError(msg)
            loaded.update(artifacts)
    return {
        (item.primary_id, item.artifact_type): [
            loaded[artifact_id] for artifact_id in item.artifact_ids
        ]
        for item in captures
    }
