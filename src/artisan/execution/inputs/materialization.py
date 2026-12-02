"""Artifact materialization for creator execution."""

from __future__ import annotations

import os
from collections.abc import Mapping, Sequence

from fsspec import AbstractFileSystem

from artisan.execution.inputs._validation import is_hex_id
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.execution_config import ExecutionConfigArtifact
from artisan.schemas.composites.plan import InputContract
from artisan.schemas.specs.input_spec import InputSpec


def requires_materialization(
    artifacts: Mapping[str, Sequence[Artifact]],
    input_specs: Mapping[str, InputSpec | InputContract],
    references: Mapping[str, Mapping[str, Artifact]],
) -> bool:
    """Check actual delivery requirements without accessing external payloads."""
    required = False
    for role, values in artifacts.items():
        spec = input_specs.get(role, InputSpec())
        for artifact in values:
            if artifact.EXTERNAL_REFERENCE and spec.materialize_as is not None:
                msg = "External file artifacts do not support format conversion"
                raise ValueError(msg)
            if spec.materialize and artifact.is_hydrated:
                required |= not artifact.EXTERNAL_REFERENCE
            if spec.resolve_references:
                if not isinstance(artifact, ExecutionConfigArtifact):
                    msg = "Reference resolution requires a configuration artifact"
                    raise ValueError(msg)
                required |= any(
                    not member.EXTERNAL_REFERENCE
                    for member in _captured_references(artifact, references).values()
                )
    return required


def materialize_captured_inputs(
    artifacts: dict[str, list[Artifact]],
    input_specs: dict[str, InputSpec],
    directory: str,
    references: Mapping[str, Mapping[str, Artifact]],
    *,
    fs: AbstractFileSystem | None = None,
) -> dict[str, list[Artifact]]:
    """Materialize finalized inputs using only explicitly captured dependencies.

    Reference membership is checked before writing any files. Missing captures,
    including absent captures for empty configs, fail without a store fallback.
    """
    non_configs: list[tuple[Artifact, str | None]] = []
    configs: list[ExecutionConfigArtifact] = []
    seen_ids: set[str] = set()

    for role, artifact_list in artifacts.items():
        spec = input_specs.get(role, InputSpec())
        for artifact in artifact_list:
            if artifact.EXTERNAL_REFERENCE and spec.materialize_as is not None:
                msg = "External file artifacts do not support format conversion"
                raise ValueError(msg)
            if not artifact.is_hydrated:
                continue

            if not spec.materialize:
                continue
            if artifact.artifact_id is None:
                continue
            if artifact.artifact_id in seen_ids:
                continue
            seen_ids.add(artifact.artifact_id)

            if isinstance(artifact, ExecutionConfigArtifact):
                configs.append(artifact)
            else:
                non_configs.append((artifact, spec.materialize_as))

    for config in configs:
        for ref_id, ref_artifact in _captured_references(config, references).items():
            if ref_id in seen_ids:
                continue
            seen_ids.add(ref_id)
            non_configs.append((ref_artifact, None))

    resolved_paths: dict[str, str] = {}
    materialized_paths: dict[str, str] = {}
    for artifact, fmt in non_configs:
        if artifact.artifact_id is None:
            continue
        if artifact.EXTERNAL_REFERENCE:
            resolved_paths[artifact.artifact_id] = str(artifact.external_root)
            continue
        materialized = _materialize_artifact(artifact, directory, fs, fmt)
        if isinstance(materialized, str):
            resolved_paths[artifact.artifact_id] = materialized
            materialized_paths[artifact.artifact_id] = materialized

    for config in configs:
        materialized = config.materialize_to(directory, resolved_paths=resolved_paths)
        assert config.artifact_id is not None
        materialized_paths[config.artifact_id] = materialized
    for role, values in artifacts.items():
        if input_specs.get(role, InputSpec()).materialize:
            for artifact in values:
                if artifact.artifact_id in materialized_paths:
                    artifact.materialized_path = materialized_paths[
                        artifact.artifact_id
                    ]
    return artifacts


def _captured_references(
    config: ExecutionConfigArtifact,
    references: Mapping[str, Mapping[str, Artifact]],
) -> dict[str, Artifact]:
    """Require exact config membership, preserving captured-empty context."""
    if config.artifact_id is None or config.artifact_id not in references:
        msg = "Config references were not captured for this input"
        raise ValueError(msg)
    captured = references[config.artifact_id]
    if set(captured) != set(config.get_artifact_references()):
        msg = "Captured config references do not match its declared dependencies"
        raise ValueError(msg)
    for artifact_id, artifact in captured.items():
        if artifact.artifact_id != artifact_id or not artifact.is_hydrated:
            msg = "Captured config dependency is not hydrated with the expected ID"
            raise ValueError(msg)
    return dict(captured)


def materialize_captured_references(
    artifacts: dict[str, list[Artifact]],
    input_specs: dict[str, InputSpec],
    directory: str,
    references: Mapping[str, Mapping[str, Artifact]],
    *,
    fs: AbstractFileSystem | None = None,
) -> dict[str, dict[str, Artifact]]:
    """Prepare explicitly captured typed dependencies without store access."""
    result: dict[str, dict[str, Artifact]] = {}
    for role, values in artifacts.items():
        if not input_specs.get(role, InputSpec()).resolve_references:
            continue
        for config in values:
            if not isinstance(config, ExecutionConfigArtifact):
                msg = "Reference resolution requires a hydrated, finalized config"
                raise ValueError(msg)
            captured = _captured_references(config, references)
            if any(not is_hex_id(key) for key in captured):
                msg = "Config references must be 32-character hexadecimal artifact IDs"
                raise ValueError(msg)
            assert config.artifact_id is not None
            result[config.artifact_id] = captured
    loaded = {key: value for values in result.values() for key, value in values.items()}
    for artifact_id, artifact in loaded.items():
        if artifact.EXTERNAL_REFERENCE:
            _ = artifact.external_root
            continue
        target = os.path.join(directory, "references", artifact_id)
        os.makedirs(target, exist_ok=True)
        _materialize_artifact(artifact, target, fs)
    for captured in result.values():
        for artifact_id, artifact in captured.items():
            if not artifact.EXTERNAL_REFERENCE:
                artifact.materialized_path = loaded[artifact_id].materialized_path
    return result


def _materialize_artifact(
    artifact: Artifact,
    directory: str,
    fs: AbstractFileSystem | None,
    fmt: str | None = None,
) -> str | None:
    """Materialize one verified input using the explicitly supplied filesystem."""
    return artifact.materialize_to(directory, format=fmt, fs=fs)
