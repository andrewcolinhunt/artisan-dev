"""Stage worker outputs into staging_root/<run>/<step>/unit_<idx>/done.json."""

from __future__ import annotations

import os
from collections.abc import Iterable, Iterator, Mapping
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from fsspec import AbstractFileSystem
from fsspec.implementations.local import LocalFileSystem
from pydantic import JsonValue

from artisan.errors import StoreIntegrityError
from artisan.execution.lineage.validation import validate_types_match_specs
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.composites.plan import ExecutionRecipe
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.assignment import (
    DeliveryIdentity,
    StagedDelivery,
    SuccessfulDelivery,
)
from artisan.schemas.execution.retained_result import (
    ExternalBinding,
    ExternalCarrier,
    StagedTableFile,
    UnitDoneMarker,
)
from artisan.schemas.provenance.occurrence import OccurrenceAddress
from artisan.schemas.provenance.projection import BoundaryProjection
from artisan.schemas.specs.output_spec import OutputSpec
from artisan.storage.core.provenance_rows import projection_to_frames
from artisan.storage.core.table_schemas import (
    PROVENANCE_CONTEXT_SCHEMA,
    PROVENANCE_EDGES_SCHEMA,
    PROVENANCE_OCCURRENCES_SCHEMA,
)
from artisan.storage.io.external_carriers import stage_external_carriers
from artisan.storage.io.publication import atomic_write_bytes
from artisan.storage.io.retained_artifacts import retained_content
from artisan.storage.io.table_payload import stage_table_payload
from artisan.utils.hashing import canonical_json_bytes
from artisan.utils.path import uri_join

DONE_FILENAME = "done.json"

_PROVENANCE_STAGING_FILES: tuple[tuple[TablePath, str, dict[str, Any]], ...] = (
    (TablePath.PROVENANCE_EDGES, "edges.parquet", PROVENANCE_EDGES_SCHEMA),
    (
        TablePath.PROVENANCE_OCCURRENCES,
        "occurrences.parquet",
        PROVENANCE_OCCURRENCES_SCHEMA,
    ),
    (TablePath.PROVENANCE_CONTEXT, "context.parquet", PROVENANCE_CONTEXT_SCHEMA),
)
_RESERVED_STAGE_FILENAMES = frozenset(name for _, name, _ in _PROVENANCE_STAGING_FILES)


def normalize_local_staging_root(
    staging_root: str | Path, fs: AbstractFileSystem
) -> Path:
    """Normalize a local staging root the same way worker dispatch does."""
    if isinstance(staging_root, Path):
        return Path(os.path.abspath(str(staging_root)))
    return Path(os.path.abspath(str(fs._strip_protocol(staging_root))))


def unit_staging_directory(
    staging_root: str | Path,
    pipeline_run_id: str,
    step_run_id: str,
    unit_index: int,
) -> Path:
    """Return canonical unit staging path: staging_root/<run>/<step>/unit_<idx>."""
    return (
        Path(str(staging_root)) / pipeline_run_id / step_run_id / f"unit_{unit_index}"
    )


def validate_staged_delivery_location(
    receipt: StagedDelivery,
    staging_root: Path,
    *,
    pipeline_run_id: str | None = None,
) -> None:
    """Verify a staged done.json sits under ``staging_root`` without symlinks."""
    done_path = Path(receipt.done_uri)
    if done_path.name != DONE_FILENAME or done_path.is_symlink():
        msg = "Runner returned an invalid staged delivery marker"
        raise ValueError(msg)
    unit_dir = done_path.parent
    if unit_dir.is_symlink():
        msg = "Runner returned a staged delivery inside a symlinked directory"
        raise ValueError(msg)
    resolved_root = staging_root.resolve()
    resolved_done = done_path.resolve()
    if not resolved_done.is_relative_to(resolved_root):
        msg = "Runner returned a staged delivery outside the configured staging root"
        raise ValueError(msg)
    if pipeline_run_id is not None:
        expected = (
            unit_staging_directory(
                resolved_root,
                pipeline_run_id,
                receipt.delivery.attempt.assignment.step_run_id,
                receipt.delivery.attempt.assignment.unit_index,
            )
            / DONE_FILENAME
        )
        if resolved_done != expected:
            msg = (
                "Runner returned a staged delivery outside its pipeline unit directory"
            )
            raise ValueError(msg)


def stage_retained_result(
    staging_root: str,
    completion: SuccessfulDelivery,
    projection: BoundaryProjection,
    artifacts: Mapping[OccurrenceAddress, Artifact],
    *,
    pipeline_run_id: str,
    step_number: int,
    fs: AbstractFileSystem,
    artifact_fs: AbstractFileSystem | None = None,
    metadata: Mapping[str, JsonValue] | None = None,
    duration_seconds: float | None = None,
    required_runtime_keys: tuple[str, ...] = (),
) -> StagedDelivery:
    """Stage artifact Parquet files, flat provenance Parquet files, and done.json."""
    completion = SuccessfulDelivery.model_validate(completion)
    projection = BoundaryProjection.model_validate(projection)
    directory = str(
        unit_staging_directory(
            normalize_local_staging_root(staging_root, fs),
            pipeline_run_id,
            completion.delivery.attempt.assignment.step_run_id,
            completion.delivery.attempt.assignment.unit_index,
        )
    )
    _ensure_not_done(directory)
    content = retained_content(projection, artifacts)
    kinds: dict[str, list[Artifact]] = {}
    for artifact in content.values():
        kinds.setdefault(artifact.artifact_type, []).append(artifact)
    with TemporaryDirectory(prefix="artisan-stage-") as temporary:
        scratch = Path(temporary)
        carriers, bindings = stage_external_carriers(
            content.items(), directory, scratch, fs, artifact_fs
        )
        tables = [
            stage_artifact_table(
                kind, (item.to_row() for item in kinds[kind]), directory, scratch, fs
            )
            for kind in sorted(kinds)
        ]
        return write_unit_done(
            completion=completion,
            projection=projection,
            artifact_tables=tables,
            carriers=carriers,
            bindings=bindings,
            directory=directory,
            scratch=scratch,
            pipeline_run_id=pipeline_run_id,
            step_number=step_number,
            fs=fs,
            metadata=metadata or {},
            duration_seconds=duration_seconds,
            required_runtime_keys=required_runtime_keys,
        )


def stage_artifact_table(
    kind: str,
    rows: Iterator[dict[str, Any]],
    directory: str,
    scratch: Path,
    fs: AbstractFileSystem,
) -> StagedTableFile:
    """Stage one artifact type Parquet file in ``directory``."""
    definition = ArtifactTypeDef.get(kind)
    filename = definition.parquet_filename()
    if filename in _RESERVED_STAGE_FILENAMES:
        msg = "Artifact staging filename conflicts with a provenance staging table"
        raise StoreIntegrityError(msg)
    return stage_table_payload(
        definition.table_path,
        filename,
        rows,
        definition.polars_schema(),
        directory,
        scratch,
        fs,
    )


def write_unit_done(
    *,
    completion: SuccessfulDelivery,
    projection: BoundaryProjection,
    artifact_tables: Iterable[StagedTableFile],
    carriers: tuple[ExternalCarrier, ...],
    bindings: tuple[ExternalBinding, ...],
    directory: str,
    scratch: Path,
    pipeline_run_id: str,
    step_number: int,
    fs: AbstractFileSystem,
    metadata: Mapping[str, JsonValue],
    duration_seconds: float | None = None,
    required_runtime_keys: tuple[str, ...] = (),
) -> StagedDelivery:
    """Write flat provenance Parquet files, then atomically publish done.json."""
    attempt = completion.delivery.attempt
    assignment = attempt.assignment
    edges_df, occ_df, ctx_df = projection_to_frames(
        projection,
        unit_id=completion.delivery.delivery_id,
        step_run_id=assignment.step_run_id,
        assignment_id=assignment.assignment_id,
    )
    prov_tables = [
        stage_table_payload(
            table_path.value,
            filename,
            frame.iter_rows(named=True),
            schema,
            directory,
            scratch,
            fs,
        )
        for (table_path, filename, schema), frame in zip(
            _PROVENANCE_STAGING_FILES, (edges_df, occ_df, ctx_df), strict=True
        )
    ]
    marker = UnitDoneMarker(
        pipeline_run_id=pipeline_run_id,
        step_run_id=assignment.step_run_id,
        step_number=step_number,
        unit_index=assignment.unit_index,
        unit_id=completion.delivery.delivery_id,
        attempt=attempt,
        status="completed",
        match_key=attempt.match_key,
        recipe_digest=attempt.recipe_digest,
        software_digest=attempt.software_digest,
        software_cacheable=attempt.software_cacheable,
        read_beyond_inputs=completion.read_beyond_inputs,
        input_roles=tuple(group.role for group in projection.boundary_inputs),
        output_roles=tuple(group.role for group in projection.exports),
        replay_of_unit_id=attempt.replay_of_execution_run_id,
        error=None,
        duration_seconds=duration_seconds,
        required_runtime_keys=tuple(sorted(set(required_runtime_keys))),
        tables=tuple(
            sorted((*prov_tables, *artifact_tables), key=lambda item: item.filename)
        ),
        carriers=carriers,
        external_bindings=bindings,
        metadata=dict(metadata),
    )
    done_path = Path(directory) / DONE_FILENAME
    atomic_write_bytes(done_path, canonical_json_bytes(marker.model_dump(mode="json")))
    return StagedDelivery(delivery=completion.delivery, done_uri=str(done_path))


def unsealed_directory(
    staging_root: str,
    pipeline_run_id: str,
    delivery: DeliveryIdentity,
    fs: AbstractFileSystem,
) -> str:
    """Return the unit staging directory, refusing one already containing done.json."""
    directory = str(
        unit_staging_directory(
            normalize_local_staging_root(staging_root, fs),
            pipeline_run_id,
            delivery.attempt.assignment.step_run_id,
            delivery.attempt.assignment.unit_index,
        )
    )
    _ensure_not_done(directory)
    return directory


def _ensure_not_done(directory: str) -> None:
    if (Path(directory) / DONE_FILENAME).exists():
        msg = "Unit staging directory already has done.json"
        raise StoreIntegrityError(msg)


def validate_outputs(recipe: ExecutionRecipe, projection: BoundaryProjection) -> None:
    """Validate produced output types against declared OutputSpecs."""
    specs = {
        item.role: OutputSpec(artifact_type=item.artifact_type, required=item.required)
        for item in recipe.outputs
    }
    types = {item.address: item.artifact_type for item in projection.occurrences}
    outputs = {
        group.role: [types[address] for address in group.occurrences]
        for group in projection.exports
    }
    validate_types_match_specs(
        outputs, specs, allow_dynamic_outputs=recipe.runtime_defined_outputs
    )


def load_done_marker(done_uri: str | Path) -> UnitDoneMarker:
    """Read and validate one staged unit's done.json marker."""
    path = Path(done_uri)
    if not path.is_file() or path.is_symlink():
        msg = f"Staged done marker missing: {path}"
        raise StoreIntegrityError(msg)
    return UnitDoneMarker.model_validate_json(path.read_bytes())


def local_carrier_path(directory: str | Path, filename: str) -> str:
    """Return the staged path for one carrier file."""
    return uri_join(str(directory), filename)


def ensure_local_fs(fs: AbstractFileSystem) -> LocalFileSystem:
    """Require a local filesystem for staging."""
    if not isinstance(fs, LocalFileSystem):
        msg = f"Staging requires LocalFileSystem, got {type(fs).__name__}"
        raise StoreIntegrityError(msg)
    return fs
