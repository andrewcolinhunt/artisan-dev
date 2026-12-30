"""Transient worker input staging and loading (cleaned up after commit)."""

from __future__ import annotations

import shutil
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from types import MappingProxyType
from typing import cast

from fsspec import AbstractFileSystem
from fsspec.implementations.local import LocalFileSystem

from artisan.errors import StoreIntegrityError
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.execution_config import ExecutionConfigArtifact
from artisan.schemas.artifact.external import open_external
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.artifact.types import ArtifactTypes
from artisan.schemas.composites.constants import validate_constant_context
from artisan.schemas.composites.input_contracts import validate_partition_shape
from artisan.schemas.composites.plan import ExecutionRecipe
from artisan.schemas.execution.admission import (
    AdmissionRecord,
    AdmissionReference,
    ManagedArtifactBinding,
    ManagedCarrier,
)
from artisan.schemas.execution.assignment import AssignmentAttempt
from artisan.schemas.execution.external_access import ExternalAccessRecord
from artisan.schemas.execution.retained_result import StagedTableFile
from artisan.schemas.execution.store_view import StoreView
from artisan.schemas.provenance.occurrence import OccurrenceAddress
from artisan.schemas.provenance.projection import BoundaryProjection
from artisan.storage.io.publication import (
    atomic_write_bytes,
    publish_immutable_file,
)
from artisan.storage.io.retained_artifacts import (
    hydrate_artifact_content,
    validate_retained_membership,
)
from artisan.storage.io.table_payload import capture_table_payload, stage_table_payload
from artisan.utils.hashing import (
    canonical_json_bytes,
    compute_content_digest,
    compute_stream_digest,
)
from artisan.utils.path import uri_join


@dataclass(frozen=True)
class CapturedAdmission:
    """Loaded transient worker input bundle.

    ``artifacts`` is None for curators whose inputs stay in the store.
    """

    record: AdmissionRecord
    reference: AdmissionReference
    artifacts: Mapping[OccurrenceAddress, Artifact] | None
    carriers: Mapping[str, ManagedCarrier]
    external_access: ExternalAccessRecord | None = None


def admission_directory(admissions_root: str | Path, attempt: AssignmentAttempt) -> str:
    """Return the transient input directory for one unit generation."""
    return uri_join(
        str(admissions_root),
        attempt.assignment.assignment_id,
        str(attempt.generation),
    )


def cleanup_admission_directory(
    admissions_root: str | Path, attempt: AssignmentAttempt
) -> None:
    """Remove a unit's transient staged input directory if present."""
    parent = Path(str(admissions_root)) / attempt.assignment.assignment_id
    if parent.exists():
        shutil.rmtree(parent, ignore_errors=True)


def stage_unit_inputs(
    attempt: AssignmentAttempt,
    recipe: ExecutionRecipe,
    boundary: BoundaryProjection,
    artifacts: Mapping[OccurrenceAddress, Artifact],
    *,
    pipeline_run_id: str,
    step_number: int,
    admissions_root: str | Path,
    files_root: str,
    fs: AbstractFileSystem,
    artifact_fs: AbstractFileSystem | None = None,
    external_access: ExternalAccessRecord | None = None,
) -> AdmissionReference:
    """Stage transient worker input Parquet files under ``admissions_root``."""
    attempt = AssignmentAttempt.model_validate(attempt)
    boundary = BoundaryProjection.model_validate(boundary)
    _validate_input_contract(recipe, boundary)
    validated = validate_retained_membership(
        boundary, {}, artifacts, artifact_fs=artifact_fs or fs
    )
    content = _unique_content(validated)
    external_access = _validate_external_content(attempt, content, external_access)
    directory = admission_directory(admissions_root, attempt)
    with TemporaryDirectory(prefix="artisan-input-stage-") as temporary:
        scratch = Path(temporary)
        carriers, bindings = _manage_carriers(
            content, files_root, scratch, fs, artifact_fs
        )
        tables = _stage_input_tables(content, directory, scratch, fs)
        record = AdmissionRecord(
            pipeline_run_id=pipeline_run_id,
            attempt=attempt,
            step_number=step_number,
            recipe=recipe,
            boundary=boundary,
            tables=tables,
            carriers=carriers,
            external_bindings=bindings,
            access_digest=(
                external_access.digest if external_access is not None else None
            ),
            access_artifact_ids=(
                tuple(binding.artifact_id for binding in external_access.bindings)
                if external_access is not None
                else ()
            ),
        )
        return _write_record(directory, record, external_access=external_access)


def stage_reference_inputs(
    attempt: AssignmentAttempt,
    recipe: ExecutionRecipe,
    boundary: BoundaryProjection,
    view: StoreView,
    *,
    pipeline_run_id: str,
    step_number: int,
    admissions_root: str | Path,
) -> AdmissionReference:
    """Stage a curator unit's pinned StoreView without copying artifact content."""
    attempt = AssignmentAttempt.model_validate(attempt)
    boundary = BoundaryProjection.model_validate(boundary)
    _validate_input_contract(recipe, boundary)
    directory = admission_directory(admissions_root, attempt)
    record = AdmissionRecord(
        pipeline_run_id=pipeline_run_id,
        attempt=attempt,
        step_number=step_number,
        recipe=recipe,
        boundary=boundary,
        tables=(),
        view=view,
    )
    return _write_record(directory, record)


@contextmanager
def load_staged_admission(
    reference: AdmissionReference,
    *,
    admission_dir: Path,
    carriers_root: Path,
) -> Iterator[CapturedAdmission]:
    """Load one locally staged transient worker input bundle."""
    reference = AdmissionReference.model_validate(reference)
    fs = LocalFileSystem()
    admission_path = admission_dir / "admission.json"
    encoded = admission_path.read_bytes()
    if compute_content_digest(encoded) != reference.record_digest:
        msg = "Staged worker input digest changed"
        raise StoreIntegrityError(msg)
    record = AdmissionRecord.model_validate_json(encoded)
    if record.attempt != reference.attempt:
        msg = "Staged worker inputs belong to another assignment attempt"
        raise StoreIntegrityError(msg)
    _validate_input_contract(record.recipe, record.boundary)

    external_access: ExternalAccessRecord | None = None
    if record.access_digest is not None:
        access_bytes = (admission_dir / "external-access.json").read_bytes()
        if compute_content_digest(access_bytes) != record.access_digest:
            msg = "Staged external access digest changed"
            raise StoreIntegrityError(msg)
        external_access = ExternalAccessRecord.model_validate_json(access_bytes)

    if record.inputs_by_reference:
        yield CapturedAdmission(
            record=record,
            reference=reference,
            artifacts=None,
            carriers=MappingProxyType({}),
            external_access=external_access,
        )
        return

    by_path = {
        definition.table_path: definition
        for definition in ArtifactTypeDef.get_all().values()
    }
    with TemporaryDirectory(prefix="artisan-load-inputs-") as temporary:
        scratch = Path(temporary)
        tables = {}
        for item in record.tables:
            definition = by_path.get(item.table_path)
            if definition is None:
                msg = f"Unregistered input artifact table: {item.table_path!r}"
                raise StoreIntegrityError(msg)
            tables[item.table_path] = capture_table_payload(
                item,
                directory=str(admission_dir),
                scratch=scratch,
                expected_schema=definition.polars_schema(),
                fs=fs,
            )
        locations = {
            carrier.digest: str(carriers_root / carrier.relative_path)
            for carrier in record.carriers
        }
        bindings = {
            binding.artifact_id: binding.carrier_digest
            for binding in record.external_bindings
        }
        content = hydrate_artifact_content(tables, locations, bindings, artifact_fs=fs)
        artifacts = {
            item.address: content[item.artifact_id]
            for item in record.boundary.occurrences
        }
        carrier_map = {
            binding.artifact_id: next(
                c for c in record.carriers if c.digest == binding.carrier_digest
            )
            for binding in record.external_bindings
        }
        yield CapturedAdmission(
            record=record,
            reference=reference,
            artifacts=MappingProxyType(artifacts),
            carriers=MappingProxyType(carrier_map),
            external_access=external_access,
        )


def _write_record(
    directory: str,
    record: AdmissionRecord,
    *,
    external_access: ExternalAccessRecord | None = None,
) -> AdmissionReference:
    target_dir = Path(directory)
    target_dir.mkdir(parents=True, exist_ok=True)
    if external_access is not None:
        atomic_write_bytes(
            target_dir / "external-access.json",
            canonical_json_bytes(external_access.model_dump(mode="json")),
        )
    encoded = canonical_json_bytes(record.model_dump(mode="json"))
    atomic_write_bytes(target_dir / "admission.json", encoded)
    return AdmissionReference(
        attempt=record.attempt,
        record_digest=compute_content_digest(encoded),
    )


def _unique_content(
    artifacts: Mapping[OccurrenceAddress, Artifact],
) -> dict[str, Artifact]:
    content: dict[str, Artifact] = {}
    for artifact in artifacts.values():
        artifact_id = cast(str, artifact.artifact_id)
        content.setdefault(artifact_id, artifact)
    return content


def _manage_carriers(
    content: Mapping[str, Artifact],
    files_root: str,
    scratch: Path,
    fs: AbstractFileSystem,
    artifact_fs: AbstractFileSystem | None,
) -> tuple[tuple[ManagedCarrier, ...], tuple[ManagedArtifactBinding, ...]]:
    carriers: dict[str, ManagedCarrier] = {}
    bindings: dict[str, ManagedArtifactBinding] = {}
    for artifact_id, artifact in sorted(content.items()):
        if not artifact.EXTERNALLY_BACKED:
            continue
        source = artifact._managed_location
        if not isinstance(source, str) or not source:
            msg = "Externally backed input artifact has no location"
            raise StoreIntegrityError(msg)
        copy_path = scratch / f"carrier-{len(bindings)}"
        with (
            open_external(source, artifact_fs or fs) as stream,
            copy_path.open("xb") as dst,
        ):
            digest, size = compute_stream_digest(stream, destination=dst)
        carrier = ManagedCarrier(digest=digest, size_bytes=size)
        dest = uri_join(files_root, carrier.relative_path)
        publish_immutable_file(fs, dest, str(copy_path), source_fs=LocalFileSystem())
        carriers[digest] = carrier
        bindings[artifact_id] = ManagedArtifactBinding(
            artifact_id=artifact_id, carrier_digest=digest
        )
    return (
        tuple(carriers[k] for k in sorted(carriers)),
        tuple(bindings[k] for k in sorted(bindings)),
    )


def _stage_input_tables(
    content: Mapping[str, Artifact],
    directory: str,
    scratch: Path,
    fs: AbstractFileSystem,
) -> tuple[StagedTableFile, ...]:
    by_kind: dict[str, list[Artifact]] = {}
    for artifact_id in sorted(content):
        artifact = content[artifact_id]
        by_kind.setdefault(artifact.artifact_type, []).append(artifact)
    tables = []
    for kind in sorted(by_kind):
        definition = ArtifactTypeDef.get(kind)
        tables.append(
            stage_table_payload(
                definition.table_path,
                definition.parquet_filename(),
                (item.to_row() for item in by_kind[kind]),
                definition.polars_schema(),
                directory,
                scratch,
                fs,
            )
        )
    return tuple(sorted(tables, key=lambda item: item.filename))


def _validate_external_content(
    attempt: AssignmentAttempt,
    content: Mapping[str, Artifact],
    external_access: ExternalAccessRecord | None,
) -> ExternalAccessRecord | None:
    if external_access is None:
        return None
    if external_access.attempt != attempt:
        msg = "External access record belongs to another assignment attempt"
        raise ValueError(msg)
    for binding in external_access.bindings:
        if binding.artifact_id not in content:
            msg = "External access binding names an artifact outside admitted inputs"
            raise ValueError(msg)
    return external_access


def _validate_input_contract(
    recipe: ExecutionRecipe, boundary: BoundaryProjection
) -> None:
    try:
        validate_constant_context(recipe, boundary)
    except ValueError as error:
        raise StoreIntegrityError(str(error)) from error
    specs = {item.role: item for item in recipe.inputs}
    roles = boundary.input_roles()
    if recipe.policy.shared_input_roles:
        try:
            validate_partition_shape(roles, recipe.policy)
        except ValueError as error:
            raise StoreIntegrityError(str(error)) from error
    if (not recipe.runtime_defined_inputs and roles.keys() - specs.keys()) or {
        role for role, spec in specs.items() if spec.required
    } - roles.keys():
        msg = "Admitted input roles disagree with the frozen recipe"
        raise StoreIntegrityError(msg)
    occurrences = {item.address: item for item in boundary.occurrences}
    captured = {
        (item.primary, item.artifact_type)
        for item in boundary.frozen_context.associations
    }
    for role, addresses in roles.items():
        if role not in specs:
            continue
        for address in addresses:
            if not ArtifactTypes.matches(
                specs[role].artifact_type, occurrences[address].artifact_type
            ):
                msg = "Admitted input artifact type disagrees with the frozen recipe"
                raise StoreIntegrityError(msg)
            if any(
                (address, kind) not in captured for kind in specs[role].with_associated
            ):
                msg = "Admitted input is missing a required associated artifact capture"
                raise StoreIntegrityError(msg)
    for item in boundary.occurrences:
        if (
            item.artifact_type == ArtifactTypes.CONFIG
            and ArtifactTypeDef.get_model(item.artifact_type)
            is not ExecutionConfigArtifact
        ):
            msg = "Config artifact type mismatch"
            raise StoreIntegrityError(msg)
