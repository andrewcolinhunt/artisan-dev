"""Frozen private schema_version=1 PublicationExport decoders.

Preserves read-only inspection compatibility for existing version-1 publication
bundles independently of live store schemas.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Annotated, Any, Literal

import polars as pl
from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    SerializerFunctionWrapHandler,
    field_validator,
    model_serializer,
    model_validator,
)

from artisan.errors import StoreIntegrityError
from artisan.schemas.enums import CachePolicy, FailurePolicy, TablePath
from artisan.schemas.orchestration.step_lifecycle import (
    TERMINAL_STEP_STATUSES,
    CancellationStatus,
    StepDisposition,
    StepStatus,
    classify_step_status,
)
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.orchestration.step_state import StepState
from artisan.utils.hashing import (
    canonical_json_bytes,
    compute_content_digest,
    compute_stream_digest,
)

_MANIFEST = "inspection.json"

type _Digest32 = Annotated[str, Field(pattern=r"^[0-9a-f]{32}$", strict=True)]
type _Digest64 = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$", strict=True)]
type _ArtifactId = Annotated[str, Field(pattern=r"^[0-9a-fA-F]{32}$", strict=True)]

V1_ARTIFACT_INDEX_SCHEMA: dict[str, Any] = {
    "artifact_id": pl.String,
    "artifact_type": pl.String,
    "origin_step_number": pl.Int32,
    "metadata": pl.String,
}

V1_ARTIFACT_LOCATIONS_SCHEMA: dict[str, Any] = {
    "artifact_id": pl.String,
    "uri": pl.String,
}

V1_STEPS_SCHEMA: dict[str, Any] = {
    "step_run_id": pl.String,
    "step_spec_id": pl.String,
    "pipeline_run_id": pl.String,
    "replay_of_execution_run_id": pl.String,
    "step_number": pl.Int32,
    "step_name": pl.String,
    "status": pl.String,
    "state_sequence": pl.UInt32,
    "store_sequence": pl.Int64,
    "disposition": pl.String,
    "cancellation_status": pl.String,
    "operation_class": pl.String,
    "params_json": pl.String,
    "input_refs_json": pl.String,
    "compute_backend": pl.String,
    "compute_options_json": pl.String,
    "output_roles_json": pl.String,
    "output_types_json": pl.String,
    "total_count": pl.Int32,
    "succeeded_count": pl.Int32,
    "failed_count": pl.Int32,
    "timestamp": pl.Datetime("us", "UTC"),
    "duration_seconds": pl.Float64,
    "error": pl.String,
    "metadata": pl.String,
}

V1_STEPS_SCHEMA_LEGACY: dict[str, Any] = {
    key: dtype for key, dtype in V1_STEPS_SCHEMA.items() if key != "store_sequence"
}

V1_ARTIFACT_EDGES_SCHEMA: dict[str, Any] = {
    "execution_run_id": pl.String,
    "source_artifact_id": pl.String,
    "target_artifact_id": pl.String,
    "source_artifact_type": pl.String,
    "target_artifact_type": pl.String,
    "source_role": pl.String,
    "target_role": pl.String,
    "step_boundary": pl.Boolean,
}

V1_CURATOR_ARTIFACT_EDGES_SCHEMA: dict[str, Any] = {
    "execution_run_id": pl.String,
    "source_artifact_id": pl.String,
    "target_artifact_id": pl.String,
    "source_artifact_type": pl.String,
    "target_artifact_type": pl.String,
    "source_role": pl.String,
    "target_role": pl.String,
    "group_id": pl.String,
    "step_boundary": pl.Boolean,
}

V1_EXECUTION_EDGES_SCHEMA: dict[str, Any] = {
    "execution_run_id": pl.String,
    "direction": pl.String,
    "role": pl.String,
    "artifact_id": pl.String,
}


class _V1Model(BaseModel):
    model_config = ConfigDict(
        extra="forbid", frozen=True, revalidate_instances="always"
    )


class V1TableFile(_V1Model):
    table_path: str = Field(min_length=1, strict=True)
    filename: str = Field(pattern=r"^[a-zA-Z_][a-zA-Z0-9_-]*\.parquet$", strict=True)
    digest: _Digest32
    size_bytes: int = Field(gt=0, strict=True)
    row_count: int = Field(ge=0, strict=True)


class V1Carrier(_V1Model):
    digest: _Digest32
    size_bytes: int = Field(ge=0, strict=True)

    @property
    def relative_path(self) -> str:
        return f"carriers/{self.digest[:2]}/{self.digest}.bin"


class V1ArtifactBinding(_V1Model):
    artifact_id: _Digest32
    carrier_digest: _Digest32


class V1AssignmentIdentity(_V1Model):
    step_run_id: _Digest32
    unit_index: int = Field(ge=0, strict=True)


class V1AssignmentAttempt(_V1Model):
    assignment: V1AssignmentIdentity
    attempt: int = Field(ge=0, strict=True)
    generation: int = Field(ge=0, strict=True)
    recipe_digest: _Digest32
    software_digest: _Digest64
    software_cacheable: bool = Field(default=True, strict=True)
    input_context_digest: _Digest32
    match_key: _Digest32 | None = None
    replay_of_execution_run_id: _Digest32 | None = None


class V1DeliveryIdentity(_V1Model):
    attempt: V1AssignmentAttempt
    delivery_id: _Digest32


class V1OccurrenceAddress(_V1Model):
    invocation_id: str = Field(min_length=1, strict=True)
    role: str = Field(min_length=1, strict=True)
    index: int = Field(ge=0, strict=True)


class V1RoleOccurrences(_V1Model):
    role: str = Field(min_length=1, strict=True)
    occurrences: tuple[V1OccurrenceAddress, ...]


class V1ProjectedOccurrence(_V1Model):
    address: V1OccurrenceAddress
    artifact_id: _ArtifactId
    artifact_type: str = Field(min_length=1, strict=True)


class V1AcceptedOccurrence(_V1Model):
    delivery_id: _Digest32
    seal_digest: _Digest32
    accepted_by: V1AssignmentIdentity | None = None
    address: V1OccurrenceAddress

    @model_serializer(mode="wrap")
    def _serialize(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        data = dict(handler(self))
        if self.accepted_by is None:
            data.pop("accepted_by", None)
        return data


class V1AcceptedCuratorOccurrence(_V1Model):
    step_run_id: _Digest32
    plan_digest: _Digest32
    address: V1OccurrenceAddress


type V1AcceptedProducer = V1AcceptedOccurrence | V1AcceptedCuratorOccurrence


class V1BoundaryInputAttribution(_V1Model):
    boundary: V1OccurrenceAddress
    producer: V1AcceptedProducer | None


class V1OccurrenceRelation(_V1Model):
    source: V1OccurrenceAddress
    target: V1OccurrenceAddress


class V1FrozenAssociation(_V1Model):
    primary: V1OccurrenceAddress
    artifact_type: str = Field(min_length=1, strict=True)
    members: tuple[V1OccurrenceAddress, ...]


class V1FrozenReferences(_V1Model):
    source: V1OccurrenceAddress
    members: tuple[V1OccurrenceAddress, ...]
    direct_parents: tuple[V1OccurrenceAddress, ...] = ()


class V1FrozenConstant(_V1Model):
    call_path: tuple[str, ...] = Field(min_length=1)
    role: str = Field(min_length=1, strict=True)
    occurrences: tuple[V1OccurrenceAddress, ...]


class V1FrozenBoundaryContext(_V1Model):
    associations: tuple[V1FrozenAssociation, ...] = ()
    references: tuple[V1FrozenReferences, ...] = ()
    constants: tuple[V1FrozenConstant, ...] = ()

    def occurrence_addresses(self) -> frozenset[V1OccurrenceAddress]:
        addresses: set[V1OccurrenceAddress] = set()
        for association in self.associations:
            addresses.add(association.primary)
            addresses.update(association.members)
        for reference in self.references:
            addresses.add(reference.source)
            addresses.update(reference.members)
        for constant in self.constants:
            addresses.update(constant.occurrences)
        return frozenset(addresses)


class V1BoundaryProjection(_V1Model):
    domain: Literal["artisan.boundary-projection"] = "artisan.boundary-projection"
    boundary_inputs: tuple[V1RoleOccurrences, ...]
    input_attribution: tuple[V1BoundaryInputAttribution, ...]
    occurrences: tuple[V1ProjectedOccurrence, ...]
    exports: tuple[V1RoleOccurrences, ...]
    support: tuple[V1OccurrenceAddress, ...] = ()
    parents: tuple[V1OccurrenceRelation, ...] = ()
    associations: tuple[V1OccurrenceRelation, ...] = ()
    references: tuple[V1OccurrenceRelation, ...] = ()
    frozen_context: V1FrozenBoundaryContext = Field(
        default_factory=V1FrozenBoundaryContext
    )

    def boundary_addresses(self) -> frozenset[V1OccurrenceAddress]:
        return (
            frozenset(
                address
                for group in self.boundary_inputs
                for address in group.occurrences
            )
            | self.frozen_context.occurrence_addresses()
        )


class V1InspectedResult(_V1Model):
    delivery: V1DeliveryIdentity
    seal_digest: _Digest32
    admission_digest: _Digest32
    recipe: dict[str, Any]
    projection: V1BoundaryProjection
    replay_configuration: dict[str, Any]
    replay_diagnostic: dict[str, Any] | None = None
    omitted_locators: tuple[Literal["source_seal_uri"], ...] = ("source_seal_uri",)
    redacted_configuration_fields: tuple[Literal["unavailable_reason"], ...] = ()


class V1CuratorContentOccurrence(_V1Model):
    occurrence: V1ProjectedOccurrence
    sources: tuple[V1AcceptedProducer, ...] = ()


class V1CuratorQueryMembership(_V1Model):
    primary: V1OccurrenceAddress
    artifact_type: str = Field(min_length=1, strict=True)
    members: tuple[V1OccurrenceAddress, ...]


class V1CuratorProjection(_V1Model):
    domain: Literal["artisan.curator-projection"] = "artisan.curator-projection"
    occurrences: tuple[V1CuratorContentOccurrence, ...]
    outputs: tuple[V1RoleOccurrences, ...]
    queries: tuple[V1CuratorQueryMembership, ...] = ()
    references: tuple[V1FrozenReferences, ...] = ()
    lineage: tuple[V1OccurrenceRelation, ...] = ()


class V1CuratorInputMember(_V1Model):
    artifact_id: _ArtifactId
    artifact_type: str = Field(min_length=1, strict=True)
    producers: tuple[V1AcceptedProducer, ...] = ()


class V1CuratorInputRole(_V1Model):
    role: str = Field(min_length=1, strict=True)
    members: tuple[V1CuratorInputMember, ...]


class V1InspectedCurator(_V1Model):
    step_run_id: _Digest32
    execution_run_id: _Digest32
    plan_digest: _Digest32
    admission_digest: _Digest32
    operation_name: str = Field(min_length=1, strict=True)
    operation_version: str = Field(min_length=1, strict=True)
    definition: dict[str, Any] | None
    software_digest: _Digest64 | None
    inputs: tuple[V1CuratorInputRole, ...]
    associations: tuple[dict[str, Any], ...]
    view: dict[str, Any]
    projection: V1CuratorProjection
    success: bool = Field(strict=True)
    replay_of_execution_run_id: _Digest32 | None = None
    omitted_fields: tuple[Literal["step_record"], ...] = ("step_record",)


class V1InspectedRegistration(_V1Model):
    step_run_id: _Digest32
    step_number: int = Field(ge=0, strict=True)
    operation_name: str = Field(min_length=1, strict=True)
    plan_digest: _Digest32
    input_artifact_ids: tuple[_Digest32, ...] = Field(min_length=1)
    omitted_locators: tuple[Literal["input_uris"], ...] = ("input_uris",)


class V1InspectedFailedResult(_V1Model):
    delivery: V1DeliveryIdentity
    step_run_id: _Digest32
    plan_digest: _Digest32
    admission_digest: _Digest32
    recipe: dict[str, Any]


class V1InspectedUnit(_V1Model):
    unit_index: int = Field(ge=0, strict=True)
    execution_run_id: _Digest32 | None
    reused: bool = Field(strict=True)
    error: str | None = Field(min_length=1)


class V1InspectedCurrentUnits(_V1Model):
    kind: Literal["current_units"] = "current_units"
    units: tuple[V1InspectedUnit, ...] = Field(min_length=1)
    failure_policy: FailurePolicy
    infrastructure_error: str | None = Field(min_length=1)


class V1InspectedWholeReuse(_V1Model):
    kind: Literal["whole_step_reuse"] = "whole_step_reuse"
    source_step_run_id: _Digest32
    source_plan_digest: _Digest32
    cache_policy: CachePolicy


class V1InspectedCuratorSelection(_V1Model):
    kind: Literal["curator"] = "curator"
    source_step_run_id: _Digest32
    source_plan_digest: _Digest32
    execution_run_id: _Digest32


type V1InspectedSelection = Annotated[
    V1InspectedCurrentUnits | V1InspectedWholeReuse | V1InspectedCuratorSelection,
    Field(discriminator="kind"),
]


class V1InspectedStep(_V1Model):
    step_run_id: _Digest32
    plan_digest: _Digest32
    result: StepResult
    selection: V1InspectedSelection


class V1InspectedRedaction(_V1Model):
    step_run_id: _Digest32
    location: Literal[
        "lifecycle", "result", "unit", "selection", "ownership_resolution"
    ]
    index: int = Field(ge=0, strict=True)
    field: Literal["error", "input_refs_json", "infrastructure_error", "reason"]


class V1InspectedOwnershipResolution(_V1Model):
    step_run_id: _Digest32
    resolved_at: AwareDatetime
    resolution: Literal["operator_confirmed_terminated"] = (
        "operator_confirmed_terminated"
    )
    termination_evidence: Literal["provider_verified", "operator_confirmed"]
    reason: str = Field(min_length=1, max_length=1024)
    prior_status: StepStatus
    prior_cancellation_status: CancellationStatus | None = None


class V1InspectedRuns(_V1Model):
    lifecycle: V1TableFile
    selections: tuple[V1InspectedStep, ...]
    failed_sources: tuple[V1InspectedFailedResult, ...]
    redactions: tuple[V1InspectedRedaction, ...]
    ownership_resolutions: tuple[V1InspectedOwnershipResolution, ...] = ()

    @model_serializer(mode="wrap")
    def _serialize_runs(self, handler: SerializerFunctionWrapHandler) -> dict[str, Any]:
        data = dict(handler(self))
        if not self.ownership_resolutions:
            data.pop("ownership_resolutions", None)
        return data


class V1RetainedInspectionManifest(_V1Model):
    """Frozen schema_version=1 manifest decoded for historical inspection exports."""

    domain: Literal["artisan.retained-inspection"] = "artisan.retained-inspection"
    schema_version: Literal[1] = 1
    purpose: Literal["sanitized_inspection"] = "sanitized_inspection"
    sources: tuple[V1InspectedResult, ...]
    curator_sources: tuple[V1InspectedCurator, ...] = ()
    registration_sources: tuple[V1InspectedRegistration, ...]
    artifact_index: V1TableFile
    curator_artifact_edges: V1TableFile | None = None
    runs: V1InspectedRuns | None = None
    tables: tuple[V1TableFile, ...]
    carriers: tuple[V1Carrier, ...]
    external_bindings: tuple[V1ArtifactBinding, ...]
    inspection_digest: _Digest32

    @field_validator("schema_version", mode="before")
    @classmethod
    def _strict_version(cls, value: object) -> object:
        if type(value) is not int:
            msg = "Inspection version must be an integer"
            raise ValueError(msg)
        return value

    @model_validator(mode="after")
    def _validate_digest(self) -> V1RetainedInspectionManifest:
        if self.artifact_index.table_path != TablePath.ARTIFACT_INDEX.value:
            msg = "Inspection index has another logical schema"
            raise ValueError(msg)
        if (
            self.curator_artifact_edges is not None
            and self.curator_artifact_edges.table_path != "provenance/artifact_edges"
        ):
            msg = "Inspection curator edges have another logical schema"
            raise ValueError(msg)
        if {binding.carrier_digest for binding in self.external_bindings} != {
            carrier.digest for carrier in self.carriers
        }:
            msg = "Inspection carrier membership is incomplete"
            raise ValueError(msg)
        return self


def _v1_inspection_digest(payload: dict[str, Any]) -> str:
    return compute_content_digest(
        b"artisan.retained-inspection\0" + canonical_json_bytes(payload)
    )


def load_v1_manifest(directory: Path, encoded: bytes) -> V1RetainedInspectionManifest:
    """Validate and decode a frozen schema_version=1 inspection manifest."""
    raw = json.loads(encoded.decode("utf-8"))
    if not isinstance(raw, dict):
        msg = "Inspection manifest must be a JSON object"
        raise StoreIntegrityError(msg)
    manifest = V1RetainedInspectionManifest.model_validate(raw)
    payload = {key: value for key, value in raw.items() if key != "inspection_digest"}
    if manifest.inspection_digest != _v1_inspection_digest(payload):
        msg = "Inspection digest does not match copied evidence"
        raise StoreIntegrityError(msg)
    expected = {
        _MANIFEST,
        manifest.artifact_index.filename,
        *(item.filename for item in manifest.tables),
        *(item.relative_path for item in manifest.carriers),
    }
    if manifest.curator_artifact_edges is not None:
        expected.add(manifest.curator_artifact_edges.filename)
    if manifest.runs is not None:
        expected.add(manifest.runs.lifecycle.filename)
    actual = {
        str(path.relative_to(directory))
        for path in directory.rglob("*")
        if path.is_file()
    }
    if any(path.is_symlink() for path in directory.rglob("*")) or actual != expected:
        msg = "Inspection directory differs from its closed file inventory"
        raise StoreIntegrityError(msg)
    return manifest


def read_v1_parquet(
    directory: Path, item: V1TableFile, expected_schema: dict[str, Any]
) -> pl.DataFrame:
    """Read and verify one Parquet file referenced by a v1 inspection manifest."""
    path = directory / item.filename
    with path.open("rb") as stream:
        digest, size = compute_stream_digest(stream)
    if (digest, size) != (item.digest, item.size_bytes):
        msg = f"Inspection table {item.filename!r} bytes changed"
        raise StoreIntegrityError(msg)
    frame = pl.read_parquet(path)
    if frame.height != item.row_count or dict(frame.schema) != expected_schema:
        msg = f"Inspection table {item.filename!r} differs from expected schema or rows"
        raise StoreIntegrityError(msg)
    return frame


def read_v1_steps(directory: Path, item: V1TableFile) -> pl.DataFrame:
    """Read and verify a v1 run-lifecycle Parquet file (with or without store_sequence)."""
    path = directory / item.filename
    with path.open("rb") as stream:
        digest, size = compute_stream_digest(stream)
    if (digest, size) != (item.digest, item.size_bytes):
        msg = f"Inspection table {item.filename!r} bytes changed"
        raise StoreIntegrityError(msg)
    frame = pl.read_parquet(path)
    schema = dict(frame.schema)
    if frame.height != item.row_count or schema not in (
        V1_STEPS_SCHEMA,
        V1_STEPS_SCHEMA_LEGACY,
    ):
        msg = f"Inspection table {item.filename!r} differs from expected schema or rows"
        raise StoreIntegrityError(msg)
    if "store_sequence" not in schema:
        frame = frame.with_columns(
            pl.lit(None, dtype=pl.Int64).alias("store_sequence")
        ).select(list(V1_STEPS_SCHEMA))
    return frame


def validate_v1_artifact_index(
    manifest: V1RetainedInspectionManifest, index: pl.DataFrame
) -> None:
    """Verify v1 index membership against declared sources and registrations."""
    expected = (
        {
            (item.artifact_id, item.artifact_type)
            for source in manifest.sources
            for item in source.projection.occurrences
        }
        | {
            (item.occurrence.artifact_id, item.occurrence.artifact_type)
            for source in manifest.curator_sources
            for item in source.projection.occurrences
        }
        | {
            (member.artifact_id, member.artifact_type)
            for source in manifest.curator_sources
            for role in source.inputs
            for member in role.members
        }
        | {
            (artifact_id, "file_ref")
            for source in manifest.registration_sources
            for artifact_id in source.input_artifact_ids
        }
    )
    if (
        index.height != len(expected)
        or index["artifact_id"].n_unique() != len(expected)
        or set(index.select("artifact_id", "artifact_type").iter_rows()) != expected
    ):
        msg = "Inspection index differs from exact source content membership"
        raise StoreIntegrityError(msg)


def decode_v1_step_state(row: dict[str, Any]) -> StepState:
    """Decode one v1 run-lifecycle row into a current StepState."""
    raw_meta = row.get("metadata")
    metadata = json.loads(raw_meta) if isinstance(raw_meta, str) and raw_meta else {}
    return StepState(
        pipeline_run_id=row["pipeline_run_id"],
        step_run_id=row["step_run_id"],
        step_number=row["step_number"],
        step_name=row["step_name"],
        replay_of_execution_run_id=row.get("replay_of_execution_run_id"),
        step_spec_id=row.get("step_spec_id"),
        status=StepStatus(row["status"]),
        state_sequence=int(row["state_sequence"]),
        disposition=(
            None
            if row.get("disposition") is None
            else StepDisposition(row["disposition"])
        ),
        cancellation_status=(
            None
            if row.get("cancellation_status") is None
            else CancellationStatus(row["cancellation_status"])
        ),
        operation_class=row["operation_class"],
        params_json=row["params_json"],
        input_refs_json=row["input_refs_json"],
        compute_backend=row["compute_backend"],
        compute_options_json=row["compute_options_json"],
        total_count=row.get("total_count"),
        succeeded_count=row.get("succeeded_count"),
        failed_count=row.get("failed_count"),
        timestamp=row["timestamp"],
        duration_seconds=row.get("duration_seconds"),
        error=row.get("error"),
        metadata=metadata,
        output_roles=frozenset(json.loads(row["output_roles_json"])),
        output_types=json.loads(row["output_types_json"]),
    )


def validate_v1_run_rows(
    manifest: V1RetainedInspectionManifest, rows: pl.DataFrame
) -> list[StepState]:
    """Decode and validate v1 lifecycle rows without live storage dependencies."""
    runs = manifest.runs
    if runs is None:
        msg = "Inspection bundle has no run inventory"
        raise ValueError(msg)
    if not rows.equals(rows.unique().sort("step_run_id", "state_sequence")):
        msg = "Inspection lifecycle must be unique and canonically ordered"
        raise StoreIntegrityError(msg)
    resolved_ids = {item.step_run_id for item in runs.ownership_resolutions}
    attempts: list[StepState] = []
    for group in rows.partition_by("step_run_id", maintain_order=True):
        if group["state_sequence"].to_list() != list(range(group.height)):
            msg = "Inspection lifecycle has a sequence gap"
            raise StoreIntegrityError(msg)
        state = decode_v1_step_state(group.row(-1, named=True))
        if state.status not in TERMINAL_STEP_STATUSES or (
            state.cancellation_status == CancellationStatus.UNKNOWN
            and state.step_run_id not in resolved_ids
        ):
            msg = "Inspection lifecycle is not quiescent"
            raise StoreIntegrityError(msg)
        attempts.append(state)
    _validate_v1_terminals(runs, attempts)
    return attempts


def _validate_v1_terminals(runs: V1InspectedRuns, attempts: list[StepState]) -> None:
    states = {state.step_run_id: state for state in attempts}
    selected = {item.step_run_id: item for item in runs.selections}
    if selected.keys() - states.keys():
        msg = "Inspection selection has no lifecycle attempt"
        raise StoreIntegrityError(msg)
    for owner, state in states.items():
        step = selected.get(owner)
        if step is not None and step.result != state.to_step_result():
            msg = "Inspection terminal differs from its selection"
            raise StoreIntegrityError(msg)
        if step is None and state.status in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}:
            msg = "Successful inspection attempt lacks a selection"
            raise StoreIntegrityError(msg)
        if step is not None and isinstance(step.selection, V1InspectedCurrentUnits):
            units = step.selection.units
            succeeded = sum(item.error is None for item in units)
            expected_status = classify_step_status(
                succeeded,
                len(units) - succeeded,
                step.selection.failure_policy,
                infrastructure_error=step.selection.infrastructure_error is not None,
                cancellation_status=step.result.cancellation_status,
            )
            if step.result.status != expected_status:
                msg = "Inspection result differs from its ordered unit outcomes"
                raise StoreIntegrityError(msg)


def v1_artifact_edges(
    manifest: V1RetainedInspectionManifest,
    *,
    direct: bool,
    directory: Path | None = None,
) -> pl.DataFrame:
    """Compute content-ID artifact edges from frozen v1 source projections."""
    rows: list[dict[str, Any]] = []
    for source in manifest.sources:
        if source.delivery.attempt.replay_of_execution_run_id is not None:
            continue
        proj = source.projection
        inventory = {item.address: item for item in proj.occurrences}
        boundary = proj.boundary_addresses()
        relations = proj.associations if direct else proj.parents
        for relation in relations:
            src, tgt = inventory[relation.source], inventory[relation.target]
            if src.artifact_id == tgt.artifact_id:
                continue
            rows.append(
                {
                    "execution_run_id": source.delivery.delivery_id,
                    "source_artifact_id": src.artifact_id,
                    "target_artifact_id": tgt.artifact_id,
                    "source_artifact_type": src.artifact_type,
                    "target_artifact_type": tgt.artifact_type,
                    "source_role": src.address.role,
                    "target_role": tgt.address.role,
                    "step_boundary": src.address in boundary,
                }
            )
    scientific = pl.DataFrame(rows, schema=V1_ARTIFACT_EDGES_SCHEMA)
    if manifest.curator_artifact_edges is None:
        return scientific.unique(maintain_order=True)
    if directory is None:
        msg = "Publication directory is required to read v1 curator artifact edges"
        raise ValueError(msg)
    curator_raw = read_v1_parquet(
        directory, manifest.curator_artifact_edges, V1_CURATOR_ARTIFACT_EDGES_SCHEMA
    )
    replay_ids = [
        source.execution_run_id
        for source in manifest.curator_sources
        if source.replay_of_execution_run_id is not None
    ]
    curator = curator_raw.filter(
        ~pl.col("execution_run_id").is_in(replay_ids)
        & (pl.col("source_artifact_id") != pl.col("target_artifact_id"))
    ).select(list(V1_ARTIFACT_EDGES_SCHEMA))
    return pl.concat([scientific, curator]).unique(maintain_order=True)


def v1_execution_edges(manifest: V1RetainedInspectionManifest) -> pl.DataFrame:
    """Compute content-ID execution edges from frozen v1 source projections."""
    rows: list[dict[str, str]] = []
    for source in manifest.sources:
        if source.delivery.attempt.replay_of_execution_run_id is not None:
            continue
        proj = source.projection
        ids = {item.address: item.artifact_id for item in proj.occurrences}
        for direction, groups in (
            ("input", proj.boundary_inputs),
            ("output", proj.exports),
        ):
            rows.extend(
                {
                    "execution_run_id": source.delivery.delivery_id,
                    "direction": direction,
                    "role": group.role,
                    "artifact_id": ids[address],
                }
                for group in groups
                for address in group.occurrences
            )
    for curator in manifest.curator_sources:
        if curator.replay_of_execution_run_id is not None:
            continue
        rows.extend(
            {
                "execution_run_id": curator.execution_run_id,
                "direction": "input",
                "role": group.role,
                "artifact_id": member.artifact_id,
            }
            for group in curator.inputs
            for member in group.members
        )
        curator_ids = {
            item.occurrence.address: item.occurrence.artifact_id
            for item in curator.projection.occurrences
        }
        rows.extend(
            {
                "execution_run_id": curator.execution_run_id,
                "direction": "output",
                "role": group.role,
                "artifact_id": curator_ids[address],
            }
            for group in curator.projection.outputs
            for address in group.occurrences
        )
    return pl.DataFrame(rows, schema=V1_EXECUTION_EDGES_SCHEMA).unique(
        maintain_order=True
    )


def v1_role_exports(
    manifest: V1RetainedInspectionManifest, state: StepState
) -> tuple[tuple[str, V1ProjectedOccurrence], ...]:
    """Return ordered (role, occurrence) exports for one accepted v1 step."""
    if state.status not in {StepStatus.SUCCEEDED, StepStatus.PARTIAL}:
        return ()
    assert manifest.runs is not None
    steps = {item.step_run_id: item for item in manifest.runs.selections}
    selected = steps[state.step_run_id].selection
    if isinstance(selected, V1InspectedWholeReuse):
        selected = steps[selected.source_step_run_id].selection
    if isinstance(selected, V1InspectedCuratorSelection):
        curator = next(
            item
            for item in manifest.curator_sources
            if item.execution_run_id == selected.execution_run_id
        )
        curator_inventory = {
            item.occurrence.address: item.occurrence
            for item in curator.projection.occurrences
        }
        return tuple(
            (group.role, curator_inventory[address])
            for group in curator.projection.outputs
            for address in group.occurrences
        )
    assert isinstance(selected, V1InspectedCurrentUnits)
    sources = {item.delivery.delivery_id: item for item in manifest.sources}
    exported: list[tuple[str, V1ProjectedOccurrence]] = []
    for unit in selected.units:
        if unit.error is None:
            assert unit.execution_run_id is not None
            scientific = sources[unit.execution_run_id]
            inventory = {
                item.address: item for item in scientific.projection.occurrences
            }
            exported.extend(
                (group.role, inventory[address])
                for group in scientific.projection.exports
                for address in group.occurrences
            )
    return tuple(exported)


def v1_unit_counts(
    manifest: V1RetainedInspectionManifest, state: StepState
) -> tuple[int | None, int | None, int | None, int | None, int | None]:
    """Return (total, accepted, reused, failed, running) unit counts for a v1 step."""
    assert manifest.runs is not None
    selections = {item.step_run_id: item for item in manifest.runs.selections}
    inspected = selections.get(state.step_run_id)
    if inspected is not None and isinstance(
        inspected.selection, V1InspectedCurrentUnits
    ):
        units = inspected.selection.units
        total = len(units)
        reused = sum(1 for u in units if u.error is None and u.reused)
        accepted = sum(1 for u in units if u.error is None and not u.reused)
        failed = sum(1 for u in units if u.error is not None)
        return total, accepted, reused, failed, 0
    if inspected is not None and isinstance(inspected.selection, V1InspectedWholeReuse):
        return (
            state.total_count,
            0,
            state.succeeded_count or 0,
            state.failed_count or 0,
            0,
        )
    if state.total_count is not None:
        succeeded = state.succeeded_count or 0
        is_cache_hit = state.disposition == StepDisposition.CACHE_HIT
        return (
            state.total_count,
            0 if is_cache_hit else succeeded,
            succeeded if is_cache_hit else 0,
            state.failed_count or 0,
            0,
        )
    return None, None, None, None, None
