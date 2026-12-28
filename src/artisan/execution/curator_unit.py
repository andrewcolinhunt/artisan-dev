"""Run a curator as one unit on the IDs of its inputs."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Sequence
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, cast

import polars as pl
from pydantic import JsonValue

from artisan.composites.base.compiled import CompiledPlan
from artisan.execution.composition import PlanExecution
from artisan.execution.curator_resources import curator_resources
from artisan.execution.exceptions import PassthroughValidationError
from artisan.execution.executor import Executor
from artisan.execution.lineage.stream import (
    StreamedOccurrences,
    validate_stream_outputs,
)
from artisan.execution.recording.durable import record_curator_metadata
from artisan.execution.scientific_failure import scientific_phase
from artisan.execution.utils import validate_passthrough_result
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.provenance import ArtifactProvenanceEdge
from artisan.schemas.execution.artifact_result import (
    ArtifactResult,
    ArtifactStreamResult,
)
from artisan.schemas.execution.curator_result import PassthroughResult
from artisan.schemas.provenance.occurrence import OccurrenceAddress
from artisan.schemas.provenance.projection import (
    BoundaryProjection,
    OccurrenceRelation,
    RoleOccurrences,
)
from artisan.schemas.specs.input_models import CuratorInput
from artisan.storage.io.streamed_seal import StreamedResult, StreamedResultWriter
from artisan.utils.timing import phase_timer

if TYPE_CHECKING:
    from artisan.storage.core.artifact_store import ArtifactStore


def execute_curator_unit(
    plan: CompiledPlan,
    boundary: BoundaryProjection,
    executor: Executor,
    *,
    invocation_id: str,
    step_number: int,
    artifact_store: ArtifactStore,
    sensitive_values: tuple[str, ...] = (),
) -> PlanExecution | StreamedResult:
    """Run the curator on artifact IDs and its view of the store.

    Returns:
        The input entries that a ``PassthroughResult`` selects, or the finished
        files of the drafts that it made. The executor owns those files.
    """
    operation = plan.instantiate()
    assert isinstance(operation, OperationDefinition)
    ids = {item.address: item.artifact_id for item in boundary.occurrences}
    entries: dict[str, list[OccurrenceAddress]] = {}
    frames = {}
    for role, addresses in boundary.input_roles().items():
        members = [ids[address] for address in addresses]
        frames[role] = pl.DataFrame(
            {"artifact_id": members}, schema={"artifact_id": pl.String}
        )
        for artifact_id, address in zip(members, addresses, strict=True):
            entries.setdefault(artifact_id, []).append(address)
    record = partial(
        record_curator_metadata, operation, sensitive_values=sensitive_values
    )
    curator_id = f"{invocation_id}/curator"
    with (
        executor.observed_invocation(operation, curator_id) as (paths, timings),
        scientific_phase("execute"),
        curator_resources(paths.files, preserve_working=True),
        artifact_store._unit_files(cast(str, paths.files)),
    ):
        with phase_timer("setup", timings):
            inputs = CuratorInput(frames, _load_associated(boundary, artifact_store))
        with phase_timer("execute", timings):
            result: object = operation.execute_curator(
                inputs=inputs,
                step_number=step_number,
                artifact_store=artifact_store,
            )
            if isinstance(result, PassthroughResult):
                _validate_selection(operation, result)
                metadata = record(result.metadata)
                projection = _project_selection(operation, result, entries, boundary)
                return PlanExecution(ArtifactResult(), projection, {}, metadata)
            assert paths.execute is not None
            occurrences = StreamedOccurrences(
                boundary,
                operation.outputs,
                invocation_id=curator_id,
                step_number=step_number,
            )
            writer = StreamedResultWriter(occurrences, Path(paths.execute))
            return _write_drafts(operation, result, writer, record)


def _load_associated(
    boundary: BoundaryProjection, store: ArtifactStore
) -> dict[tuple[str, str], tuple[Artifact, ...]]:
    """Load the artifacts that were captured for each input, by input ID and type."""
    ids = {item.address: item.artifact_id for item in boundary.occurrences}
    members = {
        (ids[item.primary], item.artifact_type): [
            ids[member] for member in item.members
        ]
        for item in boundary.frozen_context.associations
    }
    wanted: dict[str, set[str]] = {}
    for (_, kind), found in members.items():
        wanted.setdefault(kind, set()).update(found)
    loaded = {
        kind: store.get_artifacts_by_type(sorted(found), kind)
        for kind, found in wanted.items()
    }
    return {
        (primary, kind): tuple(loaded[kind][member] for member in found)
        for (primary, kind), found in members.items()
    }


def _project_selection(
    operation: OperationDefinition,
    result: PassthroughResult,
    entries: Mapping[str, Sequence[OccurrenceAddress]],
    boundary: BoundaryProjection,
) -> BoundaryProjection:
    declared = _declared_parents(result.lineage_edges or (), entries, boundary)
    exports = tuple(
        RoleOccurrences(
            role=role,
            occurrences=_select_entries(result.passthrough.get(role, ()), entries),
        )
        for role in operation.outputs
    )
    return BoundaryProjection.model_validate(
        {
            **dict(boundary),
            "exports": exports,
            "parents": declared,
            "associations": declared,
        }
    )


def _write_drafts(
    operation: OperationDefinition,
    result: object,
    writer: StreamedResultWriter,
    record: Callable[[Mapping[str, object]], dict[str, JsonValue]],
) -> StreamedResult:
    """Write every draft, and close a stream even if one of them fails."""
    if isinstance(result, ArtifactResult):
        _require_success(result)
        metadata = record(result.metadata)
        writer.add_result(result)
        return writer.finish(metadata)
    if not isinstance(result, ArtifactStreamResult):
        msg = (
            f"{operation.name} must return a PassthroughResult, an ArtifactResult "
            f"or an ArtifactStreamResult, not {type(result).__name__}"
        )
        raise PassthroughValidationError(msg)
    try:
        validate_stream_outputs(operation.outputs)
        metadata = record(result.metadata)
        for emission in result.items:
            writer.add(emission)
            del emission
    finally:
        result.close()
    return writer.finish(metadata)


def _require_success(result: ArtifactResult | PassthroughResult) -> None:
    if not result.success:
        raise RuntimeError(result.error or "Unknown error")


def _validate_selection(
    operation: OperationDefinition, result: PassthroughResult
) -> None:
    _require_success(result)
    if undeclared := result.passthrough.keys() - operation.outputs.keys():
        msg = f"{operation.name} returned undeclared output roles: {sorted(undeclared)}"
        raise PassthroughValidationError(msg)
    validate_passthrough_result(result, operation.outputs)


def _declared_parents(
    edges: Iterable[ArtifactProvenanceEdge],
    entries: Mapping[str, Sequence[OccurrenceAddress]],
    boundary: BoundaryProjection,
) -> tuple[OccurrenceRelation, ...]:
    """Give every entry of a child each different output that supplied its parent."""
    producers = {item.boundary: item.producer for item in boundary.input_attribution}
    suppliers: dict[str, tuple[OccurrenceAddress, ...]] = {}
    declared: dict[OccurrenceRelation, None] = {}
    for edge in edges:
        parent, child = edge.source_artifact_id, edge.target_artifact_id
        for artifact_id in (parent, child):
            if artifact_id not in entries:
                raise _not_an_input(artifact_id)
        if parent not in suppliers:
            distinct = {producers[address]: address for address in entries[parent]}
            suppliers[parent] = tuple(distinct.values())
        if parent == child:
            continue
        for source in suppliers[parent]:
            for target in entries[child]:
                declared[OccurrenceRelation(source=source, target=target)] = None
    return tuple(declared)


def _not_an_input(artifact_id: str) -> PassthroughValidationError:
    msg = f"Returned artifact {artifact_id!r} is not an input of this step"
    return PassthroughValidationError(msg)


def _select_entries(
    artifact_ids: Sequence[str], entries: Mapping[str, Sequence[OccurrenceAddress]]
) -> tuple[OccurrenceAddress, ...]:
    """Match the first use of an ID to its first input entry, the second to the second.

    Any use beyond the number of entries takes the last one.
    """
    used: dict[str, int] = {}
    selected = []
    for artifact_id in artifact_ids:
        if artifact_id not in entries:
            raise _not_an_input(artifact_id)
        members = entries[artifact_id]
        position = used.get(artifact_id, 0)
        used[artifact_id] = position + 1
        selected.append(members[min(position, len(members) - 1)])
    return tuple(selected)
