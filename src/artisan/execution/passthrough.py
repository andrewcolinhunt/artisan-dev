"""Run a curator that only selects among its admitted inputs."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, cast

import polars as pl

from artisan.composites.base.compiled import CompiledPlan
from artisan.execution.composition import PlanExecution
from artisan.execution.exceptions import PassthroughValidationError
from artisan.execution.scientific_failure import scientific_phase
from artisan.execution.utils import validate_passthrough_result
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.schemas.execution.curator_result import ArtifactResult, PassthroughResult
from artisan.schemas.provenance.occurrence import OccurrenceAddress
from artisan.schemas.provenance.projection import BoundaryProjection, RoleOccurrences
from artisan.schemas.specs.input_models import CuratorInput

if TYPE_CHECKING:
    from artisan.storage.core.artifact_store import ArtifactStore


def execute_passthrough(
    plan: CompiledPlan, boundary: BoundaryProjection, *, step_number: int
) -> PlanExecution:
    """Run the curator on artifact IDs and export the input entries that it returns."""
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
    with scientific_phase("execute"):
        result = operation.execute_curator(
            inputs=CuratorInput(frames),
            step_number=step_number,
            artifact_store=cast("ArtifactStore", None),
        )
        selection = _validated_selection(operation, result)
        exports = tuple(
            RoleOccurrences(
                role=role,
                occurrences=_select_entries(selection.get(role, ()), entries),
            )
            for role in operation.outputs
        )
    projection = BoundaryProjection.model_validate(
        {**dict(boundary), "exports": exports}
    )
    return PlanExecution(ArtifactResult(), projection, {})


def _validated_selection(
    operation: OperationDefinition, result: object
) -> Mapping[str, Sequence[str]]:
    if not isinstance(result, PassthroughResult):
        msg = f"{operation.name} must return a PassthroughResult, not {type(result).__name__}"
        raise PassthroughValidationError(msg)
    if not result.success:
        raise RuntimeError(result.error or "Unknown error")
    if result.metadata or result.lineage_edges:
        msg = (
            f"{operation.name} selects inputs, so it cannot return metadata or lineage"
        )
        raise PassthroughValidationError(msg)
    if undeclared := result.passthrough.keys() - operation.outputs.keys():
        msg = f"{operation.name} returned undeclared output roles: {sorted(undeclared)}"
        raise PassthroughValidationError(msg)
    validate_passthrough_result(result, operation.outputs)
    return result.passthrough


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
            msg = f"Returned artifact {artifact_id!r} is not an input of this step"
            raise PassthroughValidationError(msg)
        members = entries[artifact_id]
        position = used.get(artifact_id, 0)
        used[artifact_id] = position + 1
        selected.append(members[min(position, len(members) - 1)])
    return tuple(selected)
