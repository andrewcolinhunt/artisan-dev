"""References to the outputs of steps, synthetic ones included."""

from __future__ import annotations

from artisan.schemas.execution.assignment import AssignmentIdentity
from artisan.schemas.orchestration.output_reference import (
    OutputReference,
    StepSource,
    StoreIdentity,
)
from artisan.schemas.provenance.projection import AcceptedOccurrence
from artisan.storage.core.retained_reader import AcceptedArtifact, AcceptedRole

SYNTHETIC_STORE = StoreIdentity(
    delta_root="/synthetic/delta",
    files_root="/synthetic/files",
    steps_table_id="00000000-0000-0000-0000-000000000001",
)


def output_reference(
    step_run_id: str,
    *,
    role: str = "data",
    artifact_type: str = "any",
    store: StoreIdentity = SYNTHETIC_STORE,
) -> OutputReference:
    """Construct an exact source; real-store tests supply their actual identity."""
    return OutputReference(
        source=StepSource(store=store, step_run_id=step_run_id),
        role=role,
        artifact_type=artifact_type,
    )


def reused_by(
    step_run_id: str, roles: tuple[AcceptedRole, ...], *, unit_index: int | None = None
) -> tuple[AcceptedRole, ...]:
    """Name outputs as those of the same units, or of one unit, of a step that reused them."""

    def named(item: AcceptedArtifact) -> AcceptedArtifact:
        assert isinstance(item.reference, AcceptedOccurrence)
        original = item.reference.accepted_by.unit_index
        unit = AssignmentIdentity(
            step_run_id=step_run_id,
            unit_index=original if unit_index is None else unit_index,
        )
        reference = item.reference.model_copy(update={"accepted_by": unit})
        return AcceptedArtifact(reference, item.artifact)

    return tuple(
        AcceptedRole(group.role, tuple(named(item) for item in group.occurrences))
        for group in roles
    )
