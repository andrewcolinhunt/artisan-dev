"""The unit behind an accepted output, which may have reused another unit's result."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING

from artisan.schemas.execution.admission import AdmissionReference
from artisan.schemas.execution.assignment import AssignmentIdentity, SealedDelivery
from artisan.schemas.provenance.occurrence import OccurrenceAddress
from artisan.schemas.provenance.projection import (
    AcceptedOccurrence,
    AcceptedProducer,
    BoundaryProjection,
)
from artisan.storage.cache.retained_identity import match_inputs
from artisan.storage.io.admission import read_admission_record

if TYPE_CHECKING:
    from artisan.storage.io.retained_commit import RetainedCommitter


def unit_owner(assignment: AssignmentIdentity) -> str:
    """Return a short key that is unique among the units and steps of a store."""
    return f"{assignment.step_run_id}:{assignment.unit_index}"


@dataclass(frozen=True)
class ResultSelection:
    """A unit and the result it accepts; visibility is checked independently."""

    assignment: AssignmentIdentity
    receipt: SealedDelivery

    def reference(self, address: OccurrenceAddress) -> AcceptedOccurrence:
        """Name one occurrence of the result as an output of this unit."""
        return AcceptedOccurrence(
            delivery_id=self.receipt.delivery.delivery_id,
            seal_digest=self.receipt.seal_digest,
            accepted_by=self.assignment,
            address=address,
        )


@dataclass(frozen=True)
class AcceptedUnit(ResultSelection):
    """A unit of a store with where its inputs are recorded.

    ``admission`` holds the unit's own inputs. ``computed_from`` is the admission of
    the unit that computed the result, which is the same one unless this unit reused it.
    """

    step_number: int
    admission: AdmissionReference
    computed_from: AdmissionReference

    def input_producers(
        self, committer: RetainedCommitter
    ) -> Mapping[OccurrenceAddress, AcceptedProducer | None]:
        """Map each input that the result names to what supplied it to this unit."""
        current = _boundary(self.admission, committer)
        producers = {item.boundary: item.producer for item in current.input_attribution}
        if self.admission == self.computed_from:
            return producers
        original = _boundary(self.computed_from, committer)
        return {
            earlier: producers[later]
            for earlier, later in match_inputs(original, current).items()
        }


def _boundary(
    admission: AdmissionReference, committer: RetainedCommitter
) -> BoundaryProjection:
    return read_admission_record(
        admission, delta_root=committer.delta_root, fs=committer.fs
    ).boundary
