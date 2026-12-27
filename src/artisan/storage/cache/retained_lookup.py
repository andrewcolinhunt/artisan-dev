"""Unit cache lookup over the same accepted-result evidence."""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from functools import partial

from artisan.errors import StoreIntegrityError
from artisan.schemas.execution.admission import AdmissionReference
from artisan.schemas.execution.assignment import SealedDelivery
from artisan.schemas.execution.step_admission import StepAdmission
from artisan.schemas.provenance.projection import BoundaryProjection
from artisan.storage.cache.retained_identity import (
    UnitKey,
    cache_eligible,
    retained_unit_key,
)
from artisan.storage.core.retained_reader import (
    ResultSelection,
    RetainedReader,
)
from artisan.storage.io.admission import capture_admission, read_admission_record
from artisan.storage.io.retained_read import RetainedReadSnapshot


@dataclass(frozen=True)
class RetainedCacheHit:
    """Verified source for current admitted work; this does not publish reuse."""

    admission: AdmissionReference
    cache_key: str
    receipt: SealedDelivery

    @property
    def selection(self) -> ResultSelection:
        return ResultSelection(self.admission.attempt.assignment, self.receipt)


@dataclass(frozen=True)
class UnitLookup:
    """Hits in unit order, and why other units were recomputed.

    ``recomputed_inputs`` maps the position of each missed unit that an earlier
    result matches in all but the origin of its inputs to the roles concerned.
    """

    hits: tuple[RetainedCacheHit, ...]
    recomputed_inputs: Mapping[int, tuple[str, ...]]


def admitted_cache_keys(
    admission: StepAdmission,
    *,
    reader: RetainedReader,
    check_cancelled: Callable[[], None],
) -> tuple[UnitKey | None, ...]:
    """Verify each unit's frozen inputs once and return the ordered cache keys.

    A key only finds candidates. Recording reuse verifies the inputs and the
    source again. Work that can never be reused has no key, and its inputs are
    not read. ``check_cancelled`` may raise to stop between inputs.
    """
    if not any(
        cache_eligible(admission.recipe, item.attempt) for item in admission.assignments
    ):
        return (None,) * len(admission.assignments)
    with reader.committer._read_snapshot(check_cancelled=check_cancelled) as snapshot:
        return tuple(
            _admitted_key(item, reader, snapshot) for item in admission.assignments
        )


def lookup_units(
    admissions: Sequence[AdmissionReference],
    keys: Sequence[UnitKey | None],
    *,
    reader: RetainedReader,
    check_cancelled: Callable[[], None],
) -> UnitLookup:
    """Return a verified hit, in unit order, for every unit that has one.

    Sources may come from different historical steps, including successful units
    of a partially successful step. The controller must durably record each
    selection before making it visible. ``check_cancelled`` may raise to stop
    between candidates.
    """
    wanted = {unit.key for unit in keys if unit is not None}
    if not wanted:
        return UnitLookup((), {})
    contents = {unit.content_key for unit in keys if unit is not None}
    same_content: dict[str, UnitKey] = {}
    committer = reader.committer
    sources: dict[str, SealedDelivery] = {}
    with committer._read_snapshot(check_cancelled=check_cancelled) as snapshot:
        for candidate in reader._completed_plans(snapshot):
            if len(sources) == len(wanted):
                break
            snapshot.check_cancelled()
            metadata = read_admission_record(
                candidate.admission, delta_root=committer.delta_root, fs=committer.fs
            )
            earlier = retained_unit_key(
                metadata.recipe, metadata.attempt, metadata.boundary
            )
            if earlier is None:
                continue
            if earlier.content_key in contents:
                same_content.setdefault(earlier.content_key, earlier)
            if earlier.key in wanted and earlier.key not in sources:
                with reader._capture_inputs(candidate.receipt, snapshot):
                    sources[earlier.key] = candidate.receipt
    hits: list[RetainedCacheHit] = []
    recomputed: dict[int, tuple[str, ...]] = {}
    for position, (admission, unit) in enumerate(zip(admissions, keys, strict=True)):
        if unit is None:
            continue
        if unit.key in sources:
            hits.append(RetainedCacheHit(admission, unit.key, sources[unit.key]))
        elif unit.content_key in same_content:
            recomputed[position] = unit.recomputed_roles(same_content[unit.content_key])
    return UnitLookup(tuple(hits), recomputed)


def _leave_to_reuse_or_commit(_boundary: BoundaryProjection) -> None:
    """Skip a check that follows, whether the lookup finds a result or not."""


def _admitted_key(
    admission: AdmissionReference, reader: RetainedReader, read: RetainedReadSnapshot
) -> UnitKey | None:
    read.check_cancelled()
    committer = reader.committer
    state = committer.journal.state(admission.attempt.assignment)
    if state is None or (state.attempt, state.admission_digest) != (
        admission.attempt,
        admission.record_digest,
    ):
        msg = "Cache lookup requires the exact current journal-bound admission"
        raise StoreIntegrityError(msg)
    if state.cancelled:
        return None
    with capture_admission(
        admission,
        delta_root=committer.delta_root,
        files_root=committer.files_root,
        fs=committer.fs,
        verify_producer=partial(committer._verify_producer, _read=read),
        verify_stored=_leave_to_reuse_or_commit,
    ) as captured:
        return retained_unit_key(
            captured.record.recipe, admission.attempt, captured.record.boundary
        )
