"""Unit cache lookup over the same accepted-result evidence."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from functools import partial

from artisan.errors import StoreIntegrityError
from artisan.schemas.execution.admission import AdmissionReference
from artisan.schemas.execution.assignment import SealedDelivery
from artisan.schemas.execution.step_admission import StepAdmission
from artisan.storage.cache.retained_identity import (
    cache_eligible,
    retained_cache_key,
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


def admitted_cache_keys(
    admission: StepAdmission,
    *,
    reader: RetainedReader,
    check_cancelled: Callable[[], None],
) -> tuple[str | None, ...]:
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
    keys: Sequence[str | None],
    *,
    reader: RetainedReader,
    check_cancelled: Callable[[], None],
) -> tuple[RetainedCacheHit, ...]:
    """Return a verified hit, in unit order, for every unit that has one.

    Sources may come from different historical steps, including successful units
    of a partially successful step. The controller must durably record each
    selection before making it visible. ``check_cancelled`` may raise to stop
    between candidates.
    """
    wanted = {key for key in keys if key is not None}
    if not wanted:
        return ()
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
            key = retained_cache_key(
                metadata.recipe, metadata.attempt, metadata.boundary
            )
            if key in wanted and key not in sources:
                with reader._capture_inputs(candidate.receipt, snapshot):
                    sources[key] = candidate.receipt
    return tuple(
        RetainedCacheHit(admission, key, sources[key])
        for admission, key in zip(admissions, keys, strict=True)
        if key in sources
    )


def _admitted_key(
    admission: AdmissionReference, reader: RetainedReader, read: RetainedReadSnapshot
) -> str | None:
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
    ) as captured:
        return retained_cache_key(
            captured.record.recipe, admission.attempt, captured.record.boundary
        )
