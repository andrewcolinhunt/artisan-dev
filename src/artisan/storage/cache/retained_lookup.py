"""Unit cache lookup over the same accepted-result evidence."""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass

import polars as pl

from artisan.errors import StoreIntegrityError
from artisan.schemas.execution.admission import AdmissionReference
from artisan.schemas.execution.assignment import SealedDelivery
from artisan.storage.core.retained_reader import RetainedReader
from artisan.storage.io.accepted_unit import ResultSelection
from artisan.storage.io.assignment_journal import AssignmentJournal
from artisan.storage.io.retained_plan import RetainedCommitPlan


@dataclass(frozen=True)
class RetainedCacheHit:
    """Verified source for current admitted work; this does not publish reuse."""

    admission: AdmissionReference
    receipt: SealedDelivery

    @property
    def selection(self) -> ResultSelection:
        return ResultSelection(self.admission.attempt.assignment, self.receipt)


@dataclass(frozen=True)
class UnitLookup:
    """Verified hits in unit order, and how many units cannot use their match.

    A result that depends on more of the store than its inputs is not reused.
    """

    hits: tuple[RetainedCacheHit, ...] = ()
    searched_store: int = 0


def admitted_match_keys(
    admissions: Sequence[AdmissionReference], journal: AssignmentJournal
) -> tuple[str | None, ...]:
    """Return each unit's stored match key, or None if it cannot reuse a result."""
    states = journal.states(
        tuple(item.attempt.assignment for item in admissions), use_watermark=True
    )
    keys = []
    for item in admissions:
        state = states[item.attempt.assignment]
        if state is None or (state.attempt, state.admission_digest) != (
            item.attempt,
            item.record_digest,
        ):
            msg = "Cache lookup requires the exact current journal-bound admission"
            raise StoreIntegrityError(msg)
        keys.append(None if state.cancelled else item.attempt.match_key)
    return tuple(keys)


def lookup_units(
    admissions: Sequence[AdmissionReference],
    keys: Sequence[str | None],
    *,
    reader: RetainedReader,
    check_cancelled: Callable[[], None],
) -> UnitLookup:
    """Find a verified hit for every unit that has one.

    Sources may come from different historical steps, including successful units
    of a partially successful step. The controller must durably record each
    selection before making it visible, which verifies the inputs and the source
    again. ``check_cancelled`` may raise to stop between candidates.
    """
    wanted = set(keys) - {None}
    if not wanted:
        return UnitLookup()
    sources: dict[str | None, SealedDelivery] = {}
    searched = set()
    with reader.committer._read_snapshot(check_cancelled=check_cancelled) as snapshot:
        completed = snapshot.controls.filter(
            (pl.col("state") == "complete")
            & (pl.col("commit_kind") == "retained_result")
        )
        for owner in sorted(completed["logical_commit_id"]):
            candidate = snapshot.selected_control_plan(owner)
            assert isinstance(candidate, RetainedCommitPlan)
            key = candidate.receipt.delivery.attempt.match_key
            if key not in wanted or key in sources:
                continue
            if candidate.read_beyond_inputs:
                searched.add(key)
                continue
            snapshot.check_cancelled()
            with reader._capture_inputs(candidate.receipt, snapshot):
                sources[key] = candidate.receipt
    return UnitLookup(
        tuple(
            RetainedCacheHit(admission, sources[key])
            for admission, key in zip(admissions, keys, strict=True)
            if key in sources
        ),
        sum(key in searched - sources.keys() for key in keys),
    )
