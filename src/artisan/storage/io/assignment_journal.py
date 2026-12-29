"""One controller's durable ordering of cancellation and result selections."""

from __future__ import annotations

import os
import threading
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any

import polars as pl
from fsspec import AbstractFileSystem
from fsspec.implementations.local import LocalFileSystem
from pydantic import ValidationError

from artisan.errors import StoreIntegrityError
from artisan.schemas.execution.admission import AdmissionReference
from artisan.schemas.execution.assignment import (
    AssignmentAttempt,
    AssignmentIdentity,
    DeliveryIdentity,
    SealedDelivery,
)
from artisan.schemas.execution.assignment_decision import (
    AssignmentDecision,
    CancelKind,
)
from artisan.storage.core.assignment_schema import (
    ASSIGNMENT_DECISIONS_PATH,
    ASSIGNMENT_DECISIONS_SCHEMA,
)
from artisan.storage.core.store_format import assert_retained_store
from artisan.storage.io.delta_files import (
    DeltaSnapshot,
    StatStamp,
    _stat_regular_file,
    append_table_files,
    create_table,
    read_append_only_paths,
)
from artisan.storage.io.retained_seal import CapturedRetainedDelivery
from artisan.utils.hashing import canonical_json_bytes, compute_content_digest
from artisan.utils.path import uri_join


@dataclass(frozen=True)
class WinningDelivery:
    """A journal-authorized result; logical commit completion remains separate."""

    receipt: SealedDelivery
    decision_sequence: int


@dataclass(frozen=True)
class ReusedDelivery:
    """A current unit's durable selection of a separately accepted source."""

    receipt: SealedDelivery
    decision_sequence: int


@dataclass(frozen=True)
class AssignmentState:
    """Latest admitted attempt and its irreversible winner or reused source."""

    attempt: AssignmentAttempt
    admission_digest: str
    sequence: int
    cancelled: bool = False
    winner: WinningDelivery | None = None
    reuse: ReusedDelivery | None = None
    cancel_reason: str | None = None
    cancel_kind: CancelKind | None = None
    failed_delivery: DeliveryIdentity | None = None


@dataclass(frozen=True)
class _IncrementalJournalResult:
    """Verified journal subset and touched keys from one incremental or cold sync."""

    states: Mapping[AssignmentIdentity, AssignmentState | None]
    winners: Mapping[SealedDelivery, WinningDelivery]
    touched_assignment_ids: frozenset[str]
    touched_delivery_ids: frozenset[str]
    full_rebuild: bool


@dataclass
class _VerifiedJournalState:
    """In-memory append-only watermark for local ASSIGNMENT_DECISIONS tables."""

    path: str
    table_id: str
    v0_stat: StatStamp
    verified_version: int
    version_log_stat: StatStamp
    last_checkpoint_stat: StatStamp | None
    checkpoint_stats: tuple[tuple[str, StatStamp], ...]
    active_paths: set[str]
    raw_rows_by_assignment: dict[str, list[dict[str, Any]]]
    raw_rows_by_delivery: dict[str, list[dict[str, Any]]]
    raw_rows_by_failed_delivery: dict[str, list[dict[str, Any]]]
    cached_states: dict[str, tuple[AssignmentIdentity, AssignmentState | None]]
    deliveries_by_id: dict[str, set[SealedDelivery]]
    failed_deliveries_by_id: dict[str, set[DeliveryIdentity]]
    step_run_ids: set[str]


class AssignmentJournal:
    """Serialize one process's decisions for one store.

    Provider workers never write this journal. Only the process that holds the
    store's writer lock does, and its controllers pass the same ``lock``.
    Construction is read-only; candidate store initialization calls
    ``initialize`` explicitly.
    """

    def __init__(
        self,
        delta_root: str,
        *,
        fs: AbstractFileSystem,
        storage_options: dict[str, str] | None = None,
        lock: threading.RLock | None = None,
    ) -> None:
        assert_retained_store(delta_root, fs)
        self._path = uri_join(delta_root, ASSIGNMENT_DECISIONS_PATH)
        self._fs = fs
        self._storage_options = storage_options or {}
        self._lock = threading.RLock() if lock is None else lock
        self._verified_journal: _VerifiedJournalState | None = None

    def _is_local_watermark(self) -> bool:
        return (
            os.name == "posix"
            and isinstance(self._fs, LocalFileSystem)
            and not self._storage_options
        )

    def _sync_or_snapshot_states(
        self, assignments: Sequence[AssignmentIdentity]
    ) -> tuple[
        _VerifiedJournalState | None,
        DeltaSnapshot,
        dict[AssignmentIdentity, AssignmentState | None],
    ]:
        """Read units with the table version that a decision on them appends to."""
        if self._is_local_watermark():
            journal_state, _, _, _ = self._sync_incremental_journal()
            if journal_state is not None:
                return (
                    journal_state,
                    self._snapshot(version=journal_state.verified_version),
                    {
                        assignment: _fold_assignment_state(journal_state, assignment)
                        for assignment in assignments
                    },
                )
        snapshot = self._snapshot()
        return None, snapshot, _read_states(snapshot, assignments)

    def _sync_or_snapshot_state(
        self, assignment: AssignmentIdentity
    ) -> tuple[_VerifiedJournalState | None, DeltaSnapshot, AssignmentState | None]:
        journal_state, snapshot, states = self._sync_or_snapshot_states((assignment,))
        return journal_state, snapshot, states[assignment]

    def initialize(self) -> None:
        """Create the private journal schema without activating legacy stores."""
        with self._lock:
            create_table(
                self._path,
                ASSIGNMENT_DECISIONS_SCHEMA,
                fs=self._fs,
                storage_options=self._storage_options,
            )
            self._snapshot()

    def state(
        self, assignment: AssignmentIdentity, *, use_watermark: bool = True
    ) -> AssignmentState | None:
        """Read and validate one unit's complete durable decision history."""
        with self._lock:
            if use_watermark and self._is_local_watermark():
                journal_state, _, _, _ = self._sync_incremental_journal()
                if journal_state is not None:
                    return _fold_assignment_state(journal_state, assignment)
            return _read_state(self._snapshot(), assignment)

    def states(
        self,
        assignments: Sequence[AssignmentIdentity],
        *,
        use_watermark: bool = False,
    ) -> Mapping[AssignmentIdentity, AssignmentState | None]:
        """Read queried histories from a fresh locked snapshot or incremental watermark."""
        with self._lock:
            if use_watermark and self._is_local_watermark():
                journal_state, _, _, _ = self._sync_incremental_journal()
                if journal_state is not None:
                    owners = {
                        assignment.assignment_id: assignment
                        for assignment in assignments
                    }
                    if len(owners) != len(set(assignments)):
                        msg = "Distinct assignment identities have the same journal key"
                        raise StoreIntegrityError(msg)
                    return MappingProxyType(
                        {
                            assignment: _fold_assignment_state(
                                journal_state, assignment
                            )
                            for assignment in assignments
                        }
                    )
            return MappingProxyType(_read_states(self._snapshot(), assignments))

    def all_states(self) -> tuple[AssignmentState, ...]:
        """Validate every recorded history for explicit offline store inspection."""
        with self._lock:
            snapshot = self._snapshot()
            assignments = {
                _row_decision(row).attempt.assignment
                for frame in snapshot.iter_frames()
                for row in frame.iter_rows(named=True)
            }
            selected = _read_states(snapshot, tuple(assignments))
            return tuple(
                state
                for assignment in sorted(
                    assignments, key=lambda item: item.assignment_id
                )
                if (state := selected[assignment]) is not None
            )

    def has_step_decisions(self, step_run_id: str) -> bool:
        """Return whether the journal holds any decision for ``step_run_id``."""
        with self._lock:
            if self._is_local_watermark():
                journal_state, _, _, _ = self._sync_incremental_journal()
                if journal_state is not None:
                    return step_run_id in journal_state.step_run_ids
            snapshot = self._snapshot()
            for _, _, frame in snapshot.iter_located():
                if not frame.filter(pl.col("step_run_id") == step_run_id).is_empty():
                    return True
            return False

    def admit(
        self, attempt: AssignmentAttempt, *, admission_digest: str
    ) -> AssignmentState:
        """Admit frozen work or supersede an unselected generation idempotently."""
        return self.admit_many(
            (AdmissionReference(attempt=attempt, record_digest=admission_digest),)
        )[0]

    def admit_many(
        self, admissions: Sequence[AdmissionReference]
    ) -> tuple[AssignmentState, ...]:
        """Admit ordered units in one durable write, so either all or none are admitted."""
        admissions = tuple(
            AdmissionReference.model_validate(admission) for admission in admissions
        )
        with self._lock:
            _, snapshot, states = self._sync_or_snapshot_states(
                [admission.attempt.assignment for admission in admissions]
            )
            events = []
            for admission in admissions:
                attempt = admission.attempt
                state = states[attempt.assignment]
                if state is not None and state.attempt == attempt:
                    if state.admission_digest != admission.record_digest:
                        msg = "Admitted input record changed for the same assignment attempt"
                        raise StoreIntegrityError(msg)
                    continue
                event = AssignmentDecision(
                    sequence=0 if state is None else state.sequence + 1,
                    action="admit",
                    attempt=attempt,
                    admission_digest=admission.record_digest,
                )
                states[attempt.assignment] = _apply_decision(state, event)
                events.append(event)
            if events:
                self._write(snapshot, events)
            return tuple(
                _require_attempt(
                    states[admission.attempt.assignment], admission.attempt
                )
                for admission in admissions
            )

    def cancel(
        self,
        attempt: AssignmentAttempt,
        *,
        reason: str,
        kind: CancelKind,
        failed_delivery: DeliveryIdentity | None = None,
    ) -> AssignmentState:
        """Fence late results without revoking an existing winner or reused source."""
        validated = AssignmentAttempt.model_validate(attempt)
        failed = (
            None
            if failed_delivery is None
            else {validated: DeliveryIdentity.model_validate(failed_delivery)}
        )
        return self.cancel_many(
            (validated,),
            reason=reason,
            kind=kind,
            failed_deliveries=failed,
        )[0]

    def cancel_many(
        self,
        attempts: Sequence[AssignmentAttempt],
        *,
        reason: str,
        kind: CancelKind,
        failed_deliveries: Mapping[AssignmentAttempt, DeliveryIdentity] | None = None,
    ) -> tuple[AssignmentState, ...]:
        """Fence late results of several units in one durable write."""
        attempts = tuple(
            AssignmentAttempt.model_validate(attempt) for attempt in attempts
        )
        failed_map = (
            {
                AssignmentAttempt.model_validate(key): DeliveryIdentity.model_validate(
                    value
                )
                for key, value in failed_deliveries.items()
            }
            if failed_deliveries
            else {}
        )
        with self._lock:
            journal_state, snapshot, states = self._sync_or_snapshot_states(
                [attempt.assignment for attempt in attempts]
            )
            if failed_map:
                expected_failed: dict[str, DeliveryIdentity] = {}
                seen_attempts: dict[str, AssignmentAttempt] = {}
                for attempt, delivery in failed_map.items():
                    prior_attempt = seen_attempts.setdefault(
                        delivery.delivery_id, attempt
                    )
                    previous = expected_failed.setdefault(
                        delivery.delivery_id, delivery
                    )
                    if prior_attempt != attempt or previous != delivery:
                        msg = (
                            "Failed delivery identity is already recorded for "
                            "another assignment"
                        )
                        raise StoreIntegrityError(msg)
                if journal_state is not None:
                    for delivery_id, expected_delivery in expected_failed.items():
                        if _deliveries_for_id(journal_state, delivery_id):
                            msg = (
                                "Failed delivery identity is already claimed as "
                                "a winner"
                            )
                            raise StoreIntegrityError(msg)
                        if any(
                            item != expected_delivery
                            for item in _failed_deliveries_for_id(
                                journal_state, delivery_id
                            )
                        ):
                            msg = (
                                "Failed delivery identity is already recorded for "
                                "another assignment"
                            )
                            raise StoreIntegrityError(msg)
                else:
                    _require_failed_deliveries_unclaimed(snapshot, expected_failed)
            events = []
            fenced = []
            for attempt in attempts:
                state = _require_attempt(states[attempt.assignment], attempt)
                if not state.cancelled:
                    event = AssignmentDecision(
                        sequence=state.sequence + 1,
                        action="cancel",
                        attempt=attempt,
                        admission_digest=state.admission_digest,
                        cancel_reason=reason,
                        cancel_kind=kind,
                        failed_delivery=failed_map.get(attempt),
                    )
                    state = _apply_decision(state, event)
                    states[attempt.assignment] = state
                    events.append(event)
                fenced.append(state)
            if events:
                self._write(snapshot, events)
            return tuple(fenced)

    def claim(
        self, receipt: SealedDelivery, captured: CapturedRetainedDelivery
    ) -> WinningDelivery:
        """Claim only independently captured, complete evidence of the active unit.

        Capture must already have validated the controller's admitted recipe and
        boundary artifacts. Recovery instead requires the prior durable claim
        through ``require_winner``; discovering an orphan seal cannot create one.
        """
        outcome = self.claim_many({receipt: captured})[receipt]
        if isinstance(outcome, StoreIntegrityError):
            raise outcome
        return outcome

    def claim_many(
        self, captures: Mapping[SealedDelivery, CapturedRetainedDelivery]
    ) -> dict[SealedDelivery, WinningDelivery | StoreIntegrityError]:
        """Claim the units of several captured deliveries in one durable write.

        A delivery that may not win is returned with its error. It does not keep the
        others from winning.
        """
        outcomes: dict[SealedDelivery, WinningDelivery | StoreIntegrityError] = {}
        events = []
        with self._lock:
            journal_state, snapshot, states = self._sync_or_snapshot_states(
                [receipt.delivery.attempt.assignment for receipt in captures]
            )
            for receipt, captured in captures.items():
                assignment = receipt.delivery.attempt.assignment
                try:
                    _validate_capture(receipt, captured)
                    state = _require_attempt(
                        states[assignment], receipt.delivery.attempt
                    )
                    if journal_state is not None:
                        _require_delivery_unclaimed(journal_state, receipt)
                    else:
                        _require_unique_delivery(snapshot, receipt)
                    if state.winner is None:
                        event = _claim_decision(state, receipt)
                        state = _apply_decision(state, event)
                        states[assignment] = state
                        events.append(event)
                    assert state.winner is not None
                    outcomes[receipt] = _require_receipt(state.winner, receipt)
                except StoreIntegrityError as error:
                    outcomes[receipt] = error
            if events:
                self._write(snapshot, events)
        return outcomes

    def require_winner(self, receipt: SealedDelivery) -> WinningDelivery:
        """Require exact prior authorization before commit, recovery or cache use."""
        receipt = SealedDelivery.model_validate(receipt)
        return self.require_winners((receipt,))[receipt]

    def require_winners(
        self, receipts: Sequence[SealedDelivery]
    ) -> Mapping[SealedDelivery, WinningDelivery]:
        """Prove queried winners and global delivery uniqueness in two fresh scans."""
        receipts = tuple(SealedDelivery.model_validate(receipt) for receipt in receipts)
        with self._lock:
            snapshot = self._snapshot()
            states = _read_states(
                snapshot,
                tuple(receipt.delivery.attempt.assignment for receipt in receipts),
            )
            winners = {}
            for receipt in receipts:
                state = states[receipt.delivery.attempt.assignment]
                if state is None or state.winner is None:
                    msg = "Retained delivery has no durable controller winner claim"
                    raise StoreIntegrityError(msg)
                winners[receipt] = _require_receipt(state.winner, receipt)
            _require_unique_deliveries(snapshot, receipts)
            return MappingProxyType(winners)

    def _verify_incremental(
        self,
        assignments: Sequence[AssignmentIdentity],
        receipts: Sequence[SealedDelivery],
        *,
        resolve_touched: Callable[
            [frozenset[str], frozenset[str], bool],
            tuple[Sequence[AssignmentIdentity], Sequence[SealedDelivery]],
        ]
        | None = None,
        use_watermark: bool = True,
    ) -> _IncrementalJournalResult:
        """Verify queried unit histories and delivery uniqueness incrementally."""
        with self._lock:
            if not (use_watermark and self._is_local_watermark()):
                if resolve_touched is not None:
                    extra_a, extra_r = resolve_touched(frozenset(), frozenset(), True)
                    assignments = (*assignments, *extra_a)
                    receipts = (*receipts, *extra_r)
                return self._verify_cold_batch(assignments, receipts)

            journal_state, touched_aids, touched_dids, full_rebuild = (
                self._sync_incremental_journal()
            )
            if journal_state is None:
                if resolve_touched is not None:
                    extra_a, extra_r = resolve_touched(frozenset(), frozenset(), True)
                    assignments = (*assignments, *extra_a)
                    receipts = (*receipts, *extra_r)
                return self._verify_cold_batch(assignments, receipts)

            if resolve_touched is not None and (
                full_rebuild or touched_aids or touched_dids
            ):
                extra_a, extra_r = resolve_touched(
                    touched_aids, touched_dids, full_rebuild
                )
                if extra_a:
                    assignments = (*assignments, *extra_a)
                if extra_r:
                    receipts = (*receipts, *extra_r)

            all_assignments = tuple(
                dict.fromkeys(
                    (
                        *assignments,
                        *(receipt.delivery.attempt.assignment for receipt in receipts),
                    )
                )
            )
            owners = {item.assignment_id: item for item in all_assignments}
            if len(owners) != len(all_assignments):
                msg = "Distinct assignment identities have the same journal key"
                raise StoreIntegrityError(msg)
            states = {
                item: _fold_assignment_state(journal_state, item)
                for item in all_assignments
            }
            expected_deliveries: dict[str, SealedDelivery] = {}
            winners: dict[SealedDelivery, WinningDelivery] = {}
            for receipt in dict.fromkeys(receipts):
                did = receipt.delivery.delivery_id
                previous = expected_deliveries.setdefault(did, receipt)
                if previous != receipt:
                    msg = "Delivery identity is already claimed by another assignment"
                    raise StoreIntegrityError(msg)
                state = states[receipt.delivery.attempt.assignment]
                if state is None or state.winner is None:
                    msg = "Retained delivery has no durable controller winner claim"
                    raise StoreIntegrityError(msg)
                winners[receipt] = _require_receipt(state.winner, receipt)
                _require_delivery_matches(journal_state, receipt)
            return _IncrementalJournalResult(
                states=MappingProxyType(states),
                winners=MappingProxyType(winners),
                touched_assignment_ids=touched_aids,
                touched_delivery_ids=touched_dids,
                full_rebuild=full_rebuild,
            )

    def _verify_cold_batch(
        self,
        assignments: Sequence[AssignmentIdentity],
        receipts: Sequence[SealedDelivery],
    ) -> _IncrementalJournalResult:
        snapshot = self._snapshot()
        all_assignments = tuple(
            dict.fromkeys(
                (
                    *assignments,
                    *(receipt.delivery.attempt.assignment for receipt in receipts),
                )
            )
        )
        states = _read_states(snapshot, all_assignments)
        winners: dict[SealedDelivery, WinningDelivery] = {}
        for receipt in dict.fromkeys(receipts):
            state = states[receipt.delivery.attempt.assignment]
            if state is None or state.winner is None:
                msg = "Retained delivery has no durable controller winner claim"
                raise StoreIntegrityError(msg)
            winners[receipt] = _require_receipt(state.winner, receipt)
        _require_unique_deliveries(snapshot, receipts)
        return _IncrementalJournalResult(
            states=MappingProxyType(states),
            winners=MappingProxyType(winners),
            touched_assignment_ids=frozenset(),
            touched_delivery_ids=frozenset(),
            full_rebuild=True,
        )

    def _sync_incremental_journal(
        self,
    ) -> tuple[_VerifiedJournalState | None, frozenset[str], frozenset[str], bool]:
        snapshot = self._snapshot(allow_log_advance=True)
        anchors = snapshot._local_anchors
        if anchors is None:
            self._verified_journal = None
            return None, frozenset(), frozenset(), True

        cached = self._verified_journal
        if cached is not None and (
            cached.path == self._path
            and snapshot.table_id == cached.table_id
            and snapshot.version >= cached.verified_version
            and anchors.v0_stat == cached.v0_stat
            and anchors.last_checkpoint_stat == cached.last_checkpoint_stat
            and anchors.checkpoint_stats == cached.checkpoint_stats
            and _stat_regular_file(
                os.path.join(
                    anchors.table_real,
                    "_delta_log",
                    f"{cached.verified_version:020d}.json",
                )
            )
            == cached.version_log_stat
        ):
            snapshot_paths = {item.path for item in snapshot.files}
            if snapshot.version == cached.verified_version:
                if snapshot_paths == cached.active_paths:
                    return cached, frozenset(), frozenset(), False
            else:
                added_paths = read_append_only_paths(
                    anchors.table_real,
                    cached.verified_version + 1,
                    snapshot.version,
                    existing_paths=cached.active_paths,
                )
                if (
                    added_paths is not None
                    and (cached.active_paths | set(added_paths)) == snapshot_paths
                ):
                    new_rows: list[dict[str, Any]] = []
                    for _, _, frame in snapshot.iter_files(added_paths):
                        new_rows.extend(frame.iter_rows(named=True))
                    touched_aids: set[str] = set()
                    touched_dids: set[str] = set()
                    for row in new_rows:
                        aid = row.get("assignment_id")
                        if isinstance(aid, str):
                            cached.raw_rows_by_assignment.setdefault(aid, []).append(
                                row
                            )
                            cached.cached_states.pop(aid, None)
                            touched_aids.add(aid)
                        did = row.get("delivery_id")
                        if isinstance(did, str):
                            cached.raw_rows_by_delivery.setdefault(did, []).append(row)
                            cached.deliveries_by_id.pop(did, None)
                            touched_dids.add(did)
                        fdid = row.get("failed_delivery_id")
                        if isinstance(fdid, str):
                            cached.raw_rows_by_failed_delivery.setdefault(
                                fdid, []
                            ).append(row)
                            cached.failed_deliveries_by_id.pop(fdid, None)
                            touched_dids.add(fdid)
                        step_id = row.get("step_run_id")
                        if isinstance(step_id, str):
                            cached.step_run_ids.add(step_id)
                    cached.verified_version = snapshot.version
                    cached.version_log_stat = anchors.version_log_stat
                    cached.active_paths = snapshot_paths
                    return (
                        cached,
                        frozenset(touched_aids),
                        frozenset(touched_dids),
                        False,
                    )

        self._verified_journal = None
        raw_rows_by_assignment: dict[str, list[dict[str, Any]]] = {}
        raw_rows_by_delivery: dict[str, list[dict[str, Any]]] = {}
        raw_rows_by_failed_delivery: dict[str, list[dict[str, Any]]] = {}
        step_run_ids: set[str] = set()
        for _, _, frame in snapshot.iter_located():
            for row in frame.iter_rows(named=True):
                aid = row.get("assignment_id")
                if isinstance(aid, str):
                    raw_rows_by_assignment.setdefault(aid, []).append(row)
                did = row.get("delivery_id")
                if isinstance(did, str):
                    raw_rows_by_delivery.setdefault(did, []).append(row)
                fdid = row.get("failed_delivery_id")
                if isinstance(fdid, str):
                    raw_rows_by_failed_delivery.setdefault(fdid, []).append(row)
                step_id = row.get("step_run_id")
                if isinstance(step_id, str):
                    step_run_ids.add(step_id)
        rebuilt = _VerifiedJournalState(
            path=self._path,
            table_id=snapshot.table_id,
            v0_stat=anchors.v0_stat,
            verified_version=snapshot.version,
            version_log_stat=anchors.version_log_stat,
            last_checkpoint_stat=anchors.last_checkpoint_stat,
            checkpoint_stats=anchors.checkpoint_stats,
            active_paths={item.path for item in snapshot.files},
            raw_rows_by_assignment=raw_rows_by_assignment,
            raw_rows_by_delivery=raw_rows_by_delivery,
            raw_rows_by_failed_delivery=raw_rows_by_failed_delivery,
            cached_states={},
            deliveries_by_id={},
            failed_deliveries_by_id={},
            step_run_ids=step_run_ids,
        )
        self._verified_journal = rebuilt
        return rebuilt, frozenset(), frozenset(), True

    def reuse(
        self,
        admission: AdmissionReference,
        receipt: SealedDelivery,
        *,
        verify_source: Callable[[AdmissionReference, SealedDelivery], None],
    ) -> ReusedDelivery:
        """Serialize an exactly verified cache selection against cancellation.

        The verifier must prove the proposed source's complete result and matching
        scientific identity for this admission. The journal then rechecks current
        ownership and the source winner under the same lock used by cancellation.
        """
        admission = AdmissionReference.model_validate(admission)
        receipt = SealedDelivery.model_validate(receipt)
        verify_source(admission, receipt)
        with self._lock:
            journal_state, snapshot, raw = self._sync_or_snapshot_state(
                admission.attempt.assignment
            )
            state = _require_admission(raw, admission)
            if journal_state is not None:
                source = _fold_assignment_state(
                    journal_state, receipt.delivery.attempt.assignment
                )
                if source is None or source.winner is None:
                    msg = "Reuse source has no durable controller winner claim"
                    raise StoreIntegrityError(msg)
                _require_delivery_unclaimed(journal_state, receipt)
            else:
                source = _read_state(snapshot, receipt.delivery.attempt.assignment)
                if source is None or source.winner is None:
                    msg = "Reuse source has no durable controller winner claim"
                    raise StoreIntegrityError(msg)
                _require_unique_delivery(snapshot, receipt)
            _require_receipt(source.winner, receipt)
            if state.reuse is not None:
                return _require_reuse_receipt(state.reuse, receipt)
            result = self._append(
                snapshot,
                state,
                AssignmentDecision(
                    sequence=state.sequence + 1,
                    action="reuse",
                    attempt=admission.attempt,
                    admission_digest=admission.record_digest,
                    cache_source=receipt,
                ),
            )
            assert result.reuse is not None
            return result.reuse

    def require_reuse(
        self, admission: AdmissionReference, receipt: SealedDelivery
    ) -> ReusedDelivery:
        """Require the exact durable current-unit selection, including after cancel.

        Visibility also requires independently rechecking the selected source's
        completed result. This method proves the decision, not its table effects.
        """
        admission = AdmissionReference.model_validate(admission)
        receipt = SealedDelivery.model_validate(receipt)
        with self._lock:
            state = _require_admission(
                _read_state(self._snapshot(), admission.attempt.assignment), admission
            )
            if state.reuse is None:
                msg = "Assignment has no durable cache reuse decision"
                raise StoreIntegrityError(msg)
            self.require_winner(receipt)
            return _require_reuse_receipt(state.reuse, receipt)

    def _snapshot(
        self, *, version: int | None = None, allow_log_advance: bool = False
    ) -> DeltaSnapshot:
        return DeltaSnapshot(
            self._path,
            ASSIGNMENT_DECISIONS_SCHEMA,
            fs=self._fs,
            storage_options=self._storage_options,
            version=version,
            allow_log_advance=allow_log_advance,
        )

    def _append(
        self,
        snapshot: DeltaSnapshot,
        state: AssignmentState | None,
        event: AssignmentDecision,
    ) -> AssignmentState:
        result = _apply_decision(state, event)
        self._write(snapshot, (event,))
        return result

    @staticmethod
    def _write(snapshot: DeltaSnapshot, events: Sequence[AssignmentDecision]) -> None:
        append_table_files(
            snapshot,
            [
                pl.DataFrame(
                    [_decision_row(event) for event in events],
                    schema=ASSIGNMENT_DECISIONS_SCHEMA,
                )
            ],
            step_number=0,
            statistics_columns=["assignment_id", "sequence"],
        )


def _read_state(
    snapshot: DeltaSnapshot, assignment: AssignmentIdentity
) -> AssignmentState | None:
    return _read_states(snapshot, (assignment,))[assignment]


def _read_states(
    snapshot: DeltaSnapshot, assignments: Sequence[AssignmentIdentity]
) -> dict[AssignmentIdentity, AssignmentState | None]:
    owners = {assignment.assignment_id: assignment for assignment in assignments}
    if len(owners) != len(set(assignments)):
        msg = "Distinct assignment identities have the same journal key"
        raise StoreIntegrityError(msg)
    if not owners:
        return {}
    events: dict[AssignmentIdentity, list[AssignmentDecision]] = {
        assignment: [] for assignment in assignments
    }
    keys = list(owners)
    for _, _, frame in snapshot.iter_located():
        selected = frame.filter(pl.col("assignment_id").is_in(keys))
        for row in selected.iter_rows(named=True):
            event = _row_decision(row)
            assignment = owners[row["assignment_id"]]
            if event.attempt.assignment != assignment:
                msg = "Assignment journal key disagrees with its logical unit"
                raise StoreIntegrityError(msg)
            events[assignment].append(event)
    states: dict[AssignmentIdentity, AssignmentState | None] = {}
    for assignment, history in events.items():
        state = None
        for event in sorted(history, key=lambda event: event.sequence):
            state = _apply_decision(state, event)
        states[assignment] = state
    return states


def _claim_decision(
    state: AssignmentState, receipt: SealedDelivery
) -> AssignmentDecision:
    return AssignmentDecision(
        sequence=state.sequence + 1,
        action="claim",
        attempt=receipt.delivery.attempt,
        admission_digest=state.admission_digest,
        winner=receipt,
    )


def _apply_decision(
    state: AssignmentState | None, event: AssignmentDecision
) -> AssignmentState:
    expected_sequence = 0 if state is None else state.sequence + 1
    if event.sequence != expected_sequence:
        msg = "Assignment journal has duplicate or missing decisions"
        raise StoreIntegrityError(msg)
    if event.action == "admit":
        if state is not None:
            _validate_retry(state, event.attempt)
        return AssignmentState(event.attempt, event.admission_digest, event.sequence)
    state = _require_attempt(state, event.attempt)
    if event.admission_digest != state.admission_digest:
        msg = "Assignment decision changed its admitted input record"
        raise StoreIntegrityError(msg)
    if event.action == "cancel" and not state.cancelled:
        return AssignmentState(
            state.attempt,
            state.admission_digest,
            event.sequence,
            True,
            state.winner,
            state.reuse,
            cancel_reason=event.cancel_reason,
            cancel_kind=event.cancel_kind,
            failed_delivery=event.failed_delivery,
        )
    if (
        event.action in {"claim", "reuse"}
        and not state.cancelled
        and state.winner is None
        and state.reuse is None
    ):
        if event.action == "reuse":
            assert event.cache_source is not None
            return AssignmentState(
                state.attempt,
                state.admission_digest,
                event.sequence,
                reuse=ReusedDelivery(event.cache_source, event.sequence),
            )
        assert event.winner is not None
        return AssignmentState(
            state.attempt,
            state.admission_digest,
            event.sequence,
            winner=WinningDelivery(event.winner, event.sequence),
        )
    msg = "Assignment journal contains an ineligible or repeated decision"
    raise StoreIntegrityError(msg)


def _validate_retry(state: AssignmentState, attempt: AssignmentAttempt) -> None:
    if (
        state.winner is not None
        or state.reuse is not None
        or attempt.generation <= state.attempt.generation
        or attempt.attempt < state.attempt.attempt
    ):
        msg = "A claimed, reused or obsolete assignment cannot acquire this attempt"
        raise StoreIntegrityError(msg)
    counters = {"attempt", "generation"}
    if attempt.model_dump(exclude=counters) != state.attempt.model_dump(
        exclude=counters
    ):
        msg = "Retry changed the frozen assignment identity"
        raise StoreIntegrityError(msg)


def _require_attempt(
    state: AssignmentState | None, attempt: AssignmentAttempt
) -> AssignmentState:
    if state is None or state.attempt != attempt:
        msg = "Assignment is unadmitted, obsolete or has mismatched frozen identity"
        raise StoreIntegrityError(msg)
    return state


def _require_admission(
    state: AssignmentState | None, admission: AdmissionReference
) -> AssignmentState:
    current = _require_attempt(state, admission.attempt)
    if current.admission_digest != admission.record_digest:
        msg = "Cache reuse changed the journal-bound admitted input record"
        raise StoreIntegrityError(msg)
    return current


def _require_reuse_receipt(
    reused: ReusedDelivery, receipt: SealedDelivery
) -> ReusedDelivery:
    if reused.receipt != receipt:
        msg = "Another source already owns this logical unit's reuse decision"
        raise StoreIntegrityError(msg)
    return reused


def _require_receipt(
    winner: WinningDelivery, receipt: SealedDelivery
) -> WinningDelivery:
    if winner.receipt != receipt:
        msg = "Another delivery already owns this logical unit"
        raise StoreIntegrityError(msg)
    return winner


def _require_unique_delivery(snapshot: DeltaSnapshot, receipt: SealedDelivery) -> None:
    _require_unique_deliveries(snapshot, (receipt,))


def _require_unique_deliveries(
    snapshot: DeltaSnapshot, receipts: Sequence[SealedDelivery]
) -> None:
    expected: dict[str, SealedDelivery] = {}
    for receipt in receipts:
        previous = expected.setdefault(receipt.delivery.delivery_id, receipt)
        if previous != receipt:
            msg = "Delivery identity is already claimed by another assignment"
            raise StoreIntegrityError(msg)
    if not expected:
        return
    identifiers = list(expected)
    for _, _, frame in snapshot.iter_located():
        selected = frame.filter(
            pl.col("delivery_id").is_in(identifiers)
            | pl.col("failed_delivery_id").is_in(identifiers)
        )
        for row in selected.iter_rows(named=True):
            decision = _row_decision(row)
            if (
                row["delivery_id"] in expected
                and decision.winner != expected[row["delivery_id"]]
            ):
                msg = "Delivery identity is already claimed by another assignment"
                raise StoreIntegrityError(msg)
            if row["failed_delivery_id"] in expected:
                msg = "Delivery identity is already recorded as a failed delivery"
                raise StoreIntegrityError(msg)


def _require_failed_deliveries_unclaimed(
    snapshot: DeltaSnapshot, expected: Mapping[str, DeliveryIdentity]
) -> None:
    if not expected:
        return
    identifiers = list(expected)
    for _, _, frame in snapshot.iter_located():
        selected = frame.filter(
            pl.col("delivery_id").is_in(identifiers)
            | pl.col("failed_delivery_id").is_in(identifiers)
        )
        for row in selected.iter_rows(named=True):
            decision = _row_decision(row)
            if row["delivery_id"] in expected:
                msg = "Failed delivery identity is already claimed as a winner"
                raise StoreIntegrityError(msg)
            failed_id = row["failed_delivery_id"]
            if (
                failed_id in expected
                and decision.failed_delivery != expected[failed_id]
            ):
                msg = (
                    "Failed delivery identity is already recorded for another "
                    "assignment"
                )
                raise StoreIntegrityError(msg)


def _fold_assignment_state(
    journal_state: _VerifiedJournalState, assignment: AssignmentIdentity
) -> AssignmentState | None:
    aid = assignment.assignment_id
    cached = journal_state.cached_states.get(aid)
    if cached is not None:
        cached_assignment, folded = cached
        if cached_assignment != assignment:
            msg = "Assignment journal key disagrees with its logical unit"
            raise StoreIntegrityError(msg)
        return folded
    rows = journal_state.raw_rows_by_assignment.get(aid, ())
    events = []
    for row in rows:
        event = _row_decision(row)
        if event.attempt.assignment != assignment:
            msg = "Assignment journal key disagrees with its logical unit"
            raise StoreIntegrityError(msg)
        events.append(event)
    folded_state: AssignmentState | None = None
    for event in sorted(events, key=lambda item: item.sequence):
        folded_state = _apply_decision(folded_state, event)
    journal_state.cached_states[aid] = (assignment, folded_state)
    return folded_state


def _deliveries_for_id(
    journal_state: _VerifiedJournalState, delivery_id: str
) -> set[SealedDelivery]:
    claimed = journal_state.deliveries_by_id.get(delivery_id)
    if claimed is None:
        parsed: set[SealedDelivery] = set()
        for row in journal_state.raw_rows_by_delivery.get(delivery_id, ()):
            winner = _row_decision(row).winner
            if winner is not None:
                parsed.add(winner)
        claimed = parsed
        journal_state.deliveries_by_id[delivery_id] = claimed
    return claimed


def _failed_deliveries_for_id(
    journal_state: _VerifiedJournalState, delivery_id: str
) -> set[DeliveryIdentity]:
    failed = journal_state.failed_deliveries_by_id.get(delivery_id)
    if failed is None:
        parsed: set[DeliveryIdentity] = set()
        for row in journal_state.raw_rows_by_failed_delivery.get(delivery_id, ()):
            delivery = _row_decision(row).failed_delivery
            if delivery is not None:
                parsed.add(delivery)
        failed = parsed
        journal_state.failed_deliveries_by_id[delivery_id] = failed
    return failed


def _require_delivery_unclaimed(
    journal_state: _VerifiedJournalState, receipt: SealedDelivery
) -> None:
    claimed = _deliveries_for_id(journal_state, receipt.delivery.delivery_id)
    if any(item != receipt for item in claimed):
        msg = "Delivery identity is already claimed by another assignment"
        raise StoreIntegrityError(msg)
    if _failed_deliveries_for_id(journal_state, receipt.delivery.delivery_id):
        msg = "Delivery identity is already recorded as a failed delivery"
        raise StoreIntegrityError(msg)


def _require_delivery_matches(
    journal_state: _VerifiedJournalState, receipt: SealedDelivery
) -> None:
    claimed = _deliveries_for_id(journal_state, receipt.delivery.delivery_id)
    if claimed != {receipt}:
        msg = "Delivery identity is already claimed by another assignment"
        raise StoreIntegrityError(msg)
    if _failed_deliveries_for_id(journal_state, receipt.delivery.delivery_id):
        msg = "Delivery identity is already recorded as a failed delivery"
        raise StoreIntegrityError(msg)


def _validate_capture(
    receipt: SealedDelivery, captured: CapturedRetainedDelivery
) -> None:
    observed = compute_content_digest(
        canonical_json_bytes(captured.manifest.model_dump(mode="json"))
    )
    if (
        captured.receipt != receipt
        or captured.manifest.completion.delivery != receipt.delivery
        or observed != receipt.seal_digest
        or captured.projection.input_context_digest
        != receipt.delivery.attempt.input_context_digest
    ):
        msg = "Captured evidence does not match the claimed delivery and admission"
        raise StoreIntegrityError(msg)


def _decision_row(event: AssignmentDecision) -> dict[str, Any]:
    attempt = event.attempt
    return {
        "assignment_id": attempt.assignment.assignment_id,
        "sequence": event.sequence,
        "action": event.action,
        "admission_digest": event.admission_digest,
        **attempt.assignment.model_dump(),
        **attempt.model_dump(exclude={"assignment"}),
        "delivery_id": None
        if event.winner is None
        else event.winner.delivery.delivery_id,
        "seal_uri": None if event.winner is None else event.winner.seal_uri,
        "seal_digest": None if event.winner is None else event.winner.seal_digest,
        **_source_row(event.cache_source),
        "cancel_reason": event.cancel_reason,
        "cancel_kind": event.cancel_kind,
        "failed_delivery_id": (
            None if event.failed_delivery is None else event.failed_delivery.delivery_id
        ),
    }


def _source_row(receipt: SealedDelivery | None) -> dict[str, Any]:
    if receipt is None:
        return {
            name: None
            for name in ASSIGNMENT_DECISIONS_SCHEMA
            if name.startswith("source_")
        }
    attempt = receipt.delivery.attempt
    values = {
        **attempt.assignment.model_dump(),
        **attempt.model_dump(exclude={"assignment"}),
        "delivery_id": receipt.delivery.delivery_id,
        "seal_uri": receipt.seal_uri,
        "seal_digest": receipt.seal_digest,
    }
    return {f"source_{name}": value for name, value in values.items()}


def _source_receipt(row: dict[str, Any]) -> SealedDelivery | None:
    values = {
        name.removeprefix("source_"): value
        for name, value in row.items()
        if name.startswith("source_")
    }
    if all(value is None for value in values.values()):
        return None
    attempt = AssignmentAttempt.model_validate(
        {
            "assignment": {
                name: values[name] for name in ("step_run_id", "unit_index")
            },
            **{
                name: values[name]
                for name in AssignmentAttempt.model_fields
                if name != "assignment"
            },
        }
    )
    return SealedDelivery(
        delivery=DeliveryIdentity(attempt=attempt, delivery_id=values["delivery_id"]),
        seal_uri=values["seal_uri"],
        seal_digest=values["seal_digest"],
    )


def _row_decision(row: dict[str, Any]) -> AssignmentDecision:
    try:
        attempt = AssignmentAttempt.model_validate(
            {
                "assignment": {
                    name: row[name] for name in ("step_run_id", "unit_index")
                },
                **{
                    name: row[name]
                    for name in AssignmentAttempt.model_fields
                    if name != "assignment"
                },
            }
        )
        receipt = None
        if any(
            row[name] is not None for name in ("delivery_id", "seal_uri", "seal_digest")
        ):
            receipt = SealedDelivery(
                delivery=DeliveryIdentity(
                    attempt=attempt, delivery_id=row["delivery_id"]
                ),
                seal_uri=row["seal_uri"],
                seal_digest=row["seal_digest"],
            )
        failed_delivery = (
            None
            if row["failed_delivery_id"] is None
            else DeliveryIdentity(
                attempt=attempt, delivery_id=row["failed_delivery_id"]
            )
        )
        if row["assignment_id"] != attempt.assignment.assignment_id:
            msg = "Assignment journal key disagrees with its logical unit"
            raise StoreIntegrityError(msg)
        return AssignmentDecision(
            sequence=row["sequence"],
            action=row["action"],
            attempt=attempt,
            winner=receipt,
            admission_digest=row["admission_digest"],
            cache_source=_source_receipt(row),
            cancel_reason=row["cancel_reason"],
            cancel_kind=row["cancel_kind"],
            failed_delivery=failed_delivery,
        )
    except ValidationError as exc:
        msg = "Assignment journal contains a malformed controller decision"
        raise StoreIntegrityError(msg) from exc
