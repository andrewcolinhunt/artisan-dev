"""Controller acceptance and recovery of one complete retained assignment."""

from __future__ import annotations

import json
import logging
import os
import posixpath
import threading
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import ExitStack, contextmanager, suppress
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, cast

import polars as pl
from deltalake.exceptions import TableNotFoundError
from fsspec import AbstractFileSystem
from fsspec.implementations.local import LocalFileSystem

from artisan.errors import StoreIntegrityError
from artisan.schemas.artifact.external import validate_persistable_uri
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.admission import AdmissionReference, ManagedCarrier
from artisan.schemas.execution.assignment import AssignmentIdentity, SealedDelivery
from artisan.schemas.execution.retained_result import (
    ExternalCarrier,
    RetainedTableFile,
    StagedResultManifest,
)
from artisan.schemas.orchestration.output_reference import StoreIdentity
from artisan.schemas.provenance.projection import (
    AcceptedProducer,
    BoundaryProjection,
    ProjectedOccurrence,
)
from artisan.storage.core.committed_scan import (
    TableKeyIndex,
    verify_snapshot_effect,
)
from artisan.storage.core.store_format import assert_retained_store
from artisan.storage.core.table_schemas import (
    get_physical_schema_for_path,
    is_content_table_path,
)
from artisan.storage.io.admission import (
    CapturedAdmission,
    ProducerVerifier,
    admission_directory,
    capture_admission,
)
from artisan.storage.io.assignment_journal import AssignmentJournal, WinningDelivery
from artisan.storage.io.bounded_evidence import DiskTable
from artisan.storage.io.commit_contract import LogicalEffect
from artisan.storage.io.curator_control import (
    CandidatePlan,
    _CuratorProofMetadata,
    _verify_curator_controls_incremental,
)
from artisan.storage.io.curator_plan import (
    CuratorCommitPlan,
    CuratorPlan,
    curator_plan_path,
)
from artisan.storage.io.curator_reuse_plan import CuratorReusePlan
from artisan.storage.io.delta_files import (
    AbsentTableSnapshot,
    DeltaSnapshot,
    StatStamp,
    _relative_path,
    _stat_regular_file,
    append_table_files,
    create_table,
    read_append_only_paths,
    table_exists,
)
from artisan.storage.io.input_registration_plan import (
    InputRegistrationPlan,
    read_input_registration,
    registration_directory,
)
from artisan.storage.io.logical_control import (
    complete_controls,
    control_for,
    planned_control,
    validate_control_rows,
)
from artisan.storage.io.publication import publish_immutable_file
from artisan.storage.io.retained_effects import (
    capture_retained_plan,
    prepare_retained_plan,
    read_retained_plan,
    retained_plan_directory,
)
from artisan.storage.io.retained_plan import (
    RETAINED_FRAMEWORK_PATHS,
    RetainedCommitPlan,
    retained_table_paths,
)
from artisan.storage.io.retained_read import RetainedControlProof, RetainedReadSnapshot
from artisan.storage.io.retained_seal import (
    CapturedRetainedDelivery,
    capture_retained_delivery,
)
from artisan.storage.io.step_result_plan import (
    StepResultPlan,
    WholeStepReuse,
    step_result_directory,
    verify_step_decisions,
)
from artisan.storage.io.table_effect import apply_group_effect
from artisan.storage.io.terminal_plan import read_terminal_plan
from artisan.storage.io.writer_lock import StoreWriter
from artisan.utils.hashing import compute_content_digest, compute_stream_digest
from artisan.utils.path import uri_join

GROUP_UNITS = 16
GROUP_BYTES = 16 * 1024 * 1024

logger = logging.getLogger(__name__)

_IMMUTABLE_CONTROL_FIELDS = (
    "commit_kind",
    "step_run_id",
    "recovery_batch_id",
    "plan_digest",
    "created_at",
)


@dataclass(frozen=True)
class _ControlFile:
    path: str
    row_ids: frozenset[str]
    rows_by_id: Mapping[str, dict[str, Any]]
    all_terminal: bool
    file_stat: StatStamp


@dataclass(frozen=True)
class _PinnedProjection:
    table_real: str
    table_id: str
    v0_stat: StatStamp
    version_log_stat: StatStamp
    last_checkpoint_stat: StatStamp | None
    checkpoint_stats: tuple[tuple[str, StatStamp], ...]
    active_file_stats: tuple[tuple[str, StatStamp], ...]


@dataclass
class _VerifiedControlState:
    bound_roots: tuple[str, str]
    table_id: str
    v0_stat: StatStamp
    verified_version: int
    version_log_stat: StatStamp
    last_checkpoint_stat: StatStamp | None
    checkpoint_stats: tuple[tuple[str, StatStamp], ...]
    active_files: dict[str, _ControlFile]
    controls_df: pl.DataFrame
    plans: dict[str, CandidatePlan]
    plan_stats: dict[str, tuple[str, StatStamp, str | None]]
    admission_stats: dict[str, tuple[tuple[str, StatStamp], ...]]
    curator_view_graph: dict[str, frozenset[str]]
    projection_versions: dict[tuple[str, int], _PinnedProjection]
    assignment_to_commits: dict[str, set[str]]
    delivery_to_commits: dict[str, set[str]]


@dataclass
class _VerifiedStepsState:
    bound_root: str
    table_id: str
    v0_stat: StatStamp
    verified_version: int
    version_log_stat: StatStamp
    last_checkpoint_stat: StatStamp | None
    checkpoint_stats: tuple[tuple[str, StatStamp], ...]
    active_paths: set[str]
    rows_by_step_id: dict[str, list[pl.DataFrame]]
    rows_by_owner: dict[str, list[pl.DataFrame]]


@dataclass(frozen=True)
class _CheckedDelivery:
    """One delivery that matches its admission and may be recorded as a winner."""

    admission: CapturedAdmission
    captured: CapturedRetainedDelivery
    producers: Sequence[tuple[AcceptedProducer, ProjectedOccurrence]]
    stored: Sequence[BoundaryProjection]


def _never_cancelled() -> None:
    """Let a group commit run to its end."""


def _delivery_bytes(
    receipt: SealedDelivery, delta_root: str, fs: AbstractFileSystem
) -> int:
    """Return the size of a unit's staged files and admitted input tables.

    An unreadable directory counts as empty. Checking the delivery reports why.
    """
    size = 0
    for directory in (
        posixpath.dirname(receipt.seal_uri),
        admission_directory(delta_root, receipt.delivery.attempt),
    ):
        with suppress(OSError):
            size += sum(int(item["size"] or 0) for item in fs.ls(directory, True))
    return size


def acceptance_groups(
    receipts: Iterable[SealedDelivery], *, delta_root: str, fs: AbstractFileSystem
) -> Iterator[tuple[SealedDelivery, ...]]:
    """Split deliveries of one step, in unit order, into groups to commit together.

    The store stays locked and the files are copied to temporary storage while a
    group commits. ``GROUP_UNITS`` and ``GROUP_BYTES`` of staged files and admitted
    inputs bound both. A larger unit is alone.
    """
    group: list[SealedDelivery] = []
    group_bytes = 0
    for receipt in sorted(
        receipts, key=lambda item: item.delivery.attempt.assignment.unit_index
    ):
        size = _delivery_bytes(receipt, delta_root, fs)
        if group and (len(group) == GROUP_UNITS or group_bytes + size > GROUP_BYTES):
            yield tuple(group)
            group, group_bytes = [], 0
        group.append(receipt)
        group_bytes += size
    if group:
        yield tuple(group)


def _require_producer_content(
    selected: ProjectedOccurrence | None, boundary: ProjectedOccurrence
) -> None:
    if selected is None or (selected.artifact_id, selected.artifact_type) != (
        boundary.artifact_id,
        boundary.artifact_type,
    ):
        msg = "Selected producer is absent or disagrees with admitted content"
        raise StoreIntegrityError(msg)


def _identity_root(root: str, fs: AbstractFileSystem) -> str:
    """Resolve local aliases without rewriting remote object-key prefixes."""
    if isinstance(fs, LocalFileSystem):
        return os.path.realpath(cast(str, fs._strip_protocol(root)))
    return root.removesuffix("/")


class RetainedCommitter:
    """Apply durable winners through the same exact effects as ordinary commits.

    The controller supplies its shared journal instance. Constructors are read-only;
    ``initialize`` creates only this private domain's tables. Orphan seals never
    acquire acceptance merely because recovery discovers their files.

    Changing the store requires a ``writer``, which one process at a time can
    have. ``close`` gives it up; a closed committer can still read.
    """

    def __init__(
        self,
        delta_root: str,
        files_root: str,
        journal: AssignmentJournal,
        *,
        fs: AbstractFileSystem,
        storage_options: dict[str, str] | None = None,
        writer: StoreWriter | None = None,
    ) -> None:
        assert_retained_store(delta_root, fs)
        validate_persistable_uri(files_root)
        self.delta_root = delta_root
        self.files_root = files_root
        self.journal = journal
        self.fs = fs
        self.storage_options = storage_options or {}
        self.writer = writer
        self._lock = threading.RLock() if writer is None else writer.commit_lock
        self._store_identity: StoreIdentity | None = None
        self._verified_proof: _VerifiedControlState | None = None
        self._verified_steps: _VerifiedStepsState | None = None
        self._table_indices: dict[str, TableKeyIndex] = {}
        self._sequences: dict[str, dict[str, int]] = {
            TablePath.LOGICAL_COMMITS.value: {},
            TablePath.STEPS.value: {},
        }

    def close(self) -> None:
        """Let another process write to the store, once no write is in progress."""
        if self.writer is not None:
            self.writer.release()

    @property
    def closed(self) -> bool:
        """Whether this committer had write access and gave it up."""
        return self.writer is not None and self.writer.released

    @contextmanager
    def close_on_failure(self) -> Iterator[None]:
        """Give up the store if the work that would own it fails to start."""
        try:
            yield
        except BaseException:
            self.close()
            raise

    @property
    def store_identity(self) -> StoreIdentity:
        """Return the source binding captured from validated lifecycle metadata."""
        with self._lock:
            if self._store_identity is None:
                self._snapshot(TablePath.STEPS.value)
            assert self._store_identity is not None
            return self._store_identity

    def initialize(self) -> None:
        """Create unpartitioned candidate tables, preserving mixed original origins."""
        for table_path in (*RETAINED_FRAMEWORK_PATHS, TablePath.LOGICAL_COMMITS.value):
            self.create_table(table_path)
            self._snapshot(table_path)
        self.create_type_tables()

    def create_type_tables(self) -> None:
        """Create an empty table for every registered artifact type new to the store.

        Raises:
            StoreIntegrityError: If the store already holds artifacts of a type
                whose table is missing.
        """
        with self._lock:
            for definition in ArtifactTypeDef.get_all().values():
                path = uri_join(self.delta_root, definition.table_path)
                if not table_exists(path, fs=self.fs):
                    self._absent_type_snapshot(definition.table_path)
                    self.create_table(definition.table_path)

    def create_table(self, table_path: str) -> None:
        """Create one empty registered table unless it already exists."""
        create_table(
            uri_join(self.delta_root, table_path),
            get_physical_schema_for_path(table_path),
            fs=self.fs,
            storage_options=self.storage_options,
        )

    def accept(
        self, receipt: SealedDelivery, *, preserve_staging: bool = False
    ) -> RetainedCommitPlan:
        """Capture the admitted contract, claim one delivery and complete its effects.

        Filesystem errors during post-completion staging cleanup are logged and can
        be retried with the same receipt.
        """
        (outcome,) = self.accept_group((receipt,), preserve_staging=preserve_staging)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    def accept_group(
        self,
        receipts: Sequence[SealedDelivery],
        *,
        preserve_staging: bool = False,
        check_cancelled: Callable[[], None] | None = None,
    ) -> tuple[RetainedCommitPlan | Exception, ...]:
        """Commit deliveries of one step together, each with its own winner and plan.

        A delivery that fails its checks is left out before any winner is recorded,
        and the others commit. After an interruption, ``recover`` finishes each
        winner separately and in any order.

        Args:
            receipts: Deliveries of distinct units of one step.
            preserve_staging: Whether to keep the sealed files after completion.
            check_cancelled: Called between the parts of the work. It raises to
                release the store, so that a cancellation does not have to wait for
                the whole group. Winners recorded before then stay incomplete until
                this call is repeated or ``recover`` finishes them.

        Returns:
            The plan or the reason for refusal of each delivery, in the given order.
        """
        outcomes: dict[SealedDelivery, RetainedCommitPlan | Exception] = {}
        check_cancelled = check_cancelled or _never_cancelled
        with self._lock:
            with ExitStack() as captures:
                checked: dict[SealedDelivery, _CheckedDelivery] = {}
                for receipt in receipts:
                    check_cancelled()
                    try:
                        found = self._check_delivery(receipt, captures)
                    except Exception as error:
                        outcomes[receipt] = error
                        continue
                    if isinstance(found, _CheckedDelivery):
                        checked[receipt] = found
                    else:
                        outcomes[receipt] = found
                changed = self._changed_producers(checked, check_cancelled)
                outcomes.update(changed)
                for receipt in changed:
                    del checked[receipt]
                check_cancelled()
                outcomes.update(self._commit_checked(checked, check_cancelled))
            if not preserve_staging:
                for outcome in outcomes.values():
                    if isinstance(outcome, RetainedCommitPlan):
                        self._cleanup(outcome)
        return tuple(outcomes[receipt] for receipt in receipts)

    def _check_delivery(
        self,
        receipt: SealedDelivery,
        captures: ExitStack,
    ) -> _CheckedDelivery | RetainedCommitPlan:
        """Check one delivery against its admission, or return its completed plan.

        The producers of its inputs are only collected, for the group to check.
        """
        assignment = receipt.delivery.attempt.assignment
        state = self.journal.state(assignment)
        if state is None or state.attempt != receipt.delivery.attempt:
            msg = "Retained acceptance requires the current admitted assignment"
            raise StoreIntegrityError(msg)
        reference = AdmissionReference(
            attempt=state.attempt, record_digest=state.admission_digest
        )
        plan = read_retained_plan(self.delta_root, assignment, self.fs)
        if plan is not None:
            self._require_plan_owner(plan, receipt, reference)
            controls = self._controls()
            control = control_for(plan, controls)
            if control is not None and control["state"] == "complete":
                self._verify_complete(plan, controls)
                return plan
        producers: list[tuple[AcceptedProducer, ProjectedOccurrence]] = []
        stored: list[BoundaryProjection] = []
        admission = captures.enter_context(
            capture_admission(
                reference,
                delta_root=self.delta_root,
                files_root=self.files_root,
                fs=self.fs,
                verify_producer=lambda *selected: producers.append(selected),
                verify_stored=stored.append,
            )
        )
        captured = captures.enter_context(
            capture_retained_delivery(
                receipt,
                admission.artifacts,
                expected_recipe=admission.record.recipe,
                fs=self.fs,
            )
        )
        return _CheckedDelivery(admission, captured, producers, stored)

    def _changed_producers(
        self,
        checked: Mapping[SealedDelivery, _CheckedDelivery],
        check_cancelled: Callable[[], None],
    ) -> dict[SealedDelivery, Exception]:
        """Return the reason for each delivery whose inputs no longer match."""
        changed: dict[SealedDelivery, Exception] = {}
        with self._read_snapshot(check_cancelled=check_cancelled) as read:
            for receipt, unit in checked.items():
                check_cancelled()
                try:
                    for inputs in unit.stored:
                        read.require_stored(inputs)
                        read.require_stored_content(inputs)
                    for producer, boundary in unit.producers:
                        self._verify_producer(producer, boundary, _read=read)
                except Exception as error:
                    check_cancelled()
                    changed[receipt] = error
        return changed

    def _commit_checked(
        self,
        checked: Mapping[SealedDelivery, _CheckedDelivery],
        check_cancelled: Callable[[], None],
    ) -> dict[SealedDelivery, RetainedCommitPlan | Exception]:
        if not checked:
            return {}
        winners = self.journal.claim_many(
            {receipt: unit.captured for receipt, unit in checked.items()}
        )
        outcomes: dict[SealedDelivery, RetainedCommitPlan | Exception] = {
            receipt: winner
            for receipt, winner in winners.items()
            if isinstance(winner, Exception)
        }
        claimed = [receipt for receipt in checked if receipt not in outcomes]
        for receipt in claimed:
            self._checkpoint("claimed", receipt, None)
        plans = []
        with ExitStack() as evidence:
            tables = []
            for receipt in claimed:
                check_cancelled()
                plan = self._publish_plan(
                    checked[receipt], cast(WinningDelivery, winners[receipt])
                )
                captured = evidence.enter_context(
                    capture_retained_plan(plan, delta_root=self.delta_root, fs=self.fs)
                )
                plans.append(plan)
                tables.append(captured.tables)
            if plans:
                self._apply(plans, tables, check_cancelled)
        outcomes.update(zip(claimed, plans, strict=True))
        return outcomes

    def _publish_plan(
        self, unit: _CheckedDelivery, winner: WinningDelivery
    ) -> RetainedCommitPlan:
        """Publish one winner's plan and the external files that it names."""
        receipt = unit.captured.receipt
        plan = prepare_retained_plan(
            unit.captured,
            unit.admission,
            winner,
            delta_root=self.delta_root,
            files_root=self.files_root,
            fs=self.fs,
        )
        self._require_plan_owner(plan, receipt, unit.admission.reference)
        self._checkpoint("plan", receipt, None)
        for carrier in unit.captured.manifest.carriers:
            managed = ManagedCarrier(
                digest=carrier.digest, size_bytes=carrier.size_bytes
            )
            publish_immutable_file(
                self.fs,
                uri_join(self.files_root, managed.relative_path),
                unit.captured.carriers[carrier.filename],
                source_fs=LocalFileSystem(),
            )
            self._checkpoint("carrier", receipt, carrier.filename)
        self._verify_carriers(plan)
        return plan

    def recover(
        self, assignment: AssignmentIdentity, *, preserve_staging: bool = False
    ) -> RetainedCommitPlan:
        """Resume an already claimed winner, including a claim with no plan yet."""
        state = self.journal.state(assignment)
        if state is None or state.winner is None:
            msg = "Recovery requires a durable winner; orphan seals are diagnostic only"
            raise StoreIntegrityError(msg)
        return self.accept(state.winner.receipt, preserve_staging=preserve_staging)

    def accepted_projection(self, receipt: SealedDelivery) -> BoundaryProjection:
        """Read exact occurrences only after winner and logical completion agree."""
        with self._read_snapshot() as snapshot:
            return snapshot.projection(receipt)

    @contextmanager
    def _read_snapshot(
        self,
        *,
        use_watermark: bool = True,
        check_cancelled: Callable[[], None] | None = None,
    ) -> Iterator[RetainedReadSnapshot]:
        """Keep a fresh proof private to one finite read under the write lock.

        Cancelling a step needs the lock. A read that can take long on behalf of a
        step passes ``check_cancelled``, which raises to release it.
        """
        with self._lock:
            proof = (
                self._control_proof()
                if use_watermark
                else self._control_proof(use_watermark=False)
            )
            yield RetainedReadSnapshot(self, proof, check_cancelled)

    def _verify_producer(
        self,
        producer: AcceptedProducer,
        boundary: ProjectedOccurrence,
        *,
        _read: RetainedReadSnapshot,
    ) -> None:
        _read.require_committer(self)
        _require_producer_content(_read.producer_occurrence(producer), boundary)

    def producer_verifier(
        self,
        producers: Iterable[AcceptedProducer],
        *,
        check_cancelled: Callable[[], None] | None = None,
    ) -> ProducerVerifier:
        """Verify the named producers against one store state for one admission.

        The returned check matches inputs to those exact occurrences without
        holding the write lock, so slow input publication cannot delay cancellation.
        """
        with self._read_snapshot(check_cancelled=check_cancelled) as read:
            verified = {
                producer: read.producer_occurrence(producer) for producer in producers
            }

        def verify(producer: AcceptedProducer, boundary: ProjectedOccurrence) -> None:
            _require_producer_content(verified.get(producer), boundary)

        return verify

    def _require_plan_owner(
        self,
        plan: RetainedCommitPlan,
        receipt: SealedDelivery,
        reference: AdmissionReference,
        *,
        use_watermark: bool = True,
    ) -> WinningDelivery:
        winner = (
            self.journal._verify_incremental((), (receipt,)).winners[receipt]
            if use_watermark
            else self.journal.require_winner(receipt)
        )
        self._validate_plan_owner(plan, receipt, reference, winner)
        return winner

    @staticmethod
    def _validate_plan_owner(
        plan: RetainedCommitPlan,
        receipt: SealedDelivery,
        reference: AdmissionReference,
        winner: WinningDelivery,
    ) -> None:
        if (plan.receipt, plan.admission, plan.decision_sequence) != (
            receipt,
            reference,
            winner.decision_sequence,
        ):
            msg = "Retained plan differs from the durable winner or admission"
            raise StoreIntegrityError(msg)

    def _apply(
        self,
        plans: Sequence[RetainedCommitPlan],
        tables: Sequence[Mapping[str, DiskTable]],
        check_cancelled: Callable[[], None],
    ) -> None:
        """Write the effects of claimed plans, then complete all in one update."""
        check_cancelled()
        self.journal._verify_incremental((), tuple(plan.receipt for plan in plans))
        controls = self._record_planned(plans)
        for table_path in retained_table_paths():
            effects = [
                (plan, table, rows[table_path])
                for plan, rows in zip(plans, tables, strict=True)
                if (table := plan.table(table_path)) is not None
            ]
            if effects:
                check_cancelled()
                apply_group_effect(effects, controls, read_snapshot=self._snapshot)
            for plan, _, _ in effects:
                self._checkpoint("table", plan.receipt, table_path)
        for table_path in retained_table_paths():
            absent = [plan for plan in plans if plan.table(table_path) is None]
            if absent:
                snapshot = self._snapshot(table_path)
                for plan in absent:
                    verify_snapshot_effect(plan, table_path, snapshot, controls)
        for plan in plans:
            self._verify_carriers(plan)
        check_cancelled()
        self.complete_plans(plans)
        controls = self._controls()
        for plan in plans:
            self._verify_complete(plan, controls)
        for plan in plans:
            self._checkpoint("complete", plan.receipt, None)

    def complete_plans(self, plans: Sequence[LogicalEffect]) -> None:
        """Complete verified plans in one update; the caller holds the commit lock.

        Each plan gets the next number in the store, so a commit is numbered when
        its rows become visible and not when it was planned.
        """
        complete_controls(
            plans,
            uri_join(self.delta_root, TablePath.LOGICAL_COMMITS.value),
            first_sequence=self.last_sequence() + 1,
            storage_options=self.storage_options,
        )

    def last_sequence(self) -> int:
        """Return the highest number that a completed commit or a step row has.

        The caller holds the commit lock until it has used or stored the answer.
        """
        for table_path, known in self._sequences.items():
            snapshot = self._snapshot(table_path)
            active = {item.path for item in snapshot.files}
            for path in known.keys() - active:
                del known[path]
            for path, _, frame in snapshot.iter_files(
                active - known.keys(), columns=["store_sequence"]
            ):
                known[path] = max(
                    known.get(path, 0), *frame["store_sequence"].drop_nulls(), 0
                )
        return max(
            (number for known in self._sequences.values() for number in known.values()),
            default=0,
        )

    def _record_planned(self, plans: Sequence[RetainedCommitPlan]) -> pl.DataFrame:
        """Record the plans that no earlier application recorded; return the controls."""
        controls = self._controls()
        unrecorded = []
        for plan in plans:
            control = control_for(plan, controls)
            if control is None:
                unrecorded.append(plan)
            elif control["state"] != "planned":
                msg = "Retained plan is not eligible for incomplete application"
                raise StoreIntegrityError(msg)
        if not unrecorded:
            return controls
        # deltalake 1.4 cannot update a file's rows one after another, as recovery
        # does, so each row gets its own file.
        append_table_files(
            self._snapshot(TablePath.LOGICAL_COMMITS.value),
            [planned_control(plan) for plan in unrecorded],
            step_number=unrecorded[0].step_number,
            statistics_columns=["logical_commit_id"],
            target_bytes=1,
        )
        controls = self._controls()
        if any(control_for(plan, controls) is None for plan in unrecorded):
            msg = "Retained plan control was not durable"
            raise StoreIntegrityError(msg)
        for plan in unrecorded:
            self._checkpoint("planned", plan.receipt, None)
        return controls

    def _controls(self, *, use_watermark: bool = True) -> pl.DataFrame:
        proof = (
            self._control_proof()
            if use_watermark
            else self._control_proof(use_watermark=False)
        )
        return proof.controls

    def _is_local_watermark(self) -> bool:
        return (
            os.name == "posix"
            and isinstance(self.fs, LocalFileSystem)
            and not self.storage_options
        )

    def _control_proof(self, *, use_watermark: bool = True) -> RetainedControlProof:
        if (
            use_watermark
            and self._verified_proof is not None
            and self._is_local_watermark()
        ):
            proof = self._try_incremental_control_proof(self._verified_proof)
            if proof is not None:
                return proof
            self._verified_proof = None
        return self._cold_control_proof(use_watermark=use_watermark)

    def _try_incremental_control_proof(
        self, cached: _VerifiedControlState
    ) -> RetainedControlProof | None:
        if cached.bound_roots != (self.delta_root, self.files_root):
            return None
        snapshot = self._snapshot(TablePath.LOGICAL_COMMITS.value)
        anchors = snapshot._local_anchors
        if anchors is None:
            return None
        if (
            snapshot.table_id != cached.table_id
            or snapshot.version < cached.verified_version
            or anchors.v0_stat != cached.v0_stat
            or anchors.last_checkpoint_stat != cached.last_checkpoint_stat
            or anchors.checkpoint_stats != cached.checkpoint_stats
            or _stat_regular_file(
                os.path.join(
                    anchors.table_real,
                    "_delta_log",
                    f"{cached.verified_version:020d}.json",
                )
            )
            != cached.version_log_stat
        ):
            return None

        snapshot_paths = {item.path for item in snapshot.files}
        working_active = dict(cached.active_files)
        all_added_rows_by_id: dict[str, dict[str, Any]] = {}
        all_added_dfs: list[pl.DataFrame] = []
        if snapshot.version == cached.verified_version:
            if set(working_active) != snapshot_paths:
                return None
            for cf in working_active.values():
                if (
                    _stat_regular_file(
                        os.path.join(
                            anchors.table_real, *_relative_path(cf.path).split("/")
                        )
                    )
                    != cf.file_stat
                ):
                    return None
        else:
            for version in range(cached.verified_version + 1, snapshot.version + 1):
                parsed = _parse_control_version_log(anchors.table_real, version)
                if parsed is None:
                    return None
                adds_v, removes_v = parsed
                if not removes_v and not adds_v:
                    continue
                if removes_v and not adds_v:
                    return None
                expected_removed: dict[str, dict[str, Any]] = {}
                for rem_path in removes_v:
                    f_rem = working_active.get(rem_path)
                    if f_rem is None or f_rem.all_terminal:
                        return None
                    for lid, old_row in f_rem.rows_by_id.items():
                        expected_removed[lid] = old_row
                for rem_path in removes_v:
                    working_active.pop(rem_path)
                if any(
                    add_path in working_active or add_path not in snapshot_paths
                    for add_path in adds_v
                ):
                    return None
                if len(set(adds_v)) != len(adds_v):
                    return None

                file_frames: dict[str, list[pl.DataFrame]] = {
                    add_path: [] for add_path in adds_v
                }
                for path, _, frame in snapshot.iter_files(adds_v):
                    file_frames[path].append(frame)
                added_df = (
                    pl.concat([f for fs in file_frames.values() for f in fs])
                    if any(file_frames.values())
                    else pl.DataFrame(schema=snapshot.schema)
                )
                if dict(added_df.schema) != snapshot.schema:
                    msg = "Retained logical commit table has an unexpected schema"
                    raise StoreIntegrityError(msg)
                validate_control_rows(added_df)

                added_rows_v: dict[str, dict[str, Any]] = {}
                existing_ids = {
                    lid for cf in working_active.values() for lid in cf.row_ids
                }
                for add_path in adds_v:
                    frames_for_file = file_frames[add_path]
                    file_df = (
                        pl.concat(frames_for_file)
                        if frames_for_file
                        else pl.DataFrame(schema=snapshot.schema)
                    )
                    rows_by_id: dict[str, dict[str, Any]] = {}
                    for row in file_df.iter_rows(named=True):
                        lid = row["logical_commit_id"]
                        if lid in added_rows_v:
                            msg = "Logical commit control rows are inconsistent"
                            raise StoreIntegrityError(msg)
                        added_rows_v[lid] = row
                        rows_by_id[lid] = row
                    file_stat = _stat_regular_file(
                        os.path.join(
                            anchors.table_real, *_relative_path(add_path).split("/")
                        )
                    )
                    if file_stat is None:
                        return None
                    all_terminal = all(
                        r["state"] in {"complete", "abandoned"}
                        for r in rows_by_id.values()
                    )
                    working_active[add_path] = _ControlFile(
                        path=add_path,
                        row_ids=frozenset(rows_by_id),
                        rows_by_id=rows_by_id,
                        all_terminal=all_terminal,
                        file_stat=file_stat,
                    )

                if expected_removed:
                    for lid, old_row in expected_removed.items():
                        new_row = added_rows_v.get(lid)
                        if new_row is None or not _valid_control_transition(
                            old_row, new_row
                        ):
                            return None
                for lid in added_rows_v:
                    if lid not in expected_removed and lid in existing_ids:
                        msg = "Logical commit control rows are inconsistent"
                        raise StoreIntegrityError(msg)
                all_added_rows_by_id.update(added_rows_v)
                if not added_df.is_empty():
                    all_added_dfs.append(added_df)

            if set(working_active) != snapshot_paths:
                return None
            for path, cf in working_active.items():
                if path in cached.active_files and (
                    _stat_regular_file(
                        os.path.join(
                            anchors.table_real, *_relative_path(path).split("/")
                        )
                    )
                    != cf.file_stat
                ):
                    return None

        for (table_path, version), pinned in cached.projection_versions.items():
            if not self._pinned_projection_unchanged(table_path, version, pinned):
                return None

        if all_added_rows_by_id:
            prior_ids = cached.controls_df["logical_commit_id"].to_list()
            keep_indices = [
                idx
                for idx, cid in enumerate(prior_ids)
                if cid not in all_added_rows_by_id
            ]
            if len(keep_indices) == len(prior_ids):
                base = cached.controls_df
            elif keep_indices:
                base = cached.controls_df[keep_indices]
            else:
                base = pl.DataFrame(schema=snapshot.schema)
            new_df = (
                pl.concat(all_added_dfs)
                if all_added_dfs
                else pl.DataFrame(schema=snapshot.schema)
            )
            controls_df = pl.concat([base, new_df]) if not base.is_empty() else new_df
        else:
            controls_df = cached.controls_df
        if dict(controls_df.schema) != snapshot.schema:
            msg = "Retained logical commit table has an unexpected schema"
            raise StoreIntegrityError(msg)

        rows_by_commit: dict[str, dict[str, Any]] | None = None
        working_plans = dict(cached.plans)
        working_plan_stats = dict(cached.plan_stats)
        fresh_plans: set[str] = set()
        dirty_from_log: set[str] = set()

        for lid, (plan_path, expected_stat, sibling_path) in cached.plan_stats.items():
            current_stat = _stat_regular_file(plan_path)
            sibling_exists = sibling_path is not None and os.path.lexists(sibling_path)
            if current_stat != expected_stat or sibling_exists:
                if rows_by_commit is None:
                    rows_by_commit = {
                        cid: row
                        for cf in working_active.values()
                        for cid, row in cf.rows_by_id.items()
                    }
                row = rows_by_commit[lid]
                plan = self._control_plan(row)
                working_plans[lid] = plan
                working_plan_stats[lid] = self._plan_stat_entry(plan)
                fresh_plans.add(lid)
                dirty_from_log.add(lid)

        for lid, row in all_added_rows_by_id.items():
            dirty_from_log.add(lid)
            if lid not in working_plans:
                plan = self._control_plan(row)
                working_plans[lid] = plan
                working_plan_stats[lid] = self._plan_stat_entry(plan)
                fresh_plans.add(lid)

        dirty_admissions: set[str] = set()
        for cid, entries in cached.admission_stats.items():
            for adm_path, expected_stat in entries:
                if _stat_regular_file(adm_path) != expected_stat:
                    dirty_admissions.add(cid)
                    break

        if dirty_from_log:
            working_assignment_to_commits: dict[str, set[str]] = {
                key: set(value) for key, value in cached.assignment_to_commits.items()
            }
            working_delivery_to_commits: dict[str, set[str]] = {
                key: set(value) for key, value in cached.delivery_to_commits.items()
            }
            _update_journal_commit_indices(
                dirty_from_log,
                working_plans,
                working_assignment_to_commits,
                working_delivery_to_commits,
            )
        else:
            working_assignment_to_commits = cached.assignment_to_commits
            working_delivery_to_commits = cached.delivery_to_commits

        log_assignments, log_receipts = _collect_journal_queries(
            working_plans[cid] for cid in dirty_from_log
        )

        def resolve_touched(
            touched_aids: frozenset[str],
            touched_dids: frozenset[str],
            full_rebuild: bool,
        ) -> tuple[tuple[AssignmentIdentity, ...], tuple[SealedDelivery, ...]]:
            if full_rebuild:
                extra_ids = working_plans.keys() - dirty_from_log
            else:
                touched_cids = {
                    cid
                    for aid in touched_aids
                    for cid in working_assignment_to_commits.get(aid, ())
                } | {
                    cid
                    for did in touched_dids
                    for cid in working_delivery_to_commits.get(did, ())
                }
                extra_ids = touched_cids - dirty_from_log
            return _collect_journal_queries(working_plans[cid] for cid in extra_ids)

        journal_result = self.journal._verify_incremental(
            log_assignments, log_receipts, resolve_touched=resolve_touched
        )
        if journal_result.full_rebuild:
            all_dirty = set(working_plans)
        else:
            touched_cids = {
                cid
                for aid in journal_result.touched_assignment_ids
                for cid in working_assignment_to_commits.get(aid, ())
            } | {
                cid
                for did in journal_result.touched_delivery_ids
                for cid in working_delivery_to_commits.get(did, ())
            }
            all_dirty = dirty_from_log | touched_cids

        for cid in all_dirty:
            plan = working_plans[cid]
            control_for(plan, controls_df)
            if isinstance(plan, StepResultPlan):
                verify_step_decisions(
                    plan, journal_result.states, journal_result.winners
                )
            elif isinstance(plan, RetainedCommitPlan):
                state = journal_result.states[plan.receipt.delivery.attempt.assignment]
                if state is None:
                    msg = "Retained control has no admitted owner"
                    raise StoreIntegrityError(msg)
                self._validate_plan_owner(
                    plan,
                    plan.receipt,
                    AdmissionReference(
                        attempt=state.attempt, record_digest=state.admission_digest
                    ),
                    journal_result.winners[plan.receipt],
                )

        from artisan.storage.cache.retained_step_lookup import verify_step_reuse_source

        steps_by_run_id = {
            plan.step_run_id: plan
            for plan in working_plans.values()
            if isinstance(plan, StepResultPlan)
        }
        dirty_reuse = {
            cid
            for cid in (all_dirty | dirty_admissions)
            if isinstance(working_plans[cid], StepResultPlan)
            and isinstance(
                cast(StepResultPlan, working_plans[cid]).selection, WholeStepReuse
            )
        }
        for step in steps_by_run_id.values():
            if (
                isinstance(step.selection, WholeStepReuse)
                and f"step_result:{step.selection.source_step_run_id}" in all_dirty
            ):
                dirty_reuse.add(step.logical_commit_id)
        working_admission_stats = dict(cached.admission_stats)
        for cid in dirty_reuse:
            step = cast(StepResultPlan, working_plans[cid])
            source = verify_step_reuse_source(step, controls_df, steps_by_run_id, self)
            working_admission_stats[cid] = self._unit_admission_stats(
                (*step.decision_admissions, *source.decision_admissions)
            )

        dirty_curators = {
            cid
            for cid in (all_dirty | dirty_admissions)
            if isinstance(working_plans[cid], (CuratorCommitPlan, CuratorReusePlan))
        }
        for cid, deps in cached.curator_view_graph.items():
            if deps & all_dirty:
                dirty_curators.add(cid)
            else:
                existing_plan = working_plans.get(cid)
                if (
                    isinstance(existing_plan, CuratorReusePlan)
                    and f"step_result:{existing_plan.source.step_run_id}" in all_dirty
                ):
                    dirty_curators.add(cid)

        working_projection_versions = dict(cached.projection_versions)
        if dirty_curators:
            curator_meta = _verify_curator_controls_incremental(
                self,
                controls_df,
                list(working_plans.values()),
                target_ids=dirty_curators,
                view_graph=cached.curator_view_graph,
            )
            working_curator_view_graph = curator_meta.view_graph
            for cid, paths in curator_meta.admission_paths.items():
                working_admission_stats[cid] = self._stat_paths(paths)
            for key, snap in curator_meta.pinned_snapshots.items():
                working_projection_versions[key] = _pin_projection(snap)
        else:
            working_curator_view_graph = cached.curator_view_graph

        self._verified_proof = _VerifiedControlState(
            bound_roots=(self.delta_root, self.files_root),
            table_id=snapshot.table_id,
            v0_stat=anchors.v0_stat,
            verified_version=snapshot.version,
            version_log_stat=anchors.version_log_stat,
            last_checkpoint_stat=anchors.last_checkpoint_stat,
            checkpoint_stats=anchors.checkpoint_stats,
            active_files=working_active,
            controls_df=controls_df,
            plans=working_plans,
            plan_stats=working_plan_stats,
            admission_stats=working_admission_stats,
            curator_view_graph=working_curator_view_graph,
            projection_versions=working_projection_versions,
            assignment_to_commits=working_assignment_to_commits,
            delivery_to_commits=working_delivery_to_commits,
        )
        return RetainedControlProof(
            controls=controls_df,
            plans=MappingProxyType(working_plans),
            control_snapshot=snapshot,
            fresh_plans=frozenset(fresh_plans),
            curator_view_graph=MappingProxyType(working_curator_view_graph),
        )

    def _cold_control_proof(self, *, use_watermark: bool) -> RetainedControlProof:
        snapshot = (
            self._snapshot(TablePath.LOGICAL_COMMITS.value)
            if use_watermark
            else self._table_snapshot(
                TablePath.LOGICAL_COMMITS.value, version=None, allow_log_advance=False
            )
        )
        is_local = use_watermark and self._is_local_watermark()
        anchors = snapshot._local_anchors if is_local else None
        active_files: dict[str, _ControlFile] = {}
        if not snapshot.files:
            controls = pl.DataFrame(schema=snapshot.schema)
        else:
            file_frames: dict[str, list[pl.DataFrame]] = {
                item.path: [] for item in snapshot.files
            }
            try:
                for path, _, frame in snapshot.iter_located():
                    file_frames[path].append(frame)
            except StoreIntegrityError as exc:
                if isinstance(exc.__cause__, FileNotFoundError):
                    raise exc.__cause__ from None
                raise
            all_frames = [f for fs in file_frames.values() for f in fs]
            controls = (
                pl.concat(all_frames)
                if all_frames
                else pl.DataFrame(schema=snapshot.schema)
            )
            if anchors is not None:
                for item in snapshot.files:
                    frames_for_file = file_frames[item.path]
                    file_df = (
                        pl.concat(frames_for_file)
                        if frames_for_file
                        else pl.DataFrame(schema=snapshot.schema)
                    )
                    rows_by_id = {
                        row["logical_commit_id"]: row
                        for row in file_df.iter_rows(named=True)
                    }
                    file_stat = _stat_regular_file(
                        os.path.join(
                            anchors.table_real, *_relative_path(item.path).split("/")
                        )
                    )
                    if file_stat is None:
                        anchors = None
                        break
                    all_terminal = all(
                        row["state"] in {"complete", "abandoned"}
                        for row in rows_by_id.values()
                    )
                    active_files[item.path] = _ControlFile(
                        path=item.path,
                        row_ids=frozenset(rows_by_id),
                        rows_by_id=rows_by_id,
                        all_terminal=all_terminal,
                        file_stat=file_stat,
                    )

        if dict(controls.schema) != snapshot.schema:
            msg = "Retained logical commit table has an unexpected schema"
            raise StoreIntegrityError(msg)
        validate_control_rows(controls)
        plans = [self._control_plan(row) for row in controls.iter_rows(named=True)]
        plans_by_id = {plan.logical_commit_id: plan for plan in plans}
        assignments, receipts = _collect_journal_queries(plans)
        journal_result = self.journal._verify_incremental(
            assignments, receipts, use_watermark=use_watermark
        )
        states = journal_result.states
        winners = journal_result.winners
        for plan in plans:
            control_for(plan, controls)
            if isinstance(plan, StepResultPlan):
                verify_step_decisions(plan, states, winners)
                continue
            if isinstance(
                plan, (CuratorCommitPlan, CuratorReusePlan, InputRegistrationPlan)
            ):
                continue
            state = states[plan.receipt.delivery.attempt.assignment]
            if state is None:
                msg = "Retained control has no admitted owner"
                raise StoreIntegrityError(msg)
            self._validate_plan_owner(
                plan,
                plan.receipt,
                AdmissionReference(
                    attempt=state.attempt, record_digest=state.admission_digest
                ),
                winners[plan.receipt],
            )
        from artisan.storage.cache.retained_step_lookup import verify_step_reuse_source

        steps = {
            plan.step_run_id: plan for plan in plans if isinstance(plan, StepResultPlan)
        }
        admission_stats: dict[str, tuple[tuple[str, StatStamp], ...]] = {}
        for step in steps.values():
            if isinstance(step.selection, WholeStepReuse):
                source = verify_step_reuse_source(step, controls, steps, self)
                if anchors is not None:
                    admission_stats[step.logical_commit_id] = (
                        self._unit_admission_stats(
                            (*step.decision_admissions, *source.decision_admissions)
                        )
                    )
        curator_meta: _CuratorProofMetadata = _verify_curator_controls_incremental(
            self, controls, plans
        )

        if is_local and anchors is not None:
            plan_stats = {
                plan.logical_commit_id: self._plan_stat_entry(plan) for plan in plans
            }
            for cid, paths in curator_meta.admission_paths.items():
                admission_stats[cid] = self._stat_paths(paths)
            projection_versions = {
                key: _pin_projection(snap)
                for key, snap in curator_meta.pinned_snapshots.items()
            }
            assignment_to_commits: dict[str, set[str]] = {}
            delivery_to_commits: dict[str, set[str]] = {}
            _update_journal_commit_indices(
                plans_by_id.keys(),
                plans_by_id,
                assignment_to_commits,
                delivery_to_commits,
            )
            self._verified_proof = _VerifiedControlState(
                bound_roots=(self.delta_root, self.files_root),
                table_id=snapshot.table_id,
                v0_stat=anchors.v0_stat,
                verified_version=snapshot.version,
                version_log_stat=anchors.version_log_stat,
                last_checkpoint_stat=anchors.last_checkpoint_stat,
                checkpoint_stats=anchors.checkpoint_stats,
                active_files=active_files,
                controls_df=controls,
                plans=plans_by_id,
                plan_stats=plan_stats,
                admission_stats=admission_stats,
                curator_view_graph=curator_meta.view_graph,
                projection_versions=projection_versions,
                assignment_to_commits=assignment_to_commits,
                delivery_to_commits=delivery_to_commits,
            )

        return RetainedControlProof(
            controls=controls,
            plans=MappingProxyType(plans_by_id),
            control_snapshot=snapshot,
            fresh_plans=frozenset(plans_by_id),
            curator_view_graph=MappingProxyType(curator_meta.view_graph),
            use_watermark=use_watermark,
        )

    def _sync_steps_rows(
        self,
        snapshot: DeltaSnapshot,
        validate_rows: Callable[[pl.DataFrame], None],
    ) -> tuple[dict[str, list[pl.DataFrame]], dict[str, list[pl.DataFrame]]] | None:
        with self._lock:
            if not self._is_local_watermark():
                return None
            anchors = snapshot._local_anchors
            if anchors is None:
                self._verified_steps = None
                return None
            cached = self._verified_steps
            snapshot_paths = {item.path for item in snapshot.files}
            if cached is not None and (
                cached.bound_root == self.delta_root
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
                if snapshot.version == cached.verified_version:
                    if snapshot_paths == cached.active_paths:
                        return cached.rows_by_step_id, cached.rows_by_owner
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
                        new_frames: list[pl.DataFrame] = []
                        for _, _, frame in snapshot.iter_files(added_paths):
                            validate_rows(frame)
                            new_frames.append(frame)
                        for frame in new_frames:
                            _group_steps_frame(
                                frame, cached.rows_by_step_id, cached.rows_by_owner
                            )
                        cached.verified_version = snapshot.version
                        cached.version_log_stat = anchors.version_log_stat
                        cached.active_paths = snapshot_paths
                        return cached.rows_by_step_id, cached.rows_by_owner

            self._verified_steps = None
            by_step: dict[str, list[pl.DataFrame]] = {}
            by_owner: dict[str, list[pl.DataFrame]] = {}
            for frame in snapshot.iter_frames():
                validate_rows(frame)
                _group_steps_frame(frame, by_step, by_owner)
            self._verified_steps = _VerifiedStepsState(
                bound_root=self.delta_root,
                table_id=snapshot.table_id,
                v0_stat=anchors.v0_stat,
                verified_version=snapshot.version,
                version_log_stat=anchors.version_log_stat,
                last_checkpoint_stat=anchors.last_checkpoint_stat,
                checkpoint_stats=anchors.checkpoint_stats,
                active_paths=snapshot_paths,
                rows_by_step_id=by_step,
                rows_by_owner=by_owner,
            )
            return by_step, by_owner

    def _pinned_projection_unchanged(
        self, table_path: str, version: int, pinned: _PinnedProjection
    ) -> bool:
        snapshot = self._table_snapshot(table_path, version=version)
        anchors = snapshot._local_anchors
        if (
            anchors is None
            or snapshot.table_id != pinned.table_id
            or snapshot.version != version
            or anchors.v0_stat != pinned.v0_stat
            or anchors.version_log_stat != pinned.version_log_stat
            or anchors.last_checkpoint_stat != pinned.last_checkpoint_stat
            or anchors.checkpoint_stats != pinned.checkpoint_stats
            or len(snapshot.files) != len(pinned.active_file_stats)
        ):
            return False
        for rel_path, expected_stat in pinned.active_file_stats:
            actual_stat = _stat_regular_file(
                os.path.join(pinned.table_real, *_relative_path(rel_path).split("/"))
            )
            if actual_stat != expected_stat:
                return False
        return True

    def _plan_stat_entry(
        self, plan: CandidatePlan
    ) -> tuple[str, StatStamp, str | None]:
        if isinstance(plan, InputRegistrationPlan):
            path = uri_join(
                registration_directory(self.delta_root, plan.step_run_id), "plan.json"
            )
            sibling = None
        elif isinstance(plan, StepResultPlan):
            path = uri_join(
                step_result_directory(self.delta_root, plan.step_run_id), "plan.json"
            )
            sibling = curator_plan_path(self.delta_root, plan.step_run_id)
        elif isinstance(plan, (CuratorCommitPlan, CuratorReusePlan)):
            path = curator_plan_path(self.delta_root, plan.step_run_id)
            sibling = uri_join(
                step_result_directory(self.delta_root, plan.step_run_id), "plan.json"
            )
        else:
            path = uri_join(
                retained_plan_directory(
                    self.delta_root, plan.receipt.delivery.attempt.assignment
                ),
                "plan.json",
            )
            sibling = None
        local_path = cast(str, self.fs._strip_protocol(path))
        st = _stat_regular_file(local_path)
        if st is None:
            msg = "Control plan file disappeared during verification"
            raise StoreIntegrityError(msg)
        local_sibling = (
            cast(str, self.fs._strip_protocol(sibling)) if sibling is not None else None
        )
        return (local_path, st, local_sibling)

    def _unit_admission_stats(
        self, references: Iterable[AdmissionReference]
    ) -> tuple[tuple[str, StatStamp], ...]:
        paths: list[str] = []
        for reference in references:
            directory = admission_directory(self.delta_root, reference.attempt)
            paths.append(uri_join(directory, "admission.json"))
            access_path = uri_join(directory, "external-access.json")
            if os.path.lexists(cast(str, self.fs._strip_protocol(access_path))):
                paths.append(access_path)
        return self._stat_paths(tuple(dict.fromkeys(paths)))

    def _stat_paths(self, paths: Iterable[str]) -> tuple[tuple[str, StatStamp], ...]:
        entries: list[tuple[str, StatStamp]] = []
        for path in dict.fromkeys(paths):
            local_path = cast(str, self.fs._strip_protocol(path))
            st = _stat_regular_file(local_path)
            if st is None:
                msg = "Admitted evidence disappeared during verification"
                raise StoreIntegrityError(msg)
            entries.append((local_path, st))
        return tuple(entries)

    def _control_plan(
        self, row: dict[str, Any]
    ) -> RetainedCommitPlan | StepResultPlan | CuratorPlan | InputRegistrationPlan:
        if row["commit_kind"] == "input_registration":
            registration = read_input_registration(
                self.delta_root, row["step_run_id"], self.fs
            )
            if (
                registration is None
                or row["logical_commit_id"] != registration.logical_commit_id
            ):
                msg = "Input registration control lacks its exact immutable plan"
                raise StoreIntegrityError(msg)
            return registration
        if row["commit_kind"] == "step_result":
            terminal = read_terminal_plan(self.delta_root, row["step_run_id"], self.fs)
            if (
                terminal is None
                or row["logical_commit_id"] != terminal.logical_commit_id
            ):
                msg = "Step control has no immutable matching result plan"
                raise StoreIntegrityError(msg)
            return terminal
        if (
            row["commit_kind"] != "retained_result"
            or row["recovery_batch_id"] is not None
            or not row["logical_commit_id"].startswith("retained_result:")
        ):
            msg = "Logical commit control is outside the retained domain"
            raise StoreIntegrityError(msg)
        assignment_id = row["logical_commit_id"].removeprefix("retained_result:")
        retained = read_retained_plan(self.delta_root, assignment_id, self.fs)
        if retained is None or retained.logical_commit_id != row["logical_commit_id"]:
            msg = "Retained control names another immutable plan"
            raise StoreIntegrityError(msg)
        return retained

    def _verify_complete(
        self, plan: RetainedCommitPlan, controls: pl.DataFrame
    ) -> None:
        self.journal._verify_incremental((), (plan.receipt,))
        self._verify_complete_effects(plan, controls, read_snapshot=self._snapshot)

    def _verify_complete_effects(
        self,
        plan: RetainedCommitPlan,
        controls: pl.DataFrame,
        *,
        read_snapshot: Callable[[str], DeltaSnapshot],
    ) -> None:
        control = control_for(plan, controls)
        if control is None or control["state"] != "complete":
            msg = "Retained result has no complete logical commit"
            raise StoreIntegrityError(msg)
        for table_path in retained_table_paths():
            verify_snapshot_effect(
                plan, table_path, read_snapshot(table_path), controls
            )
        self._verify_carriers(plan)

    def _verify_carriers(self, plan: RetainedCommitPlan) -> None:
        destinations = {
            uri_join(self.files_root, carrier.relative_path)
            for carrier in plan.carriers
        }
        locations = plan.table(TablePath.ARTIFACT_LOCATIONS.value)
        if (
            locations is not None
            and {key[1] for key in locations.row_keys} != destinations
        ):
            msg = "Retained locations disagree with the configured managed files root"
            raise StoreIntegrityError(msg)
        if destinations and locations is None:
            msg = "Managed retained carriers have no planned locations"
            raise StoreIntegrityError(msg)
        for carrier in plan.carriers:
            path = uri_join(self.files_root, carrier.relative_path)
            with self.fs.open(path, "rb", cache_type="none") as stream:
                if compute_stream_digest(stream) != (
                    carrier.digest,
                    carrier.size_bytes,
                ):
                    msg = "Managed retained carrier changed"
                    raise StoreIntegrityError(msg)

    def _table_key_index(self, table_path: str) -> TableKeyIndex:
        with self._lock:
            index = self._table_indices.get(table_path)
            if index is None:
                index = TableKeyIndex(table_path)
                self._table_indices[table_path] = index
            return index

    def _snapshot(self, table_path: str) -> DeltaSnapshot:
        local = self._is_local_watermark()
        snapshot = self._table_snapshot(
            table_path, version=None, allow_log_advance=local
        )
        if local:
            snapshot._key_index = self._table_key_index(table_path)
        if table_path == TablePath.STEPS.value and self._store_identity is None:
            self._store_identity = StoreIdentity(
                delta_root=_identity_root(self.delta_root, self.fs),
                files_root=_identity_root(self.files_root, self.fs),
                steps_table_id=snapshot.table_id,
            )
        return snapshot

    def _table_snapshot(
        self,
        table_path: str,
        *,
        version: int | None,
        allow_log_advance: bool = False,
    ) -> DeltaSnapshot:
        try:
            snapshot = DeltaSnapshot(
                uri_join(self.delta_root, table_path),
                get_physical_schema_for_path(table_path),
                fs=self.fs,
                storage_options=self.storage_options,
                version=version,
                allow_log_advance=allow_log_advance,
            )
        except TableNotFoundError:
            if version is not None or not is_content_table_path(table_path):
                raise
            snapshot = self._absent_type_snapshot(table_path)
        if snapshot.partitions:
            msg = "Retained tables require unpartitioned protected origins"
            raise StoreIntegrityError(msg)
        return snapshot

    def _absent_type_snapshot(self, table_path: str) -> AbsentTableSnapshot:
        """Read a missing content table as empty only while its type has no artifacts."""
        kind = next(
            definition.key
            for definition in ArtifactTypeDef.get_all().values()
            if definition.table_path == table_path
        )
        index = self._table_snapshot(TablePath.ARTIFACT_INDEX.value, version=None)
        if any(
            (frame["artifact_type"] == kind).any()
            for frame in index.iter_frames(columns=["artifact_type"])
        ):
            msg = (
                f"Retained store is missing required table {table_path!r}, "
                f"but holds artifacts of type {kind!r}"
            )
            raise StoreIntegrityError(msg)
        return AbsentTableSnapshot(
            uri_join(self.delta_root, table_path),
            get_physical_schema_for_path(table_path),
            fs=self.fs,
        )

    def _cleanup(self, plan: RetainedCommitPlan) -> None:
        directory = retained_plan_directory(
            self.delta_root, plan.receipt.delivery.attempt.assignment
        )
        try:
            for table in plan.tables:
                for file in table.files:
                    self._remove_unchanged(
                        uri_join(directory, file.relative_path),
                        file.digest,
                        file.size_bytes,
                    )
            self._cleanup_delivery(plan.receipt)
        except OSError as exc:
            logger.warning(
                "Retained staging cleanup failed for delivery %s (%s)",
                plan.receipt.delivery.delivery_id,
                type(exc).__name__,
            )
            return
        self._checkpoint("cleanup", plan.receipt, None)

    def _cleanup_delivery(self, receipt: SealedDelivery) -> None:
        if not self.fs.exists(receipt.seal_uri):
            return
        with self.fs.open(receipt.seal_uri, "rb", cache_type="none") as stream:
            encoded = stream.read()
        if compute_content_digest(encoded) != receipt.seal_digest:
            return
        manifest = StagedResultManifest.model_validate_json(encoded)
        if manifest.completion.delivery != receipt.delivery:
            msg = "Cleanup seal belongs to another delivery"
            raise StoreIntegrityError(msg)
        directory = posixpath.dirname(receipt.seal_uri)
        inventory: tuple[RetainedTableFile | ExternalCarrier, ...] = (
            *manifest.tables,
            *manifest.carriers,
        )
        for item in inventory:
            self._remove_unchanged(
                uri_join(directory, item.filename), item.digest, item.size_bytes
            )
        self._remove_unchanged(receipt.seal_uri, receipt.seal_digest, len(encoded))

    def _remove_unchanged(self, path: str, digest: str, size: int) -> None:
        if self.fs.exists(path):
            with self.fs.open(path, "rb", cache_type="none") as stream:
                unchanged = compute_stream_digest(stream) == (digest, size)
            if unchanged:
                self.fs.rm(path)

    @staticmethod
    def _checkpoint(
        boundary: str, receipt: SealedDelivery, table_path: str | None
    ) -> None:
        """Fault-injection seam for independent controller process-death tests."""


def _parse_control_version_log(
    table_real: str, version: int
) -> tuple[list[str], list[str]] | None:
    log_path = os.path.join(table_real, "_delta_log", f"{version:020d}.json")
    adds: list[str] = []
    removes: list[str] = []
    try:
        with open(log_path, encoding="utf-8") as stream:
            for line in stream:
                stripped = line.strip()
                if not stripped:
                    continue
                entry = json.loads(stripped)
                if not isinstance(entry, dict):
                    return None
                actions = set(entry) - {"commitInfo"}
                if len(actions) > 1 or not actions <= {"add", "remove"}:
                    return None
                if "add" in entry:
                    action = entry["add"]
                    if not isinstance(action, dict):
                        return None
                    rel_path = action.get("path")
                    if not isinstance(rel_path, str):
                        return None
                    adds.append(rel_path)
                elif "remove" in entry:
                    action = entry["remove"]
                    if not isinstance(action, dict):
                        return None
                    rel_path = action.get("path")
                    if not isinstance(rel_path, str):
                        return None
                    removes.append(rel_path)
    except (OSError, ValueError):
        return None
    return adds, removes


def _valid_control_transition(old_row: dict[str, Any], new_row: dict[str, Any]) -> bool:
    for field in _IMMUTABLE_CONTROL_FIELDS:
        if new_row.get(field) != old_row.get(field):
            return False
    old_state = old_row.get("state")
    new_state = new_row.get("state")
    if old_state in {"complete", "abandoned"}:
        return new_row == old_row
    if old_state != "planned":
        return False
    if new_state == "planned":
        return new_row == old_row
    if new_state == "complete":
        return (
            new_row.get("completed_at") is not None
            and new_row.get("store_sequence") is not None
            and new_row.get("abandon_reason") is None
        )
    if new_state == "abandoned":
        return (
            new_row.get("abandon_reason") is not None
            and new_row.get("completed_at") is None
        )
    return False


def _collect_journal_queries(
    plans: Iterable[CandidatePlan],
) -> tuple[tuple[AssignmentIdentity, ...], tuple[SealedDelivery, ...]]:
    assignments: list[AssignmentIdentity] = []
    receipts: list[SealedDelivery] = []
    for plan in plans:
        if isinstance(plan, RetainedCommitPlan):
            assignments.append(plan.receipt.delivery.attempt.assignment)
            receipts.append(plan.receipt)
        elif isinstance(plan, StepResultPlan):
            for item in plan.decision_admissions:
                assignments.append(item.attempt.assignment)
            receipts.extend(plan.selected_receipts)
    return tuple(dict.fromkeys(assignments)), tuple(dict.fromkeys(receipts))


def _update_journal_commit_indices(
    commit_ids: Iterable[str],
    plans: Mapping[str, CandidatePlan],
    assignment_to_commits: dict[str, set[str]],
    delivery_to_commits: dict[str, set[str]],
) -> None:
    for cid in commit_ids:
        plan = plans[cid]
        if isinstance(plan, RetainedCommitPlan):
            assignment_to_commits.setdefault(
                plan.receipt.delivery.attempt.assignment.assignment_id, set()
            ).add(cid)
            delivery_to_commits.setdefault(
                plan.receipt.delivery.delivery_id, set()
            ).add(cid)
        elif isinstance(plan, StepResultPlan):
            for item in plan.decision_admissions:
                assignment_to_commits.setdefault(
                    item.attempt.assignment.assignment_id, set()
                ).add(cid)
            for receipt in plan.selected_receipts:
                assignment_to_commits.setdefault(
                    receipt.delivery.attempt.assignment.assignment_id, set()
                ).add(cid)
                delivery_to_commits.setdefault(receipt.delivery.delivery_id, set()).add(
                    cid
                )


def _pin_projection(snapshot: DeltaSnapshot) -> _PinnedProjection:
    anchors = snapshot._local_anchors
    if anchors is None:
        msg = "Pinned projection requires local Delta anchors"
        raise StoreIntegrityError(msg)
    active_stats: list[tuple[str, StatStamp]] = []
    for item in snapshot.files:
        rel = _relative_path(item.path)
        st = _stat_regular_file(os.path.join(anchors.table_real, *rel.split("/")))
        if st is None:
            msg = "Pinned projection file disappeared during verification"
            raise StoreIntegrityError(msg)
        active_stats.append((item.path, st))
    return _PinnedProjection(
        table_real=anchors.table_real,
        table_id=snapshot.table_id,
        v0_stat=anchors.v0_stat,
        version_log_stat=anchors.version_log_stat,
        last_checkpoint_stat=anchors.last_checkpoint_stat,
        checkpoint_stats=anchors.checkpoint_stats,
        active_file_stats=tuple(active_stats),
    )


def _group_steps_frame(
    frame: pl.DataFrame,
    by_step: dict[str, list[pl.DataFrame]],
    by_owner: dict[str, list[pl.DataFrame]],
) -> None:
    if frame.is_empty():
        return
    sids = frame["step_run_id"].to_list()
    if len(sids) == 1 or len(set(sids)) == 1:
        by_step.setdefault(sids[0], []).append(frame)
    else:
        for part in frame.partition_by("step_run_id", maintain_order=True):
            by_step.setdefault(part["step_run_id"][0], []).append(part)
    owners = frame["logical_commit_id"].to_list()
    non_null = {o for o in owners if o is not None}
    if len(non_null) == 1 and None not in owners:
        by_owner.setdefault(next(iter(non_null)), []).append(frame)
    elif non_null:
        for owner in non_null:
            indices = [i for i, v in enumerate(owners) if v == owner]
            by_owner.setdefault(owner, []).append(frame[indices])
