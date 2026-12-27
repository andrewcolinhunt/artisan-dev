"""Fresh, call-owned evidence for finite accepted-result reads."""

from __future__ import annotations

from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import TYPE_CHECKING, Any

import polars as pl

from artisan.errors import StoreIntegrityError
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.assignment import SealedDelivery
from artisan.schemas.provenance.occurrence import OccurrenceAddress
from artisan.schemas.provenance.projection import (
    AcceptedCuratorOccurrence,
    AcceptedOccurrence,
    AcceptedProducer,
    BoundaryProjection,
    ProjectedOccurrence,
)
from artisan.storage.core.committed_scan import (
    TableKeyIndex,
    _visibility_expression,
    scan_plan_keys,
    verify_snapshot_effect,
)
from artisan.storage.core.projection_schemas import PROJECTION_TABLES
from artisan.storage.io.curator_control import CandidatePlan
from artisan.storage.io.curator_plan import CuratorCommitPlan
from artisan.storage.io.delta_files import DeltaSnapshot
from artisan.storage.io.logical_control import control_for
from artisan.storage.io.projection_encoding import decode_projection
from artisan.storage.io.retained_effects import read_retained_plan
from artisan.storage.io.retained_plan import RetainedCommitPlan

if TYPE_CHECKING:
    from artisan.storage.io.retained_commit import RetainedCommitter


@dataclass(frozen=True)
class RetainedControlProof:
    """Control plans whose admission, winner and global UUID checks have passed."""

    controls: pl.DataFrame
    plans: Mapping[str, CandidatePlan]
    control_snapshot: DeltaSnapshot | None = None
    fresh_plans: frozenset[str] = frozenset()
    curator_view_graph: Mapping[str, frozenset[str]] = field(
        default_factory=lambda: MappingProxyType({})
    )
    use_watermark: bool = True
    sequence: int | None = None


class RetainedReadSnapshot:
    """One read's fixed table versions, never retained on the committer or reader.

    The owning committer constructs this only after validating fresh controls and
    holds its write lock until the read returns. Files are still read through the
    bounded snapshot/effect verifier. Only selected single-row metadata is retained,
    never whole table payloads.
    """

    def __init__(
        self,
        committer: RetainedCommitter,
        proof: RetainedControlProof,
        check_cancelled: Callable[[], None] | None = None,
    ) -> None:
        self.committer = committer
        self.check_cancelled = check_cancelled or (lambda: None)
        self.controls = proof.controls
        self.sequence = proof.sequence
        self._plans = proof.plans
        self._fresh_plans = proof.fresh_plans
        self.curator_view_graph = proof.curator_view_graph
        self._use_watermark = proof.use_watermark
        self._snapshots: dict[tuple[str, int | None], DeltaSnapshot] = {}
        control_snapshot = proof.control_snapshot
        if control_snapshot is not None:
            path = TablePath.LOGICAL_COMMITS.value
            self._snapshots[path, None] = control_snapshot
            self._snapshots[path, control_snapshot.version] = control_snapshot
        self._effects: set[tuple[str, str, int]] = set()
        self._effect_rows: dict[tuple[str, str, int], dict[str, Any]] = {}
        self._verified: set[SealedDelivery] = set()
        self._projections: dict[SealedDelivery, BoundaryProjection] = {}
        self._producers: dict[
            tuple[str, str], dict[OccurrenceAddress, ProjectedOccurrence]
        ] = {}
        self._recorded: dict[
            tuple[str, str], dict[OccurrenceAddress, ProjectedOccurrence]
        ] = {}

    def require_committer(self, committer: RetainedCommitter) -> None:
        """Reject reuse of this private proof through another store binding."""
        if committer is not self.committer:
            msg = "Read proof belongs to another store binding"
            raise StoreIntegrityError(msg)

    def control_plans(self) -> tuple[CandidatePlan, ...]:
        """Return this read's already verified planned and completed owners."""
        return tuple(self._plans.values())

    def selected_control_plan(self, owner: str) -> CandidatePlan | None:
        """Find the captured plan for a logical owner at any control state."""
        return self._plans.get(owner)

    def snapshot(self, table_path: str, *, version: int | None = None) -> DeltaSnapshot:
        """Open each physical table once at one Delta version for this call."""
        key = table_path, version
        if key not in self._snapshots:
            snapshot = (
                self.committer._snapshot(table_path)
                if version is None
                else self.committer._table_snapshot(
                    table_path, version=version, allow_log_advance=self._use_watermark
                )
            )
            if not self._use_watermark:
                snapshot._key_index = None
            captured_key = table_path, snapshot.version
            opened = self._snapshots.setdefault(captured_key, snapshot)
            if opened._key_index is None:
                opened._key_index = snapshot._key_index
            self._snapshots[key] = opened
        return self._snapshots[key]

    def verify_effect(
        self, plan: CandidatePlan, table_path: str, *, version: int | None = None
    ) -> DeltaSnapshot:
        """Verify each exact completed owner/table effect once at its fixed version."""
        if self.completed_control_plan(plan.logical_commit_id) != plan:
            msg = "Effect differs from its validated immutable owner plan"
            raise StoreIntegrityError(msg)
        snapshot = self.snapshot(table_path, version=version)
        key = plan.logical_commit_id, table_path, snapshot.version
        if key not in self._effects:
            verify_snapshot_effect(plan, table_path, snapshot, self.controls)
            self._effects.add(key)
        return snapshot

    def effect_row(self, plan: CandidatePlan, table_path: str) -> dict[str, Any]:
        """Read one verified execution/terminal row once without caching tables."""
        snapshot = self.verify_effect(plan, table_path)
        key = plan.logical_commit_id, table_path, snapshot.version
        if key not in self._effect_rows:
            table = plan.table(table_path)
            if table is None or table.row_count != 1:
                msg = "Complete execution/terminal effect requires one exact row"
                raise StoreIntegrityError(msg)
            selected = scan_plan_keys(plan, table, snapshot, self.controls)
            rows = [
                row
                for frame in snapshot.iter_frames(rows_by_file=selected.matched)
                for row in frame.iter_rows(named=True)
            ]
            if len(rows) != 1:
                msg = "Complete execution/terminal effect requires one exact row"
                raise StoreIntegrityError(msg)
            self._effect_rows[key] = rows[0]
        return dict(self._effect_rows[key])

    def verified_plan(self, receipt: SealedDelivery) -> RetainedCommitPlan:
        """Require the exact proven receipt and verify every effect and carrier."""
        receipt = SealedDelivery.model_validate(receipt)
        owner = f"retained_result:{receipt.delivery.attempt.assignment.assignment_id}"
        plan = self.completed_control_plan(owner)
        if not isinstance(plan, RetainedCommitPlan) or plan.receipt != receipt:
            msg = "Accepted delivery has no matching immutable control plan"
            raise StoreIntegrityError(msg)
        if receipt not in self._verified:
            if owner not in self._fresh_plans:
                fresh = read_retained_plan(
                    self.committer.delta_root,
                    receipt.delivery.attempt.assignment,
                    self.committer.fs,
                )
                if fresh != plan:
                    msg = "Accepted delivery has no matching immutable control plan"
                    raise StoreIntegrityError(msg)
            self.committer._verify_complete_effects(
                plan, self.controls, read_snapshot=self.snapshot
            )
            self._verified.add(receipt)
        return plan

    def producer_occurrence(
        self, producer: AcceptedProducer
    ) -> ProjectedOccurrence | None:
        """Find one exact occurrence, verifying its complete producer once per read."""
        owner = _producer_owner(producer)
        if owner not in self._producers:
            self.check_cancelled()
            self._producers[owner] = {
                item.address: item for item in self._verified_occurrences(producer)
            }
        return self._producers[owner].get(producer.address)

    def require_stored(self, boundary: BoundaryProjection) -> None:
        """Match inputs by reference to recorded metadata, without reading content.

        Every artifact must have a committed row of its type, and every entry that
        names a producer must match that producer's accepted output. Only
        ``require_stored_content`` detects content that has changed since.
        """
        types = {item.artifact_id: item.artifact_type for item in boundary.occurrences}
        if self.stored_types(types.keys()) != types:
            msg = "Admitted input type differs from the stored artifact"
            raise StoreIntegrityError(msg)
        occurrences = {item.address: item for item in boundary.occurrences}
        for entry in boundary.input_attribution:
            if entry.producer is None:
                continue
            recorded = self.recorded_occurrence(entry.producer)
            item = occurrences[entry.boundary]
            if (recorded.artifact_id, recorded.artifact_type) != (
                item.artifact_id,
                item.artifact_type,
            ):
                msg = "Admitted input differs from its accepted producer output"
                raise StoreIntegrityError(msg)

    def require_stored_content(self, boundary: BoundaryProjection) -> None:
        """Verify the content of inputs by reference, in bounded memory.

        This reads all of it. It belongs where a result is accepted, completed
        after an interruption, or selected for reuse.
        """
        from artisan.storage.core.stored_content import verify_stored_content

        verify_stored_content(
            {item.artifact_id: item.artifact_type for item in boundary.occurrences},
            self,
        )

    def stored_types(self, artifact_ids: Collection[str]) -> dict[str, str]:
        """Return the type of each committed artifact, or raise if one is missing."""
        if not artifact_ids:
            return {}
        rows = self._committed_keys(TablePath.ARTIFACT_INDEX.value, artifact_ids)
        types = dict(rows.select("artifact_id", "artifact_type").iter_rows())
        stored: set[str] = set()
        for kind in set(types.values()):
            table_path = ArtifactTypeDef.get_table_path(kind)
            members = [key for key, value in types.items() if value == kind]
            stored.update(self._committed_keys(table_path, members)["artifact_id"])
        missing = sorted(set(artifact_ids) - stored)
        if missing:
            msg = f"Artifacts are not in this store: {missing[:3]}"
            raise StoreIntegrityError(msg)
        return types

    def _committed_keys(
        self, table_path: str, artifact_ids: Collection[str]
    ) -> pl.DataFrame:
        columns = ["artifact_id"]
        if table_path == TablePath.ARTIFACT_INDEX.value:
            columns.append("artifact_type")
        return (
            pl.scan_delta(self.snapshot(table_path).delta)
            .filter(
                pl.col("artifact_id").is_in(list(artifact_ids)),
                _visibility_expression(table_path, self.controls),
            )
            .select(columns)
            .collect()
        )

    def recorded_occurrence(self, producer: AcceptedProducer) -> ProjectedOccurrence:
        """Find one accepted output from its records, without reading its content."""
        owner = _producer_owner(producer)
        if owner not in self._recorded:
            self.check_cancelled()
            self._recorded[owner] = {
                item.address: item for item in self._recorded_occurrences(producer)
            }
        if producer.address not in self._recorded[owner]:
            msg = "Selected producer has no such accepted output"
            raise StoreIntegrityError(msg)
        return self._recorded[owner][producer.address]

    def _recorded_occurrences(
        self, producer: AcceptedProducer
    ) -> tuple[ProjectedOccurrence, ...]:
        if isinstance(producer, AcceptedCuratorOccurrence):
            from artisan.storage.core.curator_reader import CuratorReader

            plan = CuratorReader(self.committer)._metadata(
                producer.step_run_id, producer.plan_digest, self
            )
            if not isinstance(plan, CuratorCommitPlan):
                msg = "Selected curator producer did not execute its result"
                raise StoreIntegrityError(msg)
            return tuple(item.occurrence for item in plan.projection.occurrences)
        return self.projection_metadata(self._producer_receipt(producer)).occurrences

    def _producer_receipt(self, producer: AcceptedOccurrence) -> SealedDelivery:
        receipt = self.plan_for_delivery(producer.delivery_id).receipt
        if receipt.seal_digest != producer.seal_digest:
            msg = "Selected producer has another complete seal"
            raise StoreIntegrityError(msg)
        return receipt

    def _verified_occurrences(
        self, producer: AcceptedProducer
    ) -> tuple[ProjectedOccurrence, ...]:
        if isinstance(producer, AcceptedCuratorOccurrence):
            from artisan.storage.core.curator_reader import CuratorReader

            result = CuratorReader(self.committer)._read(producer, self)
            registered = ArtifactTypeDef.get_all()
            return tuple(
                item.occurrence
                for item in result.projection.occurrences
                if item.occurrence.artifact_type in registered
            )
        return self.projection(self._producer_receipt(producer)).occurrences

    def plan_for_delivery(self, delivery_id: str) -> RetainedCommitPlan:
        """Resolve exact completed ownership without treating metadata as payload proof."""
        plans = [
            plan
            for plan in self._plans.values()
            if isinstance(plan, RetainedCommitPlan)
            and plan.receipt.delivery.delivery_id == delivery_id
        ]
        if len(plans) != 1:
            msg = "Selected producer delivery has no unique completed controller plan"
            raise StoreIntegrityError(msg)
        plan = plans[0]
        self.completed_control_plan(plan.logical_commit_id)
        return plan

    def completed_control_plan(self, owner: str) -> CandidatePlan:
        """Return validated completion metadata, without proving content availability."""
        plan = self.selected_control_plan(owner)
        if plan is None:
            msg = "Accepted metadata has no matching immutable control plan"
            raise StoreIntegrityError(msg)
        control = control_for(plan, self.controls)
        if control is None or control["state"] != "complete":
            msg = "Accepted metadata has no completed control"
            raise StoreIntegrityError(msg)
        return plan

    def projection(self, receipt: SealedDelivery) -> BoundaryProjection:
        """Decode exact occurrences from the same versions whose effects passed."""
        self.verified_plan(receipt)
        return self.projection_metadata(receipt)

    def projection_metadata(self, receipt: SealedDelivery) -> BoundaryProjection:
        """Verify occurrence metadata only; never mark payloads or carriers verified."""
        receipt = SealedDelivery.model_validate(receipt)
        owner = f"retained_result:{receipt.delivery.attempt.assignment.assignment_id}"
        plan = self.completed_control_plan(owner)
        if not isinstance(plan, RetainedCommitPlan) or plan.receipt != receipt:
            msg = "Accepted delivery has no matching immutable control plan"
            raise StoreIntegrityError(msg)
        if receipt not in self._projections:
            tables = {}
            for table in PROJECTION_TABLES:
                snapshot = self.snapshot(table.table_path)
                if receipt not in self._verified:
                    verify_snapshot_effect(
                        plan,
                        table.table_path,
                        snapshot,
                        self.controls,
                    )
                frames: list[pl.DataFrame] = []
                index = getattr(snapshot, "_key_index", None)
                rows_by_file = (
                    index.owner_positions(
                        snapshot, table.table_path, plan.logical_commit_id
                    )
                    if isinstance(index, TableKeyIndex)
                    else None
                )
                row_iter = (
                    ()
                    if rows_by_file == {}
                    else snapshot.iter_frames(rows_by_file=rows_by_file)
                )
                for frame in row_iter:
                    if frame.is_empty():
                        continue
                    owners = frame["logical_commit_id"].to_list()
                    indices = [
                        i
                        for i, value in enumerate(owners)
                        if value == plan.logical_commit_id
                    ]
                    if not indices:
                        continue
                    selected = frame[indices]
                    selected.drop_in_place("logical_commit_id")
                    frames.append(selected)
                tables[table.name] = (
                    pl.concat(frames)
                    if frames
                    else pl.DataFrame(schema=dict(table.schema))
                )
            self._projections[receipt] = decode_projection(
                tables, delivery=receipt.delivery
            )
        return self._projections[receipt]


def _producer_owner(producer: AcceptedProducer) -> tuple[str, str]:
    if isinstance(producer, AcceptedCuratorOccurrence):
        return producer.step_run_id, producer.plan_digest
    return producer.delivery_id, producer.seal_digest
