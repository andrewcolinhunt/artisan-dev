"""Fresh, call-owned evidence for finite accepted-result reads."""

from __future__ import annotations

from collections.abc import Callable, Collection, Iterator, Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import TYPE_CHECKING, Any

import polars as pl

from artisan.errors import StoreIntegrityError
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.assignment import AssignmentIdentity, SealedDelivery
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
from artisan.storage.io.accepted_unit import AcceptedUnit
from artisan.storage.io.curator_control import CandidatePlan
from artisan.storage.io.curator_plan import CuratorCommitPlan
from artisan.storage.io.delta_files import DeltaSnapshot
from artisan.storage.io.logical_control import control_for
from artisan.storage.io.projection_encoding import decode_projection
from artisan.storage.io.retained_effects import read_retained_plan
from artisan.storage.io.retained_plan import RetainedCommitPlan
from artisan.storage.io.step_result_plan import (
    CurrentStepUnits,
    StepResultPlan,
    WholeStepReuse,
)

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
            tuple[Any, ...], dict[OccurrenceAddress, ProjectedOccurrence]
        ] = {}
        self._recorded: dict[
            tuple[Any, ...], dict[OccurrenceAddress, ProjectedOccurrence]
        ] = {}
        self._computing_units: Mapping[str, AcceptedUnit] | None = None
        self._reused_units: Mapping[AssignmentIdentity, AcceptedUnit] | None = None
        self._input_producers: dict[
            AssignmentIdentity, Mapping[OccurrenceAddress, AcceptedProducer | None]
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

    def accepted_plan(self, receipt: SealedDelivery) -> RetainedCommitPlan:
        """Return the completed plan of exactly this receipt."""
        owner = f"retained_result:{receipt.delivery.attempt.assignment.assignment_id}"
        plan = self.completed_control_plan(owner)
        if not isinstance(plan, RetainedCommitPlan) or plan.receipt != receipt:
            msg = "Accepted delivery has no matching immutable control plan"
            raise StoreIntegrityError(msg)
        return plan

    def verified_plan(self, receipt: SealedDelivery) -> RetainedCommitPlan:
        """Require the exact proven receipt and verify every effect and carrier."""
        receipt = SealedDelivery.model_validate(receipt)
        plan = self.accepted_plan(receipt)
        if receipt not in self._verified:
            if plan.logical_commit_id not in self._fresh_plans:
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
        return self.projection_metadata(
            self.accepted_unit(producer).receipt
        ).occurrences

    def accepted_unit(self, producer: AcceptedOccurrence) -> AcceptedUnit:
        """Find the unit that an output names, and require it to hold that result."""
        unit = self.computing_units.get(producer.delivery_id)
        if unit is None or unit.assignment != producer.accepted_by:
            unit = self.reused_units.get(producer.accepted_by)
        if unit is None or unit.reference(producer.address) != producer:
            msg = "Selected producer names a unit that did not accept its result"
            raise StoreIntegrityError(msg)
        return unit

    @property
    def computing_units(self) -> Mapping[str, AcceptedUnit]:
        """The unit that computed each completed delivery, replays included."""
        if self._computing_units is None:
            self._computing_units = {
                plan.receipt.delivery.delivery_id: AcceptedUnit(
                    plan.receipt.delivery.attempt.assignment,
                    plan.receipt,
                    plan.step_number,
                    plan.admission,
                    plan.admission,
                )
                for plan in self._completed("retained_result")
                if isinstance(plan, RetainedCommitPlan)
            }
        return self._computing_units

    @property
    def reused_units(self) -> Mapping[AssignmentIdentity, AcceptedUnit]:
        """Units of completed steps that accepted another unit's result."""
        if self._reused_units is None:
            self._reused_units = {
                unit.assignment: unit
                for plan in self._completed("step_result")
                if isinstance(plan, StepResultPlan)
                for unit in self.accepted_units(plan)
                if unit.admission != unit.computed_from
            }
        return self._reused_units

    def accepted_units(self, plan: StepResultPlan) -> tuple[AcceptedUnit, ...]:
        """List a step's successful units in order, reused ones included."""
        source: CandidatePlan = plan
        if isinstance(plan.selection, WholeStepReuse):
            source = self.completed_control_plan(
                f"step_result:{plan.selection.source_step_run_id}"
            )
        if not isinstance(source, StepResultPlan) or not isinstance(
            source.selection, CurrentStepUnits
        ):
            msg = "Whole-step reuse must name a step that lists its own units"
            raise StoreIntegrityError(msg)
        units = []
        for admission, selected in zip(
            plan.decision_admissions, source.selection.units, strict=True
        ):
            if selected.receipt is None:
                continue
            computed = self.computing_units.get(selected.receipt.delivery.delivery_id)
            if computed is None or computed.receipt != selected.receipt:
                msg = "A step selects a result that is not completed"
                raise StoreIntegrityError(msg)
            units.append(
                AcceptedUnit(
                    admission.attempt.assignment,
                    selected.receipt,
                    plan.step_number,
                    admission,
                    computed.admission,
                )
            )
        return tuple(units)

    def ordinary_units(self) -> tuple[AcceptedUnit, ...]:
        """List every accepted unit by step number, unit and age, without replays."""
        sequences = dict(
            self.controls.select("logical_commit_id", "store_sequence").iter_rows()
        )

        def order(unit: AcceptedUnit) -> tuple[int, int, int]:
            assignment = unit.assignment
            owner = f"retained_result:{assignment.assignment_id}"
            if owner not in sequences:
                owner = f"step_result:{assignment.step_run_id}"
            return unit.step_number, assignment.unit_index, sequences[owner]

        ordinary = [
            unit
            for unit in self.computing_units.values()
            if unit.receipt.delivery.attempt.replay_of_execution_run_id is None
        ]
        return tuple(sorted([*ordinary, *self.reused_units.values()], key=order))

    def input_producers(
        self, unit: AcceptedUnit
    ) -> Mapping[OccurrenceAddress, AcceptedProducer | None]:
        """Map each input that a result names to what supplied it to this unit."""
        if unit.assignment not in self._input_producers:
            self._input_producers[unit.assignment] = unit.input_producers(
                self.committer
            )
        return self._input_producers[unit.assignment]

    def _completed(self, commit_kind: str) -> Iterator[CandidatePlan]:
        for owner in self.controls.filter(
            (pl.col("state") == "complete") & (pl.col("commit_kind") == commit_kind)
        )["logical_commit_id"]:
            yield self._plans[owner]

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
        return self.projection(self.accepted_unit(producer).receipt).occurrences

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


def _producer_owner(producer: AcceptedProducer) -> tuple[Any, ...]:
    if isinstance(producer, AcceptedCuratorOccurrence):
        return producer.step_run_id, producer.plan_digest
    return producer.delivery_id, producer.seal_digest, producer.accepted_by
