"""Verify curator source ownership within one fresh logical-control proof."""

from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping, Sequence
from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from itertools import chain
from typing import TYPE_CHECKING, Any

import polars as pl

from artisan.errors import StoreIntegrityError
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.curator_admission import CuratorAdmission
from artisan.schemas.provenance.occurrence import OccurrenceAddress
from artisan.schemas.provenance.projection import (
    AcceptedCuratorOccurrence,
    AcceptedOccurrence,
    AcceptedProducer,
    ProjectedOccurrence,
)
from artisan.storage.cache.curator_identity import (
    curator_cache_eligible,
    curator_proof_binds_admission,
    reusable_curator_cache_key,
    reusable_curator_proof,
)
from artisan.storage.io.curator_admission import (
    curator_admission_path,
    read_curator_admission,
)
from artisan.storage.io.curator_plan import CuratorCommitPlan, CuratorPlan
from artisan.storage.io.curator_reuse_plan import CuratorReusePlan
from artisan.storage.io.input_registration_plan import InputRegistrationPlan
from artisan.storage.io.logical_control import control_for
from artisan.storage.io.projection_reads import ProjectionReads
from artisan.storage.io.retained_plan import RetainedCommitPlan
from artisan.storage.io.step_result_plan import (
    CurrentStepUnits,
    StepResultPlan,
    WholeStepReuse,
)

if TYPE_CHECKING:
    from artisan.storage.io.delta_files import DeltaSnapshot
    from artisan.storage.io.retained_commit import RetainedCommitter
    from artisan.storage.io.retained_read import RetainedReadSnapshot

type CandidatePlan = (
    RetainedCommitPlan | StepResultPlan | CuratorPlan | InputRegistrationPlan
)


@dataclass(frozen=True)
class _NamedSource:
    """One producer that curator evidence names, with the content it must have."""

    producer: AcceptedProducer
    artifact_id: str
    artifact_type: str


def verify_curator_inputs(
    admission: CuratorAdmission,
    committer: RetainedCommitter,
    *,
    _read: RetainedReadSnapshot | None = None,
) -> None:
    """Reject producer references outside the exact admitted view before dispatch."""
    if _read is not None:
        _read.require_committer(committer)
        controls = _read.controls
        owners: Mapping[str, CandidatePlan] = {
            plan.logical_commit_id: plan for plan in _read.control_plans()
        }
    else:
        proof = committer._control_proof()
        controls = proof.controls
        owners = proof.plans
    controls_by_id = _index_controls(controls)
    _verify_view(admission, controls, controls_by_id=controls_by_id)
    named = tuple(_input_sources(admission))
    _SourceReads(owners.values(), named, committer, controls, _read=_read).verify(
        admission, named
    )


def _input_sources(admission: CuratorAdmission) -> Iterator[_NamedSource]:
    for role in admission.inputs:
        for member in role.members:
            for source in member.producers:
                yield _NamedSource(source, member.artifact_id, member.artifact_type)


def _output_sources(plan: CuratorCommitPlan) -> Iterator[_NamedSource]:
    for item in plan.projection.occurrences:
        for source in item.sources:
            yield _NamedSource(
                source, item.occurrence.artifact_id, item.occurrence.artifact_type
            )


@dataclass(frozen=True)
class _CuratorProofMetadata:
    """Verified curator dependency graph and filesystem evidence."""

    view_graph: dict[str, frozenset[str]]
    admission_paths: dict[str, tuple[str, ...]]
    pinned_snapshots: dict[tuple[str, int], DeltaSnapshot]


def verify_curator_controls(
    committer: RetainedCommitter,
    controls: pl.DataFrame,
    plans: Sequence[CandidatePlan],
    *,
    target_ids: AbstractSet[str] | None = None,
    view_graph: Mapping[str, frozenset[str]] | None = None,
) -> None:
    """Use an acyclic prior-owner proof without recursively rereading controls."""
    _verify_curator_controls_incremental(
        committer,
        controls,
        plans,
        target_ids=target_ids,
        view_graph=view_graph,
    )


def _verify_curator_controls_incremental(
    committer: RetainedCommitter,
    controls: pl.DataFrame,
    plans: Sequence[CandidatePlan],
    *,
    target_ids: AbstractSet[str] | None = None,
    view_graph: Mapping[str, frozenset[str]] | None = None,
) -> _CuratorProofMetadata:
    owners = {plan.logical_commit_id: plan for plan in plans}
    controls_by_id = _index_controls(controls)
    curator_plans = [
        plan
        for plan in plans
        if isinstance(plan, (CuratorCommitPlan, CuratorReusePlan))
    ]
    active_ids = {plan.logical_commit_id for plan in curator_plans}
    read_ids = (
        active_ids
        if target_ids is None or view_graph is None
        else active_ids & set(target_ids)
    )
    admissions: dict[str, CuratorAdmission] = {}
    merged_graph: dict[str, frozenset[str]] = {}
    for plan in curator_plans:
        cid = plan.logical_commit_id
        if cid in read_ids or view_graph is None or cid not in view_graph:
            admission = read_curator_admission(
                plan.admission, delta_root=committer.delta_root, fs=committer.fs
            )
            admissions[cid] = admission
            merged_graph[cid] = frozenset(
                item.logical_commit_id for item in admission.view.controls
            )
        else:
            merged_graph[cid] = view_graph[cid]
    _acyclic_graph(merged_graph)
    targets = [
        plan
        for plan in curator_plans
        if target_ids is None or plan.logical_commit_id in target_ids
    ]
    named = {
        plan.logical_commit_id: (
            *(_output_sources(plan) if isinstance(plan, CuratorCommitPlan) else ()),
            *_input_sources(admissions[plan.logical_commit_id]),
        )
        for plan in targets
    }
    reads = _SourceReads(
        plans, chain.from_iterable(named.values()), committer, controls
    )
    admission_paths: dict[str, tuple[str, ...]] = {}
    for plan in targets:
        cid = plan.logical_commit_id
        admission = admissions[cid]
        if (plan.step_number, plan.effects.operation_name) != (
            admission.record.step_number,
            admission.operation_name,
        ):
            msg = "Curator plan changed its admitted operation or step number"
            raise StoreIntegrityError(msg)
        _verify_view(admission, controls, controls_by_id=controls_by_id)
        paths = [
            curator_admission_path(committer.delta_root, plan.admission.step_run_id)
        ]
        if isinstance(plan, CuratorReusePlan):
            paths.append(_verify_reuse(plan, admission, owners, controls, committer))
        reads.verify(admission, named[cid])
        admission_paths[cid] = tuple(dict.fromkeys(paths))
    return _CuratorProofMetadata(
        view_graph=merged_graph,
        admission_paths=admission_paths,
        pinned_snapshots=reads.projections.pinned_snapshots,
    )


def _index_controls(controls: pl.DataFrame) -> dict[str, list[dict[str, Any]]]:
    indexed: dict[str, list[dict[str, Any]]] = {}
    for row in controls.iter_rows(named=True):
        indexed.setdefault(row["logical_commit_id"], []).append(row)
    return indexed


def _verify_view(
    admission: CuratorAdmission,
    controls: pl.DataFrame,
    *,
    controls_by_id: Mapping[str, list[dict[str, Any]]] | None = None,
) -> None:
    indexed = _index_controls(controls) if controls_by_id is None else controls_by_id
    for captured in admission.view.controls:
        found = indexed.get(captured.logical_commit_id, ())
        if len(found) != 1:
            msg = "Curator admitted view has a missing completed owner"
            raise StoreIntegrityError(msg)
        row = found[0]
        if row["state"] != "complete" or any(
            row[name] != value for name, value in captured.model_dump().items()
        ):
            msg = "Curator admitted view changed its completed ownership"
            raise StoreIntegrityError(msg)


def _acyclic_graph(graph: Mapping[str, frozenset[str]]) -> None:
    visiting: set[str] = set()
    visited: set[str] = set()

    def visit(owner: str) -> None:
        if owner in visiting:
            msg = "Curator visibility must refer only to acyclic prior completions"
            raise StoreIntegrityError(msg)
        if owner in visited:
            return
        visiting.add(owner)
        for dep in graph.get(owner, ()):
            if dep in graph:
                visit(dep)
        visiting.remove(owner)
        visited.add(owner)

    for owner in graph:
        visit(owner)


class _SourceReads:
    """Resolve the producers that one operation's curator evidence names."""

    def __init__(
        self,
        plans: Iterable[CandidatePlan],
        named: Iterable[_NamedSource],
        committer: RetainedCommitter,
        controls: pl.DataFrame,
        *,
        _read: RetainedReadSnapshot | None = None,
    ) -> None:
        deliveries = {
            item.producer.delivery_id
            for item in named
            if isinstance(item.producer, AcceptedOccurrence)
        }
        self._creators: dict[str, RetainedCommitPlan] = {}
        self._curators: dict[tuple[str, str], CuratorCommitPlan] = {}
        self._steps: dict[str, StepResultPlan] = {}
        for plan in plans:
            if isinstance(plan, CuratorCommitPlan):
                self._curators[plan.step_run_id, plan.plan_digest] = plan
            elif isinstance(plan, StepResultPlan):
                self._steps[plan.step_run_id] = plan
            elif isinstance(plan, RetainedCommitPlan):
                delivery_id = plan.receipt.delivery.delivery_id
                if delivery_id in deliveries:
                    self._creators[delivery_id] = plan
        self.projections = ProjectionReads(
            self._creators.values(), committer, controls, _read=_read
        )

    def verify(
        self, admission: CuratorAdmission, named: Iterable[_NamedSource]
    ) -> None:
        """Require every named producer in the admitted view with its exact content."""
        visible = {item.logical_commit_id for item in admission.view.controls}
        occurrences: dict[str, dict[OccurrenceAddress, ProjectedOccurrence]] = {}
        for item in named:
            plan = self._plan(item.producer)
            selected = None
            if (
                plan is not None
                and plan.logical_commit_id in visible
                and self._accepted(item.producer, visible)
            ):
                owner = plan.logical_commit_id
                if owner not in occurrences:
                    occurrences[owner] = {
                        occurrence.address: occurrence
                        for occurrence in self._occurrences(plan, admission)
                    }
                selected = occurrences[owner].get(item.producer.address)
            if selected is None or (selected.artifact_id, selected.artifact_type) != (
                item.artifact_id,
                item.artifact_type,
            ):
                msg = (
                    "Curator content source is absent from its admitted completed view"
                )
                raise StoreIntegrityError(msg)

    def _plan(
        self, producer: AcceptedProducer
    ) -> RetainedCommitPlan | CuratorCommitPlan | None:
        if isinstance(producer, AcceptedCuratorOccurrence):
            return self._curators.get((producer.step_run_id, producer.plan_digest))
        plan = self._creators.get(producer.delivery_id)
        if plan is None or plan.receipt.seal_digest != producer.seal_digest:
            return None
        return plan

    def _accepted(self, producer: AcceptedProducer, visible: AbstractSet[str]) -> bool:
        """Return whether the unit that an output names accepted its result."""
        if isinstance(producer, AcceptedCuratorOccurrence):
            return True
        unit = producer.accepted_by
        receipt = self._creators[producer.delivery_id].receipt
        if unit == receipt.delivery.attempt.assignment:
            return True
        step = source = self._steps.get(unit.step_run_id)
        if step is None or step.logical_commit_id not in visible:
            return False
        if isinstance(step.selection, WholeStepReuse):
            source = self._steps.get(step.selection.source_step_run_id)
        return (
            source is not None
            and isinstance(source.selection, CurrentStepUnits)
            and unit.unit_index < len(source.selection.units)
            and source.selection.units[unit.unit_index].receipt == receipt
        )

    def _occurrences(
        self, plan: RetainedCommitPlan | CuratorCommitPlan, admission: CuratorAdmission
    ) -> Iterable[ProjectedOccurrence]:
        if isinstance(plan, CuratorCommitPlan):
            return (item.occurrence for item in plan.projection.occurrences)
        return self.projections.projection(plan, admission.view).occurrences


def _verify_reuse(
    plan: CuratorReusePlan,
    current: CuratorAdmission,
    owners: Mapping[str, CandidatePlan],
    controls: pl.DataFrame,
    committer: RetainedCommitter,
) -> str:
    source = owners.get(f"step_result:{plan.source.step_run_id}")
    if (
        not isinstance(source, CuratorCommitPlan)
        or source.plan_digest != plan.source.plan_digest
    ):
        msg = "Curator reuse source is not its original executed plan"
        raise StoreIntegrityError(msg)
    control = control_for(source, controls)
    execution = source.table(TablePath.EXECUTIONS.value)
    if (
        control is None
        or control["state"] != "complete"
        or execution is None
        or execution.row_keys != ((plan.source.execution_run_id,),)
    ):
        msg = "Curator reuse requires one exactly completed original execution"
        raise StoreIntegrityError(msg)
    admitted = read_curator_admission(
        source.admission, delta_root=committer.delta_root, fs=committer.fs
    )
    proof = source.cache_proof
    if (
        not reusable_curator_proof(proof, reusable_curator_cache_key(current))
        or not curator_cache_eligible(admitted)
        or not curator_proof_binds_admission(proof, admitted)
    ):
        msg = "Curator reuse source differs from its qualified current admission"
        raise StoreIntegrityError(msg)
    return curator_admission_path(committer.delta_root, source.admission.step_run_id)
