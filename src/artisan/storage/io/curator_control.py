"""Verify curator source ownership within one fresh logical-control proof."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from collections.abc import Set as AbstractSet
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

import polars as pl

from artisan.errors import StoreIntegrityError
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.curator_admission import CuratorAdmission
from artisan.schemas.provenance.projection import (
    AcceptedCuratorOccurrence,
    AcceptedProducer,
    BoundaryProjection,
    ProjectedOccurrence,
)
from artisan.storage.cache.curator_identity import (
    curator_cache_eligible,
    curator_proof_binds_admission,
    reusable_curator_cache_key,
    reusable_curator_proof,
)
from artisan.storage.core.committed_scan import verify_plan_effect
from artisan.storage.core.projection_schemas import PROJECTION_TABLES
from artisan.storage.io.curator_admission import (
    curator_admission_path,
    read_curator_admission,
)
from artisan.storage.io.curator_plan import CuratorCommitPlan, CuratorPlan
from artisan.storage.io.curator_reuse_plan import CuratorReusePlan
from artisan.storage.io.input_registration_plan import InputRegistrationPlan
from artisan.storage.io.logical_control import control_for
from artisan.storage.io.projection_encoding import decode_projection
from artisan.storage.io.retained_plan import RetainedCommitPlan
from artisan.storage.io.step_result_plan import StepResultPlan

if TYPE_CHECKING:
    from artisan.storage.io.delta_files import DeltaSnapshot
    from artisan.storage.io.retained_commit import RetainedCommitter
    from artisan.storage.io.retained_read import RetainedReadSnapshot

type CandidatePlan = (
    RetainedCommitPlan | StepResultPlan | CuratorPlan | InputRegistrationPlan
)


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
    _verify_inputs(admission, owners, {}, committer, controls, _read=_read)


def _verify_inputs(
    admission: CuratorAdmission,
    owners: Mapping[str, CandidatePlan],
    projections: dict[tuple[str, str], BoundaryProjection],
    committer: RetainedCommitter,
    controls: pl.DataFrame,
    *,
    _read: RetainedReadSnapshot | None = None,
    _snapshots: dict[tuple[str, int], DeltaSnapshot] | None = None,
) -> None:
    for role in admission.inputs:
        for member in role.members:
            for source in member.producers:
                _verify_source(
                    source,
                    ProjectedOccurrence(
                        address=source.address,
                        artifact_id=member.artifact_id,
                        artifact_type=member.artifact_type,
                    ),
                    admission,
                    owners,
                    projections,
                    committer,
                    controls,
                    _read=_read,
                    _snapshots=_snapshots,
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
    projections: dict[tuple[str, str], BoundaryProjection] = {}
    snapshots: dict[tuple[str, int], DeltaSnapshot] = {}
    admission_paths: dict[str, tuple[str, ...]] = {}
    for plan in curator_plans:
        cid = plan.logical_commit_id
        if target_ids is not None and cid not in target_ids:
            continue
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
            _verify_inputs(
                admission,
                owners,
                projections,
                committer,
                controls,
                _snapshots=snapshots,
            )
        else:
            for item in plan.projection.occurrences:
                for source in item.sources:
                    _verify_source(
                        source,
                        item.occurrence,
                        admission,
                        owners,
                        projections,
                        committer,
                        controls,
                        _snapshots=snapshots,
                    )
            _verify_inputs(
                admission,
                owners,
                projections,
                committer,
                controls,
                _snapshots=snapshots,
            )
        admission_paths[cid] = tuple(dict.fromkeys(paths))
    return _CuratorProofMetadata(
        view_graph=merged_graph,
        admission_paths=admission_paths,
        pinned_snapshots=snapshots,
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


def _verify_source(
    source: AcceptedProducer,
    expected: ProjectedOccurrence,
    admission: CuratorAdmission,
    owners: Mapping[str, CandidatePlan],
    projections: dict[tuple[str, str], BoundaryProjection],
    committer: RetainedCommitter,
    controls: pl.DataFrame,
    *,
    _read: RetainedReadSnapshot | None = None,
    _snapshots: dict[tuple[str, int], DeltaSnapshot] | None = None,
) -> None:
    captured = {item.logical_commit_id: item for item in admission.view.controls}
    selected = None
    if isinstance(source, AcceptedCuratorOccurrence):
        plan = owners.get(f"step_result:{source.step_run_id}")
        if (
            isinstance(plan, CuratorCommitPlan)
            and plan.plan_digest == source.plan_digest
            and plan.logical_commit_id in captured
        ):
            selected = next(
                (
                    item.occurrence
                    for item in plan.projection.occurrences
                    if item.occurrence.address == source.address
                ),
                None,
            )
    else:
        plan = next(
            (
                item
                for item in owners.values()
                if isinstance(item, RetainedCommitPlan)
                and item.receipt.delivery.delivery_id == source.delivery_id
            ),
            None,
        )
        if (
            isinstance(plan, RetainedCommitPlan)
            and plan.receipt.seal_digest == source.seal_digest
            and plan.logical_commit_id in captured
        ):
            key = admission.view.digest, source.delivery_id
            if key not in projections:
                projections[key] = _retained_projection(
                    plan,
                    admission,
                    committer,
                    controls,
                    _read=_read,
                    _snapshots=_snapshots,
                )
            selected = next(
                (
                    item
                    for item in projections[key].occurrences
                    if item.address == source.address
                ),
                None,
            )
    if selected is None or (selected.artifact_id, selected.artifact_type) != (
        expected.artifact_id,
        expected.artifact_type,
    ):
        msg = "Curator content source is absent from its admitted completed view"
        raise StoreIntegrityError(msg)


def _retained_projection(
    plan: RetainedCommitPlan,
    admission: CuratorAdmission,
    committer: RetainedCommitter,
    controls: pl.DataFrame,
    *,
    _read: RetainedReadSnapshot | None = None,
    _snapshots: dict[tuple[str, int], DeltaSnapshot] | None = None,
) -> BoundaryProjection:
    tables = {}
    for table in PROJECTION_TABLES:
        version = admission.view.table(table.table_path)
        if version is None:
            msg = "Curator source has no captured projection version"
            raise StoreIntegrityError(msg)
        if _read is not None:
            snapshot = _read.snapshot(table.table_path, version=version.version)
        elif _snapshots is not None:
            snap_key = (table.table_path, version.version)
            cached = _snapshots.get(snap_key)
            if cached is None:
                cached = committer._table_snapshot(
                    table.table_path, version=version.version
                )
                _snapshots[snap_key] = cached
            snapshot = cached
        else:
            snapshot = committer._table_snapshot(
                table.table_path, version=version.version
            )
        frames = list(snapshot.iter_frames())
        physical = pl.concat(frames) if frames else pl.DataFrame(schema=snapshot.schema)
        verify_plan_effect(plan, table.table_path, physical, controls)
        tables[table.name] = physical.filter(
            pl.col("logical_commit_id") == plan.logical_commit_id
        ).drop("logical_commit_id")
    return decode_projection(tables, delivery=plan.receipt.delivery)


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
