"""Build content-selection evidence from sealed curator output memberships."""

from __future__ import annotations

import json
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from typing import TYPE_CHECKING

import polars as pl

from artisan.errors import StoreIntegrityError
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.curator_admission import CuratorAdmission
from artisan.schemas.provenance.curator_projection import (
    CuratorContentOccurrence,
    CuratorProjection,
    CuratorQueryMembership,
)
from artisan.schemas.provenance.occurrence import OccurrenceAddress, ReferenceContext
from artisan.schemas.provenance.projection import (
    AcceptedCuratorOccurrence,
    AcceptedOccurrence,
    AcceptedProducer,
    FrozenReferences,
    OccurrenceRelation,
    ProjectedOccurrence,
    RoleOccurrences,
)
from artisan.storage.core.artifact_store import ArtifactStore
from artisan.storage.core.curator_membership import metadata_read
from artisan.storage.core.curator_provenance import RetainedProjections
from artisan.storage.core.curator_view import CuratorView, capture_curator_view
from artisan.storage.core.stored_content import read_stored_content
from artisan.storage.core.table_schemas import get_schema
from artisan.storage.io.accepted_unit import ResultSelection
from artisan.storage.io.bounded_evidence import DiskTable
from artisan.storage.io.curator_plan import CuratorCommitPlan
from artisan.storage.io.projection_reads import ProjectionReads
from artisan.storage.io.retained_plan import RetainedCommitPlan

if TYPE_CHECKING:
    from artisan.storage.io.retained_commit import RetainedCommitter


def visible_sources(
    projections: RetainedProjections,
    curator_plans: Sequence[CuratorCommitPlan],
    reused: Iterable[ResultSelection],
) -> dict[str, tuple[AcceptedProducer, ...]]:
    """Index actual accepted public/support memberships by their content IDs.

    This index supports the curator's explicit content aggregation. Scientific
    consumers must continue to use exact occurrence selection instead.
    """
    found: dict[str, set[AcceptedProducer]] = {}
    accepted = [
        ResultSelection(receipt.delivery.attempt.assignment, receipt)
        for receipt, _ in projections.values()
    ]
    for unit in (*accepted, *reused):
        _, projection = projections[unit.receipt.delivery.delivery_id]
        selected = set(projection.support) | {
            address for role in projection.exports for address in role.occurrences
        }
        for item in projection.occurrences:
            if item.address in selected:
                found.setdefault(item.artifact_id, set()).add(
                    unit.reference(item.address)
                )
    for plan in curator_plans:
        for member in plan.projection.occurrences:
            found.setdefault(member.occurrence.artifact_id, set()).add(
                AcceptedCuratorOccurrence(
                    step_run_id=plan.step_run_id,
                    plan_digest=plan.plan_digest,
                    address=member.occurrence.address,
                )
            )
    return {
        artifact_id: _ordered(producers) for artifact_id, producers in found.items()
    }


def _ordered(producers: Iterable[AcceptedProducer]) -> tuple[AcceptedProducer, ...]:
    return tuple(sorted(set(producers), key=lambda item: item.model_dump_json()))


class _Content:
    """Hydrate only selected content, releasing transient models between uses."""

    def __init__(self, view: CuratorView, tables: Mapping[str, DiskTable]) -> None:
        self.view = view
        self.tables = tables
        self.store = ArtifactStore(
            view.committer.delta_root,
            fs=view.committer.fs,
            storage_options=view.committer.storage_options,
            files_root=view.committer.files_root,
            _view=view,
        )
        index = pl.concat(
            [
                view.scan(TablePath.ARTIFACT_INDEX)
                .select("artifact_id", "artifact_type")
                .collect(),
                self.frame(TablePath.ARTIFACT_INDEX).select(
                    "artifact_id", "artifact_type"
                ),
            ]
        ).unique()
        if index["artifact_id"].n_unique() != index.height:
            msg = "Curator staged content has conflicting registered types"
            raise StoreIntegrityError(msg)
        self.types = dict(index.iter_rows())

    def frame(self, table: TablePath) -> pl.DataFrame:
        candidate = self.tables.get(table.value)
        return (
            _collect(candidate) if candidate else pl.DataFrame(schema=get_schema(table))
        )

    def artifact(self, artifact_id: str) -> Artifact:
        kind = self.types[artifact_id]
        path = ArtifactTypeDef.get_table_path(kind)
        staged = self.tables.get(path)
        if staged is None or (artifact_id,) not in staged.keys:
            artifact = self.store.get_artifact(artifact_id)
            if artifact is None:
                msg = "Curator selected content is not readable in its frozen view"
                raise StoreIntegrityError(msg)
            return artifact
        frame = pl.DataFrame([staged.get_row((artifact_id,))], schema=staged.schema)
        locations = pl.concat(
            [
                self.view.scan(TablePath.ARTIFACT_LOCATIONS)
                .filter(pl.col("artifact_id") == artifact_id)
                .collect(),
                self.frame(TablePath.ARTIFACT_LOCATIONS).filter(
                    pl.col("artifact_id") == artifact_id
                ),
            ]
        )
        return self.store._hydrate_rows(kind, frame, locations)[artifact_id]


def _collect(table: DiskTable) -> pl.DataFrame:
    frames = list(table.iter_frames())
    return pl.concat(frames) if frames else pl.DataFrame(schema=table.schema)


def build_curator_projection(
    admission: CuratorAdmission, view: CuratorView, tables: Mapping[str, DiskTable]
) -> CuratorProjection:
    """Preserve ID deduplication, source sets, direct queries and required closure."""
    if admission.view != view.snapshot:
        msg = "Curator projection must use exactly its admitted store view"
        raise StoreIntegrityError(msg)
    content = _Content(view, tables)
    edges = content.frame(TablePath.EXECUTION_EDGES).filter(
        pl.col("direction") == "output"
    )
    outputs = {
        group["role"][0]: tuple(sorted(set(group["artifact_id"])))
        for group in edges.partition_by("role")
    }
    terminal = content.frame(TablePath.STEPS).row(0, named=True)
    declared = json.loads(terminal["output_roles_json"])
    if not set(outputs) <= set(declared):
        msg = "Curator sealed output roles differ from its terminal contract"
        raise StoreIntegrityError(msg)
    for role in declared:
        outputs.setdefault(role, ())
    authored = content.frame(TablePath.ARTIFACT_EDGES)
    lineage = {
        (source, target)
        for source, target in authored.select(
            "source_artifact_id", "target_artifact_id"
        ).iter_rows()
        if source != target
    }
    selected = {artifact_id for members in outputs.values() for artifact_id in members}
    selected.update(artifact_id for pair in lineage for artifact_id in pair)
    if not selected <= content.types.keys():
        msg = "Curator membership contains absent content"
        raise StoreIntegrityError(msg)
    direct = pl.concat([view.artifact_edges(direct=True).collect(), authored]).unique()
    queries = _queries(outputs, direct)
    selected.update(
        artifact_id for members in queries.values() for artifact_id in members
    )
    projections = _admitted_projections(view, admission)
    curator_plans = _admitted_curator_plans(view, admission)
    captures = _reference_closure(
        content,
        selected,
        direct,
        admission,
        _reference_evidence(projections, curator_plans),
    )
    addresses = {
        artifact_id: OccurrenceAddress(
            invocation_id=admission.record.step_run_id, role="content", index=index
        )
        for index, artifact_id in enumerate(sorted(selected))
    }
    sources = visible_sources(
        projections, curator_plans, metadata_read(view).reused_units.values()
    )
    supplied: dict[str, set[AcceptedProducer]] = {}
    for role in admission.inputs:
        for member in role.members:
            supplied.setdefault(member.artifact_id, set()).update(member.producers)
    public = {artifact_id for members in outputs.values() for artifact_id in members}
    return CuratorProjection(
        occurrences=tuple(
            CuratorContentOccurrence(
                occurrence=ProjectedOccurrence(
                    address=address,
                    artifact_id=artifact_id,
                    artifact_type=content.types[artifact_id],
                ),
                sources=_ordered(supplied.get(artifact_id, ()))
                if artifact_id in public
                else sources.get(artifact_id, ()),
            )
            for artifact_id, address in addresses.items()
        ),
        outputs=tuple(
            RoleOccurrences(
                role=role, occurrences=tuple(addresses[item] for item in outputs[role])
            )
            for role in sorted(outputs)
        ),
        queries=tuple(
            CuratorQueryMembership(
                primary=addresses[primary],
                artifact_type=kind,
                members=tuple(addresses[item] for item in members),
            )
            for (primary, kind), members in sorted(queries.items())
        ),
        references=tuple(
            FrozenReferences(
                source=addresses[source],
                members=tuple(addresses[item] for item in members),
                direct_parents=tuple(
                    addresses[item] for item in parents if item in selected
                ),
            )
            for source, (members, parents) in sorted(captures.items())
        ),
        lineage=tuple(
            OccurrenceRelation(source=addresses[source], target=addresses[target])
            for source, target in sorted(lineage)
        ),
    )


def _queries(
    outputs: dict[str, tuple[str, ...]], direct: pl.DataFrame
) -> dict[tuple[str, str], tuple[str, ...]]:
    selected = {artifact_id for members in outputs.values() for artifact_id in members}
    registered = list(ArtifactTypeDef.get_all())
    queries: dict[tuple[str, str], set[str]] = {
        (artifact_id, kind): set() for artifact_id in selected for kind in registered
    }
    for primary, kind, member in (
        direct.filter(
            pl.col("source_artifact_id").is_in(selected)
            & pl.col("target_artifact_type").is_in(registered)
        )
        .select("source_artifact_id", "target_artifact_type", "target_artifact_id")
        .iter_rows()
    ):
        queries[(primary, kind)].add(member)
    return {key: tuple(sorted(value)) for key, value in queries.items()}


def _reference_closure(
    content: _Content,
    selected: set[str],
    direct: pl.DataFrame,
    admission: CuratorAdmission,
    evidence: Mapping[str, tuple[set[str], set[str]]],
) -> dict[str, tuple[tuple[str, ...], tuple[str, ...]]]:
    """Run type policies against supplied content and genuine direct relationships."""
    candidates = set(selected) | {
        member.artifact_id for role in admission.inputs for member in role.members
    }
    candidates.update(
        artifact_id
        for association in admission.associations
        for artifact_id in association.artifact_ids
    )
    pending = list(selected)
    captured: dict[str, tuple[tuple[str, ...], tuple[str, ...]]] = {}
    while pending:
        source = pending.pop()
        definition = ArtifactTypeDef.get(content.types[source])
        if source in captured or definition.reference_policy() is None:
            continue
        members, parents = _resolve_references(
            source, content.artifact, direct, candidates, evidence
        )
        captured[source] = members, parents
        pending.extend(set(members) - selected)
        selected.update(members)
        candidates.update(members)
    return captured


def _resolve_references(
    source: str,
    read_artifact: Callable[[str], Artifact],
    direct: pl.DataFrame,
    candidates: Collection[str],
    evidence: Mapping[str, tuple[set[str], set[str]]],
) -> tuple[tuple[str, ...], tuple[str, ...]]:
    """Return the referents and direct parents of one artifact by artifact ID."""
    artifact = read_artifact(source)
    captured_members, captured_parents = evidence.get(source, (set(), set()))
    parents = tuple(
        sorted(
            set(
                direct.filter(pl.col("target_artifact_id") == source)[
                    "source_artifact_id"
                ]
            )
            | captured_parents
        )
    )
    available = {*candidates, *parents, *captured_members}
    addresses = {
        item: OccurrenceAddress(
            invocation_id="curator-policy", role="content", index=index
        )
        for index, item in enumerate(sorted(available))
    }
    references = ArtifactTypeDef.get(
        artifact.artifact_type
    ).resolve_required_references(
        artifact,
        ReferenceContext(
            {addresses[item]: read_artifact(item) for item in available},
            direct_parents=tuple(addresses[item] for item in parents),
        ),
    )
    return tuple(sorted({item.artifact_id for item in references})), parents


class StoredRelations:
    """Find by artifact ID what ordinary accepted results recorded about artifacts.

    This serves an artifact that was selected by its ID alone. The ID does not say
    which of its producers is meant, so all of them count, as they do for a curator.
    """

    def __init__(self, committer: RetainedCommitter) -> None:
        self._committer = committer
        self._artifacts: dict[str, Artifact] = {}
        with committer._read_snapshot() as read:
            view = CuratorView(
                committer, capture_curator_view(committer, _read=read), _read=read
            )
            self._direct = view.artifact_edges(direct=True).collect()
            self._evidence = _reference_evidence(
                view.projections(), _curator_plans(view, explicit=frozenset())
            )

    def artifact(self, artifact_id: str) -> Artifact:
        """Return the verified content of one stored artifact."""
        if artifact_id not in self._artifacts:
            with self._committer._read_snapshot() as read:
                types = read.stored_types({artifact_id})
                self._artifacts.update(read_stored_content(types, read))
        return self._artifacts[artifact_id]

    def associated(self, artifact_id: str, artifact_type: str) -> tuple[str, ...]:
        """Return the artifacts of one type that were derived directly from this one."""
        members = self._direct.filter(
            (pl.col("source_artifact_id") == artifact_id)
            & (pl.col("target_artifact_type") == artifact_type)
        )["target_artifact_id"]
        return tuple(sorted(set(members)))

    def references(
        self, artifact_id: str, supplied: Iterable[Artifact]
    ) -> tuple[tuple[str, ...], tuple[str, ...]]:
        """Resolve the referents and direct parents that the artifact's type requires.

        ``supplied`` holds the artifact and all others that were selected with it.

        Raises:
            ValueError: If a referent is missing or ambiguous.
        """
        given = {}
        for item in supplied:
            assert item.artifact_id is not None
            given[item.artifact_id] = item
        self._artifacts.update(given)
        return _resolve_references(
            artifact_id, self.artifact, self._direct, given.keys(), self._evidence
        )


def _admitted_projections(
    view: CuratorView, admission: CuratorAdmission
) -> RetainedProjections:
    """Include explicitly selected diagnostic sources without changing queries."""
    projections = dict(view.projections())
    explicit = {
        source.delivery_id
        for role in admission.inputs
        for member in role.members
        for source in member.producers
        if isinstance(source, AcceptedOccurrence)
    }
    missing = explicit - projections.keys()
    diagnostics = [
        plan
        for row in view.controls.iter_rows(named=True)
        if isinstance(plan := view.committer._control_plan(row), RetainedCommitPlan)
        and plan.receipt.delivery.delivery_id in missing
    ]
    reads = ProjectionReads(diagnostics, view.committer, view.controls)
    for plan in diagnostics:
        projections[plan.receipt.delivery.delivery_id] = (
            plan.receipt,
            reads.projection(plan, admission.view),
        )
    return projections


def _reference_evidence(
    projections: RetainedProjections, curator_plans: Sequence[CuratorCommitPlan]
) -> dict[str, tuple[set[str], set[str]]]:
    """Read prior hard-reference context without turning it into query edges."""
    evidence: dict[str, tuple[set[str], set[str]]] = {}
    for _, projection in projections.values():
        ids = {item.address: item.artifact_id for item in projection.occurrences}
        for reference in projection.references:
            members, parents = evidence.setdefault(
                ids[reference.source], (set(), set())
            )
            members.add(ids[reference.target])
            parents.update(
                ids[edge.source]
                for edge in projection.associations
                if edge.target == reference.source
            )
        _add_captured_references(evidence, ids, projection.frozen_context.references)
    for plan in curator_plans:
        ids = {
            item.occurrence.address: item.occurrence.artifact_id
            for item in plan.projection.occurrences
        }
        _add_captured_references(evidence, ids, plan.projection.references)
    return evidence


def _admitted_curator_plans(
    view: CuratorView, admission: CuratorAdmission
) -> tuple[CuratorCommitPlan, ...]:
    explicit = {
        f"step_result:{source.step_run_id}"
        for role in admission.inputs
        for member in role.members
        for source in member.producers
        if isinstance(source, AcceptedCuratorOccurrence)
    }
    return _curator_plans(view, explicit=explicit)


def _curator_plans(
    view: CuratorView, *, explicit: Collection[str]
) -> tuple[CuratorCommitPlan, ...]:
    excluded = set(view.diagnostic_curator_owners()).difference(explicit)
    plans = (
        view.committer._control_plan(row)
        for row in view.controls.filter(
            pl.col("commit_kind") == "step_result"
        ).iter_rows(named=True)
        if row["logical_commit_id"] not in excluded
    )
    return tuple(plan for plan in plans if isinstance(plan, CuratorCommitPlan))


def _add_captured_references(
    evidence: dict[str, tuple[set[str], set[str]]],
    ids: Mapping[OccurrenceAddress, str],
    references: Iterable[FrozenReferences],
) -> None:
    for reference in references:
        members, parents = evidence.setdefault(ids[reference.source], (set(), set()))
        members.update(ids[key] for key in reference.members)
        parents.update(ids[key] for key in reference.direct_parents)
