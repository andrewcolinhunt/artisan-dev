"""Exact accepted occurrences, ordered outputs and direct semantic associations."""

from __future__ import annotations

from collections.abc import Callable, Collection, Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, replace
from functools import partial
from typing import TYPE_CHECKING, cast

import polars as pl

from artisan.errors import StoreIntegrityError
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.registry import ArtifactTypeDef, unregistered_type_error
from artisan.schemas.enums import TablePath
from artisan.schemas.execution.assignment import AssignmentIdentity, SealedDelivery
from artisan.schemas.provenance.occurrence import OccurrenceAddress, OccurrenceArtifacts
from artisan.schemas.provenance.projection import (
    AcceptedCuratorOccurrence,
    AcceptedProducer,
    BoundaryProjection,
    ProjectedOccurrence,
    RoleOccurrences,
)
from artisan.storage.core.committed_scan import scan_plan_keys
from artisan.storage.io.accepted_unit import ResultSelection
from artisan.storage.io.admission import (
    CapturedAdmission,
    capture_admission,
    read_admission_record,
)
from artisan.storage.io.bounded_artifacts import BoundedArtifacts
from artisan.storage.io.bounded_io import value_size
from artisan.storage.io.curator_admission import read_curator_admission
from artisan.storage.io.curator_plan import CuratorCommitPlan
from artisan.storage.io.retained_artifacts import verified_artifact
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_plan import RetainedCommitPlan

if TYPE_CHECKING:
    from artisan.storage.core.curator_reader import AcceptedCuratorResult, CuratorReader
    from artisan.storage.io.delta_files import DeltaSnapshot
    from artisan.storage.io.retained_read import RetainedReadSnapshot


@dataclass(frozen=True)
class AcceptedArtifact:
    """Hydrated content with its exact accepted-result occurrence authority."""

    reference: AcceptedProducer
    artifact: Artifact


class StoredArtifact(AcceptedArtifact):
    """An accepted occurrence whose content is looked up when it is used.

    The lookup may read the content again. It fails if this process has not
    registered the type, or if only the records of the result were read.
    """

    def __init__(
        self, reference: AcceptedProducer, artifacts: OccurrenceArtifacts
    ) -> None:
        object.__setattr__(self, "reference", reference)
        object.__setattr__(self, "_artifacts", artifacts)

    @property
    def artifact(self) -> Artifact:
        """Return the content."""
        return self._result_artifacts[self.reference.address]

    @property
    def identity(self) -> tuple[str, str]:
        """Return the artifact's ID and type without its content."""
        return self._result_artifacts.identity(self.reference.address)

    @property
    def _result_artifacts(self) -> OccurrenceArtifacts:
        return cast(OccurrenceArtifacts, self.__dict__["_artifacts"])

    def __eq__(self, other: object) -> bool:
        """Compare by source and content, whichever way the content is held."""
        if not isinstance(other, AcceptedArtifact):
            return NotImplemented
        return self.reference == other.reference and self.artifact == other.artifact

    __hash__ = AcceptedArtifact.__hash__


@dataclass(frozen=True)
class AcceptedRole:
    role: str
    occurrences: tuple[AcceptedArtifact, ...]


def accepted_roles(
    groups: Iterable[RoleOccurrences],
    artifacts: OccurrenceArtifacts,
    reference: Callable[[OccurrenceAddress], AcceptedProducer],
) -> tuple[AcceptedRole, ...]:
    """Bind each output occurrence to its accepted result."""
    return tuple(
        AcceptedRole(
            group.role,
            tuple(
                StoredArtifact(reference(address), artifacts)
                for address in group.occurrences
            ),
        )
        for group in groups
    )


def recorded_artifacts(
    occurrences: Iterable[ProjectedOccurrence],
) -> OccurrenceArtifacts:
    """Identify artifacts from their records and leave their content in the store."""
    identities = {
        item.address: (item.artifact_id, item.artifact_type) for item in occurrences
    }

    def refuse(address: OccurrenceAddress) -> Artifact:
        msg = f"The content of artifact {identities[address][0]} was not read"
        raise StoreIntegrityError(msg)

    return OccurrenceArtifacts(identities, refuse)


def _result_ids(projection: BoundaryProjection) -> set[str]:
    """Return the artifacts that a result consists of, without its other inputs."""
    members = {
        *projection.support,
        *(address for group in projection.exports for address in group.occurrences),
    }
    return {
        item.artifact_id for item in projection.occurrences if item.address in members
    }


def _read_referenced(
    types: Mapping[str, str],
    artifact_ids: Collection[str],
    snapshot: RetainedReadSnapshot,
) -> dict[str, Artifact]:
    from artisan.storage.core.stored_content import read_stored_content

    selected = {key: types[key] for key in artifact_ids if key in types}
    return read_stored_content(selected, snapshot) if selected else {}


@dataclass(frozen=True)
class AcceptedResult:
    """Ordered public membership is distinct from retained semantic support.

    With ``inputs_by_reference`` the result only names its inputs, which others
    stored. It did not record how those inputs relate to other artifacts. An input
    that is not also an output is read from the store when it is first looked up.
    """

    receipt: SealedDelivery
    projection: BoundaryProjection
    artifacts: OccurrenceArtifacts
    outputs: tuple[AcceptedRole, ...]
    support: tuple[AcceptedArtifact, ...]
    inputs_by_reference: bool = False

    def output(self, role: str) -> tuple[AcceptedArtifact, ...]:
        for group in self.outputs:
            if group.role == role:
                return group.occurrences
        msg = f"Result has no declared output role {role!r}"
        raise KeyError(msg)


@dataclass(frozen=True)
class AssociationQuery:
    primary: AcceptedProducer
    artifact_type: str


class RetainedReader:
    """Read through winner/completion evidence without importing recorded code.

    ``associated_many`` builds one exact direct-relation view for a batch of
    boundary inputs. Curator memberships retain their original query seed and
    acquire only later edges attributed to that exact owner. Frozen creator input
    captures never become additional derivation or association edges.
    """

    def __init__(self, committer: RetainedCommitter) -> None:
        self.committer = committer

    def read(self, receipt: SealedDelivery) -> AcceptedResult:
        """Hydrate registered content while preserving duplicate output occurrences."""
        return self.read_many((receipt,))[0]

    def read_many(
        self, receipts: Sequence[SealedDelivery]
    ) -> tuple[AcceptedResult, ...]:
        """Read ordered selections through one fresh proof and fixed table versions."""
        if not receipts:
            return ()
        with self.committer._read_snapshot() as snapshot:
            return self._read_many(receipts, snapshot)

    def _read_many(
        self, receipts: Sequence[SealedDelivery], snapshot: RetainedReadSnapshot
    ) -> tuple[AcceptedResult, ...]:
        return self._read_units(
            [_own_unit(receipt) for receipt in receipts],
            snapshot,
        )

    def _read_units(
        self, units: Sequence[ResultSelection], snapshot: RetainedReadSnapshot
    ) -> tuple[AcceptedResult, ...]:
        """Read each delivery once, however many units accepted it."""
        snapshot.require_committer(self.committer)
        results = {
            receipt: self._read(receipt, snapshot)
            for receipt in dict.fromkeys(unit.receipt for unit in units)
        }
        return tuple(_accept(results[unit.receipt], unit) for unit in units)

    def _read(
        self, receipt: SealedDelivery, snapshot: RetainedReadSnapshot
    ) -> AcceptedResult:
        plan = snapshot.verified_plan(receipt)
        projection = snapshot.projection_metadata(receipt)
        content = self._content(plan, snapshot)
        referenced = self._referenced_types(plan, projection, content.keys())
        registered = ArtifactTypeDef.get_all()
        identities = {
            item.address: (item.artifact_id, item.artifact_type)
            for item in projection.occurrences
        }
        for artifact_id, artifact_type in identities.values():
            if artifact_type in registered and artifact_type != (
                referenced[artifact_id]
                if artifact_id in referenced
                else content.artifact_type(artifact_id)
            ):
                msg = "Accepted occurrence disagrees with its registered content type"
                raise StoreIntegrityError(msg)

        supplied = _read_referenced(referenced, _result_ids(projection), snapshot)

        def read(address: OccurrenceAddress) -> Artifact:
            artifact_id, artifact_type = identities[address]
            if artifact_type not in registered:
                raise unregistered_type_error(artifact_type)
            if artifact_id not in referenced:
                return content[artifact_id]
            if artifact_id not in supplied:
                with self.committer._read_snapshot() as later:
                    supplied.update(
                        _read_referenced(
                            referenced, referenced.keys() - supplied.keys(), later
                        )
                    )
            return supplied[artifact_id]

        result = AcceptedResult(
            receipt,
            projection,
            OccurrenceArtifacts(identities, read),
            outputs=(),
            support=(),
            inputs_by_reference=bool(referenced),
        )
        return _accept(result, _own_unit(receipt))

    def _recorded_outputs(
        self, unit: ResultSelection, snapshot: RetainedReadSnapshot
    ) -> tuple[AcceptedRole, ...]:
        """Read output membership without the content that it names."""
        projection = snapshot.projection_metadata(unit.receipt)
        return accepted_roles(
            projection.exports,
            recorded_artifacts(projection.occurrences),
            unit.reference,
        )

    def _referenced_types(
        self,
        plan: RetainedCommitPlan,
        projection: BoundaryProjection,
        stored_here: Collection[str],
    ) -> dict[str, str]:
        """Return the type of each input by reference, which other commits stored."""
        registered = ArtifactTypeDef.get_all()
        absent = {
            item.artifact_id: item.artifact_type
            for item in projection.occurrences
            if item.artifact_type in registered and item.artifact_id not in stored_here
        }
        if not absent:
            return {}
        committer = self.committer
        if not read_admission_record(
            plan.admission, delta_root=committer.delta_root, fs=committer.fs
        ).inputs_by_reference:
            msg = "Accepted result lacks content that its commit should have stored"
            raise StoreIntegrityError(msg)
        return absent

    @contextmanager
    def capture_inputs(self, receipt: SealedDelivery) -> Iterator[CapturedAdmission]:
        """Capture the exact required recipe/context, including diagnostic results."""
        with (
            self.committer._read_snapshot() as snapshot,
            self._capture_inputs(receipt, snapshot) as captured,
        ):
            yield captured

    @contextmanager
    def _capture_inputs(
        self, receipt: SealedDelivery, snapshot: RetainedReadSnapshot
    ) -> Iterator[CapturedAdmission]:
        snapshot.require_committer(self.committer)
        plan = snapshot.verified_plan(receipt)
        snapshot.projection_metadata(receipt)
        with capture_admission(
            plan.admission,
            delta_root=self.committer.delta_root,
            files_root=self.committer.files_root,
            fs=self.committer.fs,
            verify_producer=partial(self.committer._verify_producer, _read=snapshot),
            verify_stored=snapshot.require_stored,
        ) as captured:
            yield captured

    def step_outputs(
        self, selections: Sequence[ResultSelection]
    ) -> tuple[AcceptedRole, ...]:
        """Concatenate current unit order and each role's original occurrence order.

        This validates selected results; the controller separately persists the
        current step's finite admission and reuse membership before exposing it.
        """
        if not selections:
            return ()
        _validate_unit_order(tuple(item.assignment for item in selections))
        with self.committer._read_snapshot() as snapshot:
            results = self._read_units(selections, snapshot)
            contracts = [
                read_admission_record(
                    snapshot.verified_plan(item.receipt).admission,
                    delta_root=self.committer.delta_root,
                    fs=self.committer.fs,
                ).recipe.outputs
                for item in selections
            ]
        if any(contract != contracts[0] for contract in contracts):
            msg = "Selected units disagree on their admitted output contract"
            raise StoreIntegrityError(msg)
        return tuple(
            AcceptedRole(
                spec.role,
                tuple(
                    item
                    for result in results
                    for group in result.outputs
                    if group.role == spec.role
                    for item in group.occurrences
                ),
            )
            for spec in contracts[0]
        )

    def completed_plans(
        self, *, ordinary: bool = True
    ) -> tuple[RetainedCommitPlan, ...]:
        """Discover complete candidates; each use still requires exact result proof."""
        with self.committer._read_snapshot() as snapshot:
            return self._completed_plans(snapshot, ordinary=ordinary)

    def _completed_plans(
        self, snapshot: RetainedReadSnapshot, *, ordinary: bool = True
    ) -> tuple[RetainedCommitPlan, ...]:
        snapshot.require_committer(self.committer)
        controls = snapshot.controls.filter(
            (pl.col("state") == "complete")
            & (pl.col("commit_kind") == "retained_result")
        )
        plans = []
        for logical_id in sorted(controls["logical_commit_id"].to_list()):
            plan = snapshot.completed_control_plan(logical_id)
            if not isinstance(plan, RetainedCommitPlan):
                msg = "Completed retained control has another plan type"
                raise StoreIntegrityError(msg)
            if (
                not ordinary
                or plan.receipt.delivery.attempt.replay_of_execution_run_id is None
            ):
                plans.append(plan)
        return tuple(plans)

    def associated(
        self, primary: AcceptedProducer, artifact_type: str
    ) -> tuple[AcceptedArtifact, ...]:
        return self.associated_many((AssociationQuery(primary, artifact_type),))[0]

    def associated_many(
        self, queries: Sequence[AssociationQuery]
    ) -> tuple[tuple[AcceptedArtifact, ...], ...]:
        """Combine exact direct edges with curator seeds and verified input aliases."""
        if not queries:
            return ()
        with self.committer._read_snapshot() as read:
            return self._associated_many(queries, read)

    def _associated_many(
        self, queries: Sequence[AssociationQuery], read: RetainedReadSnapshot
    ) -> tuple[tuple[AcceptedArtifact, ...], ...]:
        from artisan.storage.core.curator_reader import CuratorReader
        from artisan.storage.core.curator_view import CuratorView, capture_curator_view

        view = CuratorView(
            self.committer,
            capture_curator_view(self.committer, _read=read),
            _read=read,
        )
        projections = view.projections()
        diagnostics = frozenset(
            plan.receipt.delivery.delivery_id
            for plan in self._completed_plans(read, ordinary=False)
            if plan.receipt.delivery.attempt.replay_of_execution_run_id is not None
        )
        index = _Associations(
            projections, CuratorReader(self.committer), diagnostics, read
        )
        index.connect(queries)
        selected = [index.lookup(query) for query in queries]
        results: dict[str, AcceptedResult] = {}
        curators: dict[tuple[str, str], AcceptedCuratorResult] = {}
        output = []
        for references in selected:
            artifacts = []
            for reference in references:
                if isinstance(reference, AcceptedCuratorOccurrence):
                    owner = (reference.step_run_id, reference.plan_digest)
                    if owner not in curators:
                        curators[owner] = index.curator_reader._read_result(
                            *owner, read
                        )
                    curator = curators[owner]
                    artifacts.append(
                        AcceptedArtifact(
                            reference, curator.artifacts[reference.address]
                        )
                    )
                    continue
                if reference.delivery_id not in results:
                    results[reference.delivery_id] = self._read(
                        projections[reference.delivery_id][0], read
                    )
                result = results[reference.delivery_id]
                artifacts.append(
                    AcceptedArtifact(reference, result.artifacts[reference.address])
                )
            output.append(tuple(artifacts))
        return tuple(output)

    def _content(
        self, plan: RetainedCommitPlan, proof: RetainedReadSnapshot
    ) -> BoundedArtifacts:
        """Verify every planned artifact, holding no more than one batch of content."""
        locations = plan.table(TablePath.ARTIFACT_LOCATIONS.value)
        uris: dict[str, str] = {}
        if locations is not None:
            for artifact_id, uri in locations.row_keys:
                if not isinstance(artifact_id, str) or not isinstance(uri, str):
                    msg = "Accepted location keys must be artifact IDs and URI strings"
                    raise StoreIntegrityError(msg)
                uris[artifact_id] = uri
        if locations is not None and len(uris) != locations.row_count:
            msg = "Accepted plan gives one artifact multiple carrier locations"
            raise StoreIntegrityError(msg)
        snapshots: dict[str, DeltaSnapshot] = {}

        def rows(
            kind: str, selected: dict[str, set[int]]
        ) -> Iterator[tuple[Artifact, int, tuple[str, int]]]:
            model = cast(type[Artifact], ArtifactTypeDef.get(kind).model)
            for path, ordinals, frame in snapshots[kind].iter_located(
                rows_by_file=selected
            ):
                content = frame.drop("logical_commit_id").iter_rows(named=True)
                for ordinal, row in zip(ordinals, content, strict=True):
                    artifact = verified_artifact(model, row, uris, self.committer.fs)
                    yield artifact, value_size(row), (path, ordinal)

        def read(kind: str, positions: Sequence[tuple[str, int]]) -> Iterator[Artifact]:
            selected: dict[str, set[int]] = {}
            for path, ordinal in positions:
                selected.setdefault(path, set()).add(ordinal)
            return (artifact for artifact, _, _ in rows(kind, selected))

        content = BoundedArtifacts(read)
        for definition in ArtifactTypeDef.get_all().values():
            table = plan.table(definition.table_path)
            if table is None:
                continue
            snapshot = proof.snapshot(definition.table_path)
            snapshots[definition.key] = snapshot
            selected = scan_plan_keys(plan, table, snapshot, proof.controls)
            for item in rows(definition.key, selected.eligible):
                content.add(*item)
        return content


class _Associations:
    """One finite lookup view; content equality never joins producer identities."""

    def __init__(
        self,
        projections: Mapping[str, tuple[SealedDelivery, BoundaryProjection]],
        curator_reader: CuratorReader,
        diagnostic_deliveries: frozenset[str],
        read: RetainedReadSnapshot,
    ) -> None:
        self._read = read
        self.projections = projections
        self.curator_reader = curator_reader
        self.curators: dict[tuple[str, str], CuratorCommitPlan] = {}
        self.diagnostic_deliveries = diagnostic_deliveries
        self.diagnostic_curators: set[tuple[str, str]] = set()
        self.canonical: dict[AcceptedProducer, AcceptedProducer | None] = {}
        self.edges: dict[AcceptedProducer, list[AcceptedProducer]] = {}

    def connect(self, queries: Sequence[AssociationQuery]) -> None:
        """Find what every unit derived from the content that the queries name."""
        primaries = {self.resolve(query.primary) for query in queries} - {None}
        wanted = {self.occurrence(item).artifact_id for item in primaries if item}
        for unit in self._read.ordinary_units():
            _, projection = self.projections[unit.receipt.delivery.delivery_id]
            if not projection.associations:
                continue
            content = {
                item.address: item.artifact_id for item in projection.occurrences
            }
            for relation in projection.associations:
                if content[relation.source] not in wanted:
                    continue
                source = self.resolve(unit.reference(relation.source))
                target = self.resolve(unit.reference(relation.target))
                if source is None or target is None:
                    continue
                members = self.edges.setdefault(source, [])
                if target not in members:
                    members.append(target)

    def curator_plan(self, reference: AcceptedCuratorOccurrence) -> CuratorCommitPlan:
        owner = (reference.step_run_id, reference.plan_digest)
        if owner not in self.curators:
            plan = self.curator_reader._metadata(*owner, self._read)
            if not isinstance(plan, CuratorCommitPlan):
                msg = "Curator cache membership is not an artifact producer"
                raise StoreIntegrityError(msg)
            committer = self.curator_reader.committer
            admission = read_curator_admission(
                plan.admission, delta_root=committer.delta_root, fs=committer.fs
            )
            if admission.record.replay_of_execution_run_id is not None:
                self.diagnostic_curators.add(owner)
            self.curators[owner] = plan
        plan = self.curators[owner]
        if not any(
            item.occurrence.address == reference.address
            for item in plan.projection.occurrences
        ):
            msg = "Association refers to an absent curator content occurrence"
            raise StoreIntegrityError(msg)
        return plan

    def diagnostic(self, reference: AcceptedProducer) -> bool:
        if isinstance(reference, AcceptedCuratorOccurrence):
            self.curator_plan(reference)
            return (
                reference.step_run_id,
                reference.plan_digest,
            ) in self.diagnostic_curators
        return reference.delivery_id in self.diagnostic_deliveries

    def occurrence(self, reference: AcceptedProducer) -> ProjectedOccurrence:
        if isinstance(reference, AcceptedCuratorOccurrence):
            return next(
                item.occurrence
                for item in self.curator_plan(reference).projection.occurrences
                if item.occurrence.address == reference.address
            )
        receipt, projection = self.projections.get(reference.delivery_id, (None, None))
        if (
            receipt is None
            or projection is None
            or receipt.seal_digest != reference.seal_digest
        ):
            msg = "Association refers to an unavailable or diagnostic accepted producer"
            raise StoreIntegrityError(msg)
        occurrence = next(
            (
                item
                for item in projection.occurrences
                if item.address == reference.address
            ),
            None,
        )
        if occurrence is None:
            msg = "Association refers to an absent accepted occurrence"
            raise StoreIntegrityError(msg)
        return occurrence

    def resolve(self, reference: AcceptedProducer) -> AcceptedProducer | None:
        chain: list[AcceptedProducer] = []
        current = reference
        while current not in self.canonical:
            if current in chain:
                msg = "Accepted input attribution contains a cycle"
                raise StoreIntegrityError(msg)
            chain.append(current)
            if self.diagnostic(current):
                self.canonical[current] = None
                break
            occurrence = self.occurrence(current)
            if isinstance(current, AcceptedCuratorOccurrence):
                self.canonical[current] = current
                break
            unit = self._read.accepted_unit(current)
            producer = self._read.input_producers(unit).get(current.address)
            if producer is None:
                self.canonical[current] = current
                break
            if self.diagnostic(producer):
                self.canonical[producer] = None
                current = producer
                break
            selected = self.occurrence(producer)
            if (selected.artifact_id, selected.artifact_type) != (
                occurrence.artifact_id,
                occurrence.artifact_type,
            ):
                msg = "Accepted alias disagrees with its selected previous content"
                raise StoreIntegrityError(msg)
            current = producer
        target = self.canonical[current]
        self.canonical.update(dict.fromkeys(chain, target))
        return target

    def _require_no_members(
        self,
        plan: CuratorCommitPlan,
        source: AcceptedCuratorOccurrence,
        artifact_type: str,
    ) -> None:
        """Accept a type the curator had not registered if it saw no such artifacts."""
        from artisan.storage.core.curator_view import CuratorView

        committer = self.curator_reader.committer
        admission = read_curator_admission(
            plan.admission, delta_root=committer.delta_root, fs=committer.fs
        )
        seen = CuratorView(committer, admission.view, _read=self._read).artifact_edges(
            direct=True
        )
        if (
            seen.filter(
                (pl.col("source_artifact_id") == self.occurrence(source).artifact_id)
                & (pl.col("target_artifact_type") == artifact_type)
            )
            .collect()
            .height
        ):
            msg = (
                f"Curator step ran without the module that registers {artifact_type!r}, "
                "so its associations were not captured; "
                "run the step again with skip_cache=True"
            )
            raise StoreIntegrityError(msg)

    def lookup(self, query: AssociationQuery) -> tuple[AcceptedProducer, ...]:
        source = self.resolve(query.primary)
        if source is None:
            msg = (
                "Diagnostic producers are excluded from ordinary association discovery"
            )
            raise StoreIntegrityError(msg)
        references: list[AcceptedProducer] = []
        if isinstance(source, AcceptedCuratorOccurrence):
            plan = self.curator_plan(source)
            capture = next(
                (
                    item
                    for item in plan.projection.queries
                    if (item.primary, item.artifact_type)
                    == (source.address, query.artifact_type)
                ),
                None,
            )
            if capture is None:
                self._require_no_members(plan, source, query.artifact_type)
            else:
                references.extend(
                    source.model_copy(update={"address": address})
                    for address in capture.members
                )
        references.extend(self.edges.get(source, ()))
        return tuple(
            reference
            for reference in dict.fromkeys(references)
            if self.occurrence(reference).artifact_type == query.artifact_type
        )


def _own_unit(receipt: SealedDelivery) -> ResultSelection:
    """Select a result for the unit that computed it."""
    return ResultSelection(receipt.delivery.attempt.assignment, receipt)


def _accept(result: AcceptedResult, unit: ResultSelection) -> AcceptedResult:
    """Name the members of a result as those of the unit that accepted it."""
    return replace(
        result,
        outputs=accepted_roles(
            result.projection.exports, result.artifacts, unit.reference
        ),
        support=tuple(
            StoredArtifact(unit.reference(address), result.artifacts)
            for address in result.projection.support
        ),
    )


def _validate_unit_order(assignments: tuple[AssignmentIdentity, ...]) -> None:
    if len({item.step_run_id for item in assignments}) != 1 or tuple(
        item.unit_index for item in assignments
    ) != tuple(range(len(assignments))):
        msg = "Selected result units must preserve one current step's complete order"
        raise ValueError(msg)
