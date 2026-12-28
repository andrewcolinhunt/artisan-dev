"""Freeze exact selected inputs and partition them before controller admission."""

from __future__ import annotations

from collections import defaultdict, deque
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType

from artisan.composites.base.compiled import ConstantInput
from artisan.execution.inputs.occurrence_grouping import (
    InputSelection,
    LineageSnapshot,
    SelectionKey,
    partition_occurrence_inputs,
)
from artisan.execution.lineage.graph import OccurrenceGraph
from artisan.orchestration.engine.pipeline_inputs import StoredInput
from artisan.orchestration.engine.zip_ancestry import check_zip_ancestry
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.artifact.types import ArtifactTypes
from artisan.schemas.composites.constants import (
    constant_bindings,
    validate_constant_context,
)
from artisan.schemas.composites.input_contracts import split_shared_inputs
from artisan.schemas.composites.plan import ExecutionRecipe
from artisan.schemas.enums import GroupByStrategy
from artisan.schemas.execution.assignment import AssignmentIdentity, SealedDelivery
from artisan.schemas.provenance.occurrence import (
    ArtifactOccurrence,
    OccurrenceAddress,
    ReferenceContext,
)
from artisan.schemas.provenance.projection import (
    AcceptedCuratorOccurrence,
    AcceptedOccurrence,
    AcceptedProducer,
    BoundaryInputAttribution,
    BoundaryProjection,
    FrozenAssociation,
    FrozenBoundaryContext,
    FrozenConstant,
    FrozenReferences,
    ProjectedOccurrence,
    RoleOccurrences,
)
from artisan.storage.core.curator_reader import AcceptedCuratorResult, CuratorReader
from artisan.storage.core.retained_reader import (
    AcceptedArtifact,
    AcceptedResult,
    AssociationQuery,
    RetainedReader,
)
from artisan.storage.io.accepted_unit import AcceptedUnit
from artisan.storage.io.curator_projection import StoredRelations

_STORED = "stored"
"""Invocation of the keys that select an artifact of the store by its ID."""


@dataclass(frozen=True)
class UnitInputs:
    """Ordered occurrences and captured artifacts for one unit before authorization.

    ``artifacts`` is None if the content of the inputs stays in the store.
    """

    assignment: AssignmentIdentity
    boundary: BoundaryProjection
    artifacts: Mapping[OccurrenceAddress, Artifact] | None


def prepare_step_inputs(
    recipe: ExecutionRecipe,
    inputs: Mapping[str, Sequence[AcceptedArtifact | Artifact]],
    *,
    step_run_id: str,
    reader: RetainedReader,
    constants: Sequence[ConstantInput] = (),
) -> tuple[UnitInputs, ...]:
    """Capture finite inputs once without publishing, caching or dispatching work.

    Qualified producers preserve exact accepted-owner occurrence attribution. Unscoped
    artifacts never acquire producer identity through content equality; their
    reference policies can use only the explicitly supplied artifact inventory.

    Raises:
        ValueError: If the inputs break the recipe's contract or cannot be paired
            as its policy asks.
    """
    recipe = ExecutionRecipe.model_validate(recipe)
    sources = _InputSources(reader)
    selected = sources.select(inputs)
    _validate_inputs(recipe, selected)
    if (
        recipe.policy.group_by in (None, GroupByStrategy.ZIP)
        and not recipe.policy.independent_input_streams
    ):
        streams, _ = split_shared_inputs(inputs, recipe.policy.shared_input_roles)
        check_zip_ancestry(streams, reader.committer, setting="group_by", lineage=True)
    fixed = _select_constants(recipe, constants, sources)
    paired, _ = split_shared_inputs(selected, recipe.policy.shared_input_roles)
    associations = sources.associated(recipe, selected)
    lineage = (
        sources.lineage(paired)
        if recipe.policy.group_by == GroupByStrategy.LINEAGE
        and len(paired) > 1
        and any(paired.values())
        else None
    )
    return tuple(
        _freeze_partition(
            partition,
            AssignmentIdentity(step_run_id=step_run_id, unit_index=index),
            sources,
            associations,
            recipe,
            fixed,
        )
        for index, partition in enumerate(
            partition_occurrence_inputs(selected, recipe.policy, lineage=lineage)
        )
    )


def prepare_stored_inputs(
    inputs: Mapping[str, Sequence[StoredInput]],
    recipe: ExecutionRecipe,
    associated: Mapping[tuple[str, str], tuple[str, ...]],
    *,
    step_run_id: str,
) -> UnitInputs:
    """Describe a step's complete input streams as one unit, without their content.

    ``associated`` names the artifacts of each type that the recipe asks for with
    an input. They become context of the unit.
    """
    assignment = AssignmentIdentity(step_run_id=step_run_id, unit_index=0)
    slots = {
        role: tuple(
            OccurrenceAddress(
                invocation_id=assignment.assignment_id, role=role, index=index
            )
            for index in range(len(values))
        )
        for role, values in inputs.items()
    }
    entries = [
        (address, value)
        for role, values in inputs.items()
        for address, value in zip(slots[role], values, strict=True)
    ]
    context = {
        artifact_id: OccurrenceAddress(
            invocation_id=f"{assignment.assignment_id}/context",
            role="captured",
            index=index,
        )
        for index, artifact_id in enumerate(
            dict.fromkeys(member for found in associated.values() for member in found)
        )
    }
    types = {
        member: kind for (_, kind), found in associated.items() for member in found
    }
    entries.extend(
        (address, StoredInput(artifact_id, types[artifact_id]))
        for artifact_id, address in context.items()
    )
    kinds = {spec.role: spec.with_associated for spec in recipe.inputs}
    return UnitInputs(
        assignment,
        BoundaryProjection(
            boundary_inputs=tuple(
                RoleOccurrences(role=role, occurrences=addresses)
                for role, addresses in slots.items()
            ),
            input_attribution=tuple(
                BoundaryInputAttribution(boundary=address, producer=value.producer)
                for address, value in entries
            ),
            occurrences=tuple(
                ProjectedOccurrence(
                    address=address,
                    artifact_id=value.artifact_id,
                    artifact_type=value.artifact_type,
                )
                for address, value in entries
            ),
            exports=(),
            frozen_context=FrozenBoundaryContext(
                associations=tuple(
                    FrozenAssociation(
                        primary=address,
                        artifact_type=kind,
                        members=tuple(
                            context[member]
                            for member in associated[(value.artifact_id, kind)]
                        ),
                    )
                    for role, values in inputs.items()
                    for address, value in zip(slots[role], values, strict=True)
                    for kind in kinds.get(role, ())
                )
            ),
        ),
        None,
    )


def _select_constants(
    recipe: ExecutionRecipe,
    constants: Sequence[ConstantInput],
    sources: _InputSources,
) -> tuple[tuple[InputSelection, ...], ...]:
    bindings = tuple(constant_bindings(recipe))
    if len(bindings) != len(constants):
        msg = "Compiled constants do not match the recipe"
        raise ValueError(msg)
    for binding, captured in zip(bindings, constants, strict=True):
        if (binding.call_path, binding.role) != (
            captured.call_path,
            captured.role,
        ) or tuple(
            (item.artifact_id, item.artifact_type) for item in binding.artifacts
        ) != tuple(
            (item.artifact_id, item.artifact_type) for item in captured.artifacts
        ):
            msg = "Compiled constant artifact identity changed"
            raise ValueError(msg)
        if binding.spec.hydrate and any(
            not artifact.is_hydrated for artifact in captured.artifacts
        ):
            msg = "Fixed input requires hydrated artifacts"
            raise ValueError(msg)
    selected = sources.select(
        {str(index): item.artifacts for index, item in enumerate(constants)},
        invocation_id="constants",
    )
    return tuple(selected.values())


def _validate_inputs(
    recipe: ExecutionRecipe, inputs: Mapping[str, Sequence[InputSelection]]
) -> None:
    specs = {spec.role: spec for spec in recipe.inputs}
    if (
        inputs.keys() - specs.keys()
        or {role for role, spec in specs.items() if spec.required} - inputs.keys()
    ):
        msg = "Input admission has missing required or undeclared roles"
        raise ValueError(msg)
    for role, selections in inputs.items():
        for item in selections:
            if not ArtifactTypes.matches(
                specs[role].artifact_type, item.artifact.artifact_type
            ):
                msg = f"Input role {role!r} has an incompatible artifact type"
                raise ValueError(msg)
            if specs[role].hydrate and not item.artifact.is_hydrated:
                msg = f"Input role {role!r} requires hydrated artifacts"
                raise ValueError(msg)


def _freeze_partition(
    inputs: Mapping[str, Sequence[InputSelection]],
    assignment: AssignmentIdentity,
    sources: _InputSources,
    associations: Mapping[AssociationQuery, tuple[SelectionKey, ...]],
    recipe: ExecutionRecipe,
    constants: tuple[tuple[InputSelection, ...], ...],
) -> UnitInputs:
    graph = OccurrenceGraph(boundary_invocation=assignment.assignment_id)
    representatives: dict[SelectionKey, OccurrenceAddress] = {}
    positions: dict[OccurrenceAddress, SelectionKey] = {}
    attribution: list[BoundaryInputAttribution] = []
    captures = []
    specs = {spec.role: spec for spec in recipe.inputs}
    for role, selections in inputs.items():
        graph.declare_input_role(role)
        for item in selections:
            address = graph.add_input(role, item.artifact)
            key = sources.canonical_key(item.key)
            positions[address] = key
            representatives.setdefault(key, address)
            attribution.append(
                BoundaryInputAttribution(boundary=address, producer=item.producer)
            )
            for kind in specs[role].with_associated:
                assert item.producer is not None
                members = associations[AssociationQuery(item.producer, kind)]
                captures.append(
                    (
                        address,
                        kind,
                        tuple(
                            dict.fromkeys(
                                sources.canonical_key(member) for member in members
                            )
                        ),
                    )
                )
    required = dict.fromkeys(representatives)
    for selections in constants:
        required.update(dict.fromkeys(item.key for item in selections))
    for _, _, members in captures:
        required.update(dict.fromkeys(members))
    pending = deque(required)
    references = {}
    while pending:
        key = pending.popleft()
        if not sources.has_policy(key):
            continue
        referents, parents = sources.references(key)
        referents = tuple(
            dict.fromkeys(sources.canonical_key(member) for member in referents)
        )
        parents = tuple(
            dict.fromkeys(sources.canonical_key(parent) for parent in parents)
        )
        references[key] = (referents, parents)
        for member in referents:
            if member not in required:
                required[member] = None
                pending.append(member)
    for key in required:
        if key not in representatives:
            address = OccurrenceAddress(
                invocation_id=f"{assignment.assignment_id}/context",
                role="captured",
                index=len(positions),
            )
            graph.add_context_input(address, sources.artifact(key))
            representatives[key] = address
            positions[address] = key
            attribution.append(
                BoundaryInputAttribution(
                    boundary=address,
                    producer=None if isinstance(key, OccurrenceAddress) else key,
                )
            )
    context = FrozenBoundaryContext(
        constants=tuple(
            FrozenConstant(
                call_path=binding.call_path,
                role=binding.role,
                occurrences=tuple(representatives[item.key] for item in selections),
            )
            for binding, selections in zip(
                constant_bindings(recipe), constants, strict=True
            )
        ),
        associations=tuple(
            FrozenAssociation(
                primary=address,
                artifact_type=kind,
                members=tuple(representatives[member] for member in members),
            )
            for address, kind, members in captures
        ),
        references=tuple(
            FrozenReferences(
                source=address,
                members=tuple(representatives[member] for member in references[key][0]),
                direct_parents=tuple(
                    representatives[parent]
                    for parent in references[key][1]
                    if parent in required
                ),
            )
            for address, key in positions.items()
            if key in references
        ),
    )
    boundary = graph.project(
        {}, {}, frozen_context=context, input_attribution=tuple(attribution)
    )
    validate_constant_context(recipe, boundary)
    return UnitInputs(
        assignment,
        boundary,
        MappingProxyType(
            {address: node.artifact for address, node in graph.nodes.items()}
        ),
    )


class _InputSources:
    """Reuse verified accepted evidence only within this one admission snapshot."""

    def __init__(self, reader: RetainedReader) -> None:
        self.reader = reader
        self._receipts: dict[str, SealedDelivery] | None = None
        self._reused: Mapping[AssignmentIdentity, AcceptedUnit] = {}
        self._producers: dict[
            AssignmentIdentity, Mapping[OccurrenceAddress, AcceptedProducer | None]
        ] = {}
        self._results: dict[str, AcceptedResult] = {}
        self._artifacts: dict[SelectionKey, Artifact] = {}
        self._inventory: dict[OccurrenceAddress, SelectionKey] = {}
        self._canonical: dict[AcceptedProducer, AcceptedProducer] = {}
        self._parents: dict[str, dict[OccurrenceAddress, list[OccurrenceAddress]]] = {}
        self._curator_reader = CuratorReader(reader.committer)
        self._curators: dict[tuple[str, str], AcceptedCuratorResult] = {}
        self._relations: StoredRelations | None = None

    def select(
        self,
        inputs: Mapping[str, Sequence[AcceptedArtifact | Artifact]],
        *,
        invocation_id: str = "supplied",
    ) -> dict[str, tuple[InputSelection, ...]]:
        selected = {}
        inventory_keys = set()
        for role, values in inputs.items():
            selections = []
            for index, value in enumerate(values):
                address = OccurrenceAddress(
                    invocation_id=invocation_id, role=role, index=index
                )
                if isinstance(value, AcceptedArtifact):
                    artifact = self.artifact(value.reference)
                    value.artifact.finalize()
                    if value.artifact.to_row() != artifact.to_row():
                        msg = "Selected artifact differs from its accepted producer content"
                        raise ValueError(msg)
                    key: SelectionKey = value.reference
                else:
                    ArtifactOccurrence(address, value)
                    artifact, key = value, address
                    self._artifacts[key] = artifact
                ArtifactTypeDef.get(artifact.artifact_type).reference_policy()
                selections.append(InputSelection(artifact, key))
                if key not in inventory_keys:
                    self._inventory[address] = key
                    inventory_keys.add(key)
            selected[role] = tuple(selections)
        return selected

    def result(self, reference: AcceptedOccurrence) -> AcceptedResult:
        if self._receipts is None:
            with self.reader.committer._read_snapshot() as read:
                self._receipts = {
                    delivery_id: unit.receipt
                    for delivery_id, unit in read.computing_units.items()
                }
                self._reused = read.reused_units
        receipt = self._receipts.get(reference.delivery_id)
        if receipt is None or receipt.seal_digest != reference.seal_digest:
            msg = "Selected input has no matching completed producer seal"
            raise ValueError(msg)
        if reference.accepted_by != receipt.delivery.attempt.assignment and (
            reference.accepted_by not in self._reused
            or self._reused[reference.accepted_by].receipt != receipt
        ):
            msg = "Selected input names a unit that did not accept its result"
            raise ValueError(msg)
        if reference.delivery_id not in self._results:
            self._results[reference.delivery_id] = self.reader.read(receipt)
        result = self._results[reference.delivery_id]
        if reference.address not in result.artifacts:
            msg = "Selected input occurrence is absent from its accepted result"
            raise ValueError(msg)
        return result

    def curator_result(
        self, reference: AcceptedCuratorOccurrence
    ) -> AcceptedCuratorResult:
        owner = (reference.step_run_id, reference.plan_digest)
        if owner not in self._curators:
            self._curators[owner] = self._curator_reader.read_result(*owner)
        result = self._curators[owner]
        if (
            reference.address not in result.artifacts
            or result.reference(reference.address) != reference
        ):
            msg = "Selected curator input is absent from its completed membership"
            raise ValueError(msg)
        return result

    def parents(self, reference: AcceptedProducer) -> tuple[AcceptedProducer, ...]:
        if isinstance(reference, AcceptedCuratorOccurrence):
            projection = self.curator_result(reference).projection
            member = next(
                item
                for item in projection.occurrences
                if item.occurrence.address == reference.address
            )
            return (
                *member.sources,
                *(
                    _reference(reference, edge.source)
                    for edge in projection.lineage
                    if edge.target == reference.address
                ),
            )
        supplier = self._input_producers(reference).get(reference.address)
        return (
            *(() if supplier is None else (supplier,)),
            *self._recorded_parents(reference),
        )

    def _recorded_parents(
        self, reference: AcceptedOccurrence
    ) -> tuple[AcceptedOccurrence, ...]:
        """Return the parents that a result names for one of its entries."""
        delivery = reference.delivery_id
        if delivery not in self._parents:
            found = self._parents[delivery] = defaultdict(list)
            for edge in self.result(reference).projection.parents:
                found[edge.target].append(edge.source)
        return tuple(
            reference.model_copy(update={"address": address})
            for address in self._parents[delivery].get(reference.address, ())
        )

    def artifact(self, key: SelectionKey) -> Artifact:
        if key not in self._artifacts:
            if isinstance(key, OccurrenceAddress):
                msg = "Unscoped referent is outside the supplied inventory"
                raise ValueError(msg)
            result = (
                self.curator_result(key)
                if isinstance(key, AcceptedCuratorOccurrence)
                else self.result(key)
            )
            self._artifacts[key] = result.artifacts[key.address]
        return self._artifacts[key]

    def has_policy(self, key: SelectionKey) -> bool:
        return (
            ArtifactTypeDef.get(self.artifact(key).artifact_type).reference_policy()
            is not None
        )

    def associated(
        self, recipe: ExecutionRecipe, inputs: Mapping[str, Sequence[InputSelection]]
    ) -> dict[AssociationQuery, tuple[SelectionKey, ...]]:
        specs = {spec.role: spec for spec in recipe.inputs}
        queries: dict[AssociationQuery, None] = {}
        for role, selections in inputs.items():
            for item in selections:
                for kind in specs[role].with_associated:
                    if item.producer is None:
                        msg = "Associated input queries require accepted producer scope"
                        raise ValueError(msg)
                    queries[AssociationQuery(item.producer, kind)] = None
        associated: dict[AssociationQuery, tuple[SelectionKey, ...]] = {}
        for query in queries:
            source = self.canonical(query.primary)
            if self._selected_by_id(source):
                artifact_id = self.artifact(source).artifact_id
                assert artifact_id is not None
                associated[query] = self._stored(
                    self.relations.associated(artifact_id, query.artifact_type)
                )
        recorded = [query for query in queries if query not in associated]
        found = self.reader.associated_many(recorded)
        for query, members in zip(recorded, found, strict=True):
            associated[query] = tuple(item.reference for item in members)
        return associated

    @property
    def relations(self) -> StoredRelations:
        """Read what the store recorded by artifact ID, once and only if needed."""
        if self._relations is None:
            self._relations = StoredRelations(self.reader.committer)
        return self._relations

    def _selected_by_id(self, key: SelectionKey) -> bool:
        """Return whether only the store knows how a canonical selection is related."""
        if isinstance(key, OccurrenceAddress):
            return key.invocation_id == _STORED
        if not isinstance(key, AcceptedOccurrence):
            return False
        result = self.result(key)
        return (
            result.inputs_by_reference
            and key.address in result.projection.boundary_addresses()
        )

    def _stored(self, artifact_ids: Sequence[str]) -> tuple[OccurrenceAddress, ...]:
        """Select stored artifacts by ID, which names no producer."""
        keys = []
        for artifact_id in artifact_ids:
            key = OccurrenceAddress(invocation_id=_STORED, role=artifact_id, index=0)
            self._artifacts[key] = self.relations.artifact(artifact_id)
            keys.append(key)
        return tuple(keys)

    def references(
        self, key: SelectionKey
    ) -> tuple[tuple[SelectionKey, ...], tuple[SelectionKey, ...]]:
        if self._selected_by_id(key):
            supplied = (
                self.result(key).artifacts.values()
                if isinstance(key, AcceptedOccurrence)
                else ()
            )
            artifact = self.artifact(key)
            assert artifact.artifact_id is not None
            referents, direct = self.relations.references(
                artifact.artifact_id, (artifact, *supplied)
            )
            return self._stored(referents), self._stored(
                [item for item in direct if item in referents]
            )
        if isinstance(key, OccurrenceAddress):
            context = ReferenceContext(
                {
                    address: self.artifact(member)
                    for address, member in self._inventory.items()
                }
            )
            artifact = self.artifact(key)
            required = ArtifactTypeDef.get(
                artifact.artifact_type
            ).resolve_required_references(artifact, context)
            return tuple(self._inventory[item.address] for item in required), ()
        if isinstance(key, AcceptedCuratorOccurrence):
            capture = next(
                item
                for item in self.curator_result(key).projection.references
                if item.source == key.address
            )
            return (
                tuple(_reference(key, address) for address in capture.members),
                tuple(_reference(key, address) for address in capture.direct_parents),
            )
        projection = self.result(key).projection
        if key.address in projection.boundary_addresses():
            captured = projection.frozen_context.reference_capture(key.address)
            members, parents = captured.members, captured.direct_parents
        else:
            members = tuple(
                edge.target
                for edge in projection.references
                if edge.source == key.address
            )
            parents = tuple(
                edge.source
                for edge in projection.associations
                if edge.target == key.address
            )
        return (
            tuple(_reference(key, address) for address in members),
            tuple(_reference(key, address) for address in parents),
        )

    def _input_producers(
        self, reference: AcceptedOccurrence
    ) -> Mapping[OccurrenceAddress, AcceptedProducer | None]:
        """Map each input of a result to what supplied it to the accepting unit."""
        unit = reference.accepted_by
        if unit not in self._producers:
            projection = self.result(reference).projection
            self._producers[unit] = (
                self._reused[unit].input_producers(self.reader.committer)
                if unit in self._reused
                else {
                    item.boundary: item.producer
                    for item in projection.input_attribution
                }
            )
        return self._producers[unit]

    def canonical_key(self, key: SelectionKey) -> SelectionKey:
        return key if isinstance(key, OccurrenceAddress) else self.canonical(key)

    def canonical(self, reference: AcceptedProducer) -> AcceptedProducer:
        chain = []
        current = reference
        while current not in self._canonical:
            if current in chain:
                msg = "Selected producer attribution contains a cycle"
                raise ValueError(msg)
            chain.append(current)
            if isinstance(current, AcceptedCuratorOccurrence):
                self.curator_result(current)
                self._canonical[current] = current
                break
            producer = self._input_producers(current).get(current.address)
            if producer is None:
                self._canonical[current] = current
                break
            actual, previous = self.artifact(current), self.artifact(producer)
            if (actual.artifact_id, actual.artifact_type) != (
                previous.artifact_id,
                previous.artifact_type,
            ):
                msg = "Selected producer alias changed artifact identity"
                raise ValueError(msg)
            current = producer
        target = self._canonical[current]
        self._canonical.update(dict.fromkeys(chain, target))
        return target

    def _with_own_parents(self, reference: AcceptedProducer) -> AcceptedProducer:
        """Return the last step on the way from the original that gave it parents."""
        self.canonical(reference)
        while not (
            isinstance(reference, AcceptedCuratorOccurrence)
            or self._recorded_parents(reference)
        ):
            producer = self._input_producers(reference).get(reference.address)
            if producer is None:
                break
            reference = producer
        return reference

    def lineage(
        self, inputs: Mapping[str, Sequence[InputSelection]]
    ) -> LineageSnapshot:
        nodes: dict[AcceptedProducer, AcceptedProducer] = {}
        for selections in inputs.values():
            for item in selections:
                if item.producer is None:
                    msg = "LINEAGE grouping requires accepted producer scope for every input"
                    raise ValueError(msg)
                nodes[item.producer] = self._with_own_parents(item.producer)
        parents = {}
        pending = list(nodes.values())
        while pending:
            reference = pending.pop()
            if reference in parents:
                continue
            parents[reference] = tuple(
                dict.fromkeys(map(self._with_own_parents, self.parents(reference)))
            )
            pending.extend(parents[reference])
        return LineageSnapshot(MappingProxyType(nodes), MappingProxyType(parents))


def _reference(
    source: AcceptedProducer, address: OccurrenceAddress
) -> AcceptedProducer:
    return source.model_copy(update={"address": address})
