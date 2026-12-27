"""Read completed curator content selections without inventing assignment owners."""

from __future__ import annotations

from collections.abc import Collection, Mapping
from dataclasses import dataclass

from artisan.errors import StoreIntegrityError
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.enums import TablePath
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.provenance.curator_projection import CuratorProjection
from artisan.schemas.provenance.occurrence import OccurrenceAddress, ReferenceContext
from artisan.schemas.provenance.projection import (
    AcceptedCuratorOccurrence,
    AcceptedProducer,
)
from artisan.storage.cache.curator_identity import reusable_curator_cache_key
from artisan.storage.cache.curator_reuse_proof import curator_source_matches
from artisan.storage.core.curator_view import CuratorView
from artisan.storage.core.retained_reader import (
    AcceptedArtifact,
    AcceptedContent,
    AcceptedRole,
    RecordedArtifact,
)
from artisan.storage.core.stored_content import read_stored_content
from artisan.storage.io.curator_admission import read_curator_admission
from artisan.storage.io.curator_carrier_effects import sealed_curator_carriers
from artisan.storage.io.curator_plan import (
    CuratorCommitPlan,
    CuratorPlan,
    curator_table_paths,
    sealed_curator_cache_proof,
)
from artisan.storage.io.curator_reuse_plan import CuratorReusePlan, curator_reuse_result
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_metadata import read_terminal_metadata
from artisan.storage.io.retained_read import RetainedReadSnapshot


@dataclass(frozen=True)
class AcceptedCuratorResult:
    plan: CuratorPlan
    projection: CuratorProjection
    artifacts: AcceptedContent
    outputs: tuple[AcceptedRole, ...]
    result: StepResult

    def output(self, role: str) -> tuple[AcceptedArtifact, ...]:
        for group in self.outputs:
            if group.role == role:
                return group.occurrences
        raise KeyError(role)

    def reference(self, address: OccurrenceAddress) -> AcceptedCuratorOccurrence:
        if address not in self.artifacts:
            msg = "Curator occurrence is outside its accepted content membership"
            raise StoreIntegrityError(msg)
        source = (
            self.plan.source if isinstance(self.plan, CuratorReusePlan) else self.plan
        )
        return AcceptedCuratorOccurrence(
            step_run_id=source.step_run_id,
            plan_digest=source.plan_digest,
            address=address,
        )


class CuratorReader:
    """Verify complete exact effects before exposing curator-owned occurrences."""

    def __init__(self, committer: RetainedCommitter) -> None:
        self.committer = committer

    def read(self, reference: AcceptedCuratorOccurrence) -> AcceptedCuratorResult:
        """Verify a completed result and the exact requested occurrence membership."""
        with self.committer._read_snapshot() as read:
            return self._read(reference, read)

    def _read(
        self, reference: AcceptedCuratorOccurrence, read: RetainedReadSnapshot
    ) -> AcceptedCuratorResult:
        read.require_committer(self.committer)
        result = self._read_result(reference.step_run_id, reference.plan_digest, read)
        if (
            reference.address not in result.artifacts
            or result.reference(reference.address) != reference
        ):
            msg = "Selected curator occurrence is absent from completed membership"
            raise StoreIntegrityError(msg)
        return result

    def metadata(self, step_run_id: str, plan_digest: str) -> CuratorPlan:
        """Verify compact completed membership without hydrating artifact payloads."""
        with self.committer._read_snapshot() as read:
            return self._metadata(step_run_id, plan_digest, read)

    def _metadata(
        self, step_run_id: str, plan_digest: str, read: RetainedReadSnapshot
    ) -> CuratorPlan:
        plan = read.completed_control_plan(f"step_result:{step_run_id}")
        if not isinstance(plan, (CuratorCommitPlan, CuratorReusePlan)) or (
            plan.plan_digest != plan_digest
        ):
            msg = "Curator producer has no matching immutable completion plan"
            raise StoreIntegrityError(msg)
        if isinstance(plan, CuratorReusePlan):
            self._reuse_metadata(plan, read)
            return plan
        for path in (TablePath.EXECUTIONS.value, TablePath.STEPS.value):
            read.verify_effect(plan, path)
        execution = plan.table(TablePath.EXECUTIONS.value)
        proof = None
        inventory = None
        if execution is not None:
            row = read.effect_row(plan, TablePath.EXECUTIONS.value)
            proof = sealed_curator_cache_proof(row["metadata"], success=row["success"])
            inventory = sealed_curator_carriers(row["metadata"], success=row["success"])
        if proof != plan.cache_proof or inventory != plan.carrier_inventory:
            msg = "Curator proof or inventory differs from its completed execution evidence"
            raise StoreIntegrityError(msg)
        self._terminal(plan, read)
        return plan

    def read_result(self, step_run_id: str, plan_digest: str) -> AcceptedCuratorResult:
        """Verify complete effects, including a successful empty output result."""
        with self.committer._read_snapshot() as read:
            return self._read_result(step_run_id, plan_digest, read)

    def _recorded_outputs(
        self, step_run_id: str, plan_digest: str, read: RetainedReadSnapshot
    ) -> tuple[AcceptedRole, ...]:
        """Read output membership without the content that it names."""
        plan = self._metadata(step_run_id, plan_digest, read)
        if isinstance(plan, CuratorReusePlan):
            return self._recorded_outputs(
                plan.source.step_run_id, plan.source.plan_digest, read
            )
        items = {
            item.occurrence.address: item.occurrence
            for item in plan.projection.occurrences
        }
        return tuple(
            AcceptedRole(
                group.role,
                tuple(
                    RecordedArtifact(
                        AcceptedCuratorOccurrence(
                            step_run_id=plan.step_run_id,
                            plan_digest=plan.plan_digest,
                            address=address,
                        ),
                        items[address],
                    )
                    for address in group.occurrences
                ),
            )
            for group in plan.projection.outputs
        )

    def _read_result(
        self, step_run_id: str, plan_digest: str, read: RetainedReadSnapshot
    ) -> AcceptedCuratorResult:
        plan = self._metadata(step_run_id, plan_digest, read)
        for path in curator_table_paths():
            if path not in {TablePath.EXECUTIONS.value, TablePath.STEPS.value}:
                read.verify_effect(plan, path)
        if isinstance(plan, CuratorReusePlan):
            source = self._read_result(
                plan.source.step_run_id, plan.source.plan_digest, read
            )
            return AcceptedCuratorResult(
                plan,
                source.projection,
                source.artifacts,
                source.outputs,
                self._terminal(plan, read),
            )
        registered = ArtifactTypeDef.get_all()
        content = read_stored_content(
            {
                item.occurrence.artifact_id: item.occurrence.artifact_type
                for item in plan.projection.occurrences
            },
            read,
            verified=plan.logical_commit_id,
        )
        loaded = {}
        unregistered = {}
        for item in plan.projection.occurrences:
            if item.occurrence.artifact_type not in registered:
                unregistered[item.occurrence.address] = item.occurrence.artifact_type
                continue
            artifact = content.get(item.occurrence.artifact_id)
            if (
                artifact is None
                or artifact.artifact_type != item.occurrence.artifact_type
            ):
                msg = "Curator occurrence has missing or conflicting content"
                raise StoreIntegrityError(msg)
            loaded[item.occurrence.address] = artifact
        _validate_references(plan.projection, loaded, unregistered=unregistered)
        artifacts = AcceptedContent(loaded, unregistered)
        return AcceptedCuratorResult(
            plan,
            plan.projection,
            artifacts,
            tuple(
                AcceptedRole(
                    group.role,
                    tuple(
                        artifacts.accepted(
                            AcceptedCuratorOccurrence(
                                step_run_id=plan.step_run_id,
                                plan_digest=plan.plan_digest,
                                address=address,
                            ),
                            address,
                        )
                        for address in group.occurrences
                    ),
                )
                for group in plan.projection.outputs
            ),
            self._terminal(plan, read),
        )

    def _reuse_metadata(
        self, plan: CuratorReusePlan, read: RetainedReadSnapshot
    ) -> None:
        for path in curator_table_paths():
            read.verify_effect(plan, path)
        source = self._metadata(plan.source.step_run_id, plan.source.plan_digest, read)
        if not isinstance(source, CuratorCommitPlan):
            msg = "Curator reuse must reference an original executed source"
            raise StoreIntegrityError(msg)
        admission = read_curator_admission(
            plan.admission, delta_root=self.committer.delta_root, fs=self.committer.fs
        )
        source_admission = read_curator_admission(
            source.admission, delta_root=self.committer.delta_root, fs=self.committer.fs
        )
        if not curator_source_matches(
            admission,
            source_admission,
            source.cache_proof,
            CuratorView(self.committer, admission.view, _read=read),
            cache_key=reusable_curator_cache_key(admission),
        ):
            msg = "Curator reuse no longer matches its exact admitted source proof"
            raise StoreIntegrityError(msg)
        terminal = self._terminal(plan, read)
        expected = curator_reuse_result(
            admission,
            self._terminal(source, read),
            cancellation_status=terminal.cancellation_status,
            error=terminal.error,
        )
        if terminal != expected:
            msg = "Curator reuse terminal differs from original source output and metadata"
            raise StoreIntegrityError(msg)

    def _terminal(self, plan: CuratorPlan, read: RetainedReadSnapshot) -> StepResult:
        return read_terminal_metadata(read, plan)

    def associated(
        self, reference: AcceptedCuratorOccurrence, artifact_type: str
    ) -> tuple[AcceptedArtifact, ...]:
        """Use the frozen content query; later global matches do not change it."""
        result = self.read(reference)
        for query in result.projection.queries:
            if (query.primary, query.artifact_type) == (
                reference.address,
                artifact_type,
            ):
                return tuple(
                    AcceptedArtifact(
                        result.reference(address), result.artifacts[address]
                    )
                    for address in query.members
                )
        msg = "Curator association type was not captured for this membership"
        raise StoreIntegrityError(msg)

    def parents(
        self, reference: AcceptedCuratorOccurrence
    ) -> tuple[AcceptedProducer, ...]:
        """Return selection ancestry and authored lineage without aliasing either."""
        result = self.read(reference)
        member = next(
            item
            for item in result.projection.occurrences
            if item.occurrence.address == reference.address
        )
        parents = set(member.sources)
        parents.update(
            result.reference(edge.source)
            for edge in result.projection.lineage
            if edge.target == reference.address
        )
        return tuple(sorted(parents, key=lambda item: item.model_dump_json()))


def _validate_references(
    projection: CuratorProjection,
    artifacts: Mapping[OccurrenceAddress, Artifact],
    *,
    unregistered: Collection[OccurrenceAddress] = (),
) -> None:
    """Resolve references again, except through types this process cannot read."""
    captures = {item.source: item for item in projection.references}
    for address, artifact in artifacts.items():
        definition = ArtifactTypeDef.get(artifact.artifact_type)
        if definition.reference_policy() is None:
            if address in captures:
                msg = "Curator captured references for a type without a policy"
                raise StoreIntegrityError(msg)
            continue
        capture = captures.get(address)
        if capture is None:
            msg = "Curator semantic references lack a captured policy result"
            raise StoreIntegrityError(msg)
        needed = set(capture.members) | set(capture.direct_parents)
        if not needed.isdisjoint(unregistered):
            continue
        context = ReferenceContext(
            {key: artifacts[key] for key in needed},
            direct_parents=capture.direct_parents,
        )
        references = definition.resolve_required_references(artifact, context)
        if {item.address for item in references} != set(capture.members):
            msg = "Curator semantic references differ from their captured closure"
            raise StoreIntegrityError(msg)
