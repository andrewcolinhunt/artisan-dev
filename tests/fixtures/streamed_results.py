"""Admitted deliveries sealed from a stream of drafts."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from tempfile import TemporaryDirectory

from fsspec import AbstractFileSystem

from artisan.execution.lineage.graph import OccurrenceGraph
from artisan.execution.lineage.stream import StreamedOccurrences
from artisan.schemas import Artifact, ArtifactEmission, OutputSpec
from artisan.schemas.composites.plan import ExecutionRecipe, OutputContract
from artisan.schemas.execution.assignment import (
    AssignmentAttempt,
    AssignmentIdentity,
    DeliveryIdentity,
    SealedDelivery,
    SuccessfulDelivery,
)
from artisan.schemas.execution.store_view import StoreView
from artisan.schemas.provenance.occurrence import OccurrenceAddress
from artisan.schemas.provenance.projection import BoundaryProjection
from artisan.storage.io.admission import publish_reference_admission
from artisan.storage.io.bounded_io import BATCH_BYTES
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.streamed_seal import StreamedResultWriter, stage_streamed_result
from fixtures.retained_results import RetainedCase


@dataclass
class StreamedCase:
    """Declared outputs, and inputs whose content stays in the store."""

    outputs: dict[str, OutputSpec]
    inputs: Mapping[str, list[Artifact]] = field(default_factory=dict)
    step_run_id: str = "a" * 32

    def __post_init__(self) -> None:
        graph = OccurrenceGraph()
        for role, artifacts in self.inputs.items():
            graph.declare_input_role(role)
            for artifact in artifacts:
                graph.add_input(role, artifact)
        self.boundary: BoundaryProjection = graph.project({}, {})
        self.artifacts: dict[OccurrenceAddress, Artifact] = {
            address: node.artifact for address, node in graph.nodes.items()
        }

    @property
    def recipe(self) -> ExecutionRecipe:
        recipe = RetainedCase(self.boundary, self.artifacts, {}).recipe
        return recipe.model_copy(
            update={
                "definition": recipe.definition.model_copy(update={"kind": "curator"}),
                "outputs": tuple(
                    OutputContract(
                        role=role,
                        artifact_type=spec.artifact_type,
                        required=spec.required,
                        parent_kind="inputs",
                        parent_roles=tuple((spec.derives_from or {})["inputs"]),
                    )
                    for role, spec in self.outputs.items()
                ),
            }
        )

    def attempt(self) -> AssignmentAttempt:
        return AssignmentAttempt(
            assignment=AssignmentIdentity(step_run_id=self.step_run_id, unit_index=0),
            attempt=0,
            generation=0,
            recipe_digest=self.recipe.digest,
            software_digest="c" * 64,
            input_context_digest=self.boundary.input_context_digest,
        )

    def seal(
        self,
        staging_root: str,
        emissions: Iterable[ArtifactEmission],
        *,
        fs: AbstractFileSystem,
        max_bytes: int = BATCH_BYTES,
    ) -> SealedDelivery:
        with TemporaryDirectory() as scratch:
            occurrences = StreamedOccurrences(
                self.boundary, self.outputs, invocation_id="work", step_number=7
            )
            writer = StreamedResultWriter(
                occurrences, Path(scratch), max_bytes=max_bytes
            )
            for emission in emissions:
                writer.add(emission)
            completion = SuccessfulDelivery(
                delivery=DeliveryIdentity.new(self.attempt()),
                computation_complete=True,
                cleanup_complete=True,
                read_beyond_inputs=False,
            )
            return stage_streamed_result(
                staging_root, completion, writer.finish(), fs=fs
            )

    def admit(self, committer: RetainedCommitter) -> None:
        attempt = self.attempt()
        reference = publish_reference_admission(
            attempt,
            self.recipe,
            self.boundary,
            step_number=7,
            delta_root=committer.delta_root,
            fs=committer.fs,
            verify_stored=lambda _: None,
            view=StoreView(sequence=0, commits_digest="0" * 32),
        )
        committer.journal.admit(attempt, admission_digest=reference.record_digest)
