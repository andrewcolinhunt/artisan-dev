"""Validate a stream of output drafts and record their occurrences as they pass."""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Mapping, Sequence
from typing import cast

from artisan.execution.exceptions import ArtifactValidationError
from artisan.execution.lineage.validation import (
    validate_artifacts_match_specs,
    validate_lineage_completeness,
    validate_lineage_integrity,
)
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.execution.artifact_result import ArtifactEmission, ArtifactResult
from artisan.schemas.provenance.lineage_mapping import LineageMapping
from artisan.schemas.provenance.occurrence import OccurrenceAddress
from artisan.schemas.provenance.projection import (
    BoundaryProjection,
    OccurrenceRelation,
    ProjectedOccurrence,
    RoleOccurrences,
)
from artisan.schemas.specs.output_spec import OutputSpec


def validate_stream_outputs(output_specs: Mapping[str, OutputSpec]) -> None:
    """Require static output roles whose parents are all operation inputs.

    Raises:
        ArtifactValidationError: If an operation cannot stream these outputs.
    """
    if not output_specs:
        msg = "Artifact streams require static output roles"
        raise ArtifactValidationError(msg)
    for role, spec in output_specs.items():
        if spec.derives_from is None or set(spec.derives_from) != {"inputs"}:
            msg = f"Stream output {role!r} requires explicit input-parent lineage"
            raise ArtifactValidationError(msg)


def require_stream_roles(
    output_specs: Mapping[str, OutputSpec], emitted: Mapping[str, Sequence[object]]
) -> None:
    """Require a finished stream to have filled every required output role.

    Raises:
        ArtifactValidationError: If a required role received no draft.
    """
    for role, spec in output_specs.items():
        if spec.required and not emitted.get(role):
            msg = f"Missing required output role: {role}"
            raise ArtifactValidationError(msg)


def validate_emission(
    value: object, input_ids: dict[str, set[str]], output_specs: dict[str, OutputSpec]
) -> tuple[ArtifactEmission, ArtifactResult]:
    """Check one streamed draft and its parents.

    Args:
        value: The object that the stream yielded.
        input_ids: Admitted artifact IDs by input role.
        output_specs: Declared outputs by role.

    Returns:
        The emission, and the same draft as a result with explicit lineage.

    Raises:
        TypeError: If the stream yielded something else.
        ArtifactValidationError: If the artifact is finalized or breaks its spec.
        LineageCompletenessError: If a required parent role is missing.
        LineageIntegrityError: If a parent is not an admitted input.
    """
    if not isinstance(value, ArtifactEmission):
        msg = "Artifact streams must yield ArtifactEmission values"
        raise TypeError(msg)
    emission = ArtifactEmission.model_validate(value)
    if emission.artifact.artifact_id is not None:
        msg = "Artifact streams must emit draft artifacts"
        raise ArtifactValidationError(msg)
    result = ArtifactResult()
    result.add_artifact(
        emission.role,
        emission.artifact,
        sources={role: list(ids) for role, ids in emission.sources.items()},
    )
    validate_artifacts_match_specs(
        result.artifacts, output_specs, check_required_roles=False
    )
    validate_lineage_integrity(
        result.lineage, {}, result.artifacts, output_specs, prepared_input_ids=input_ids
    )
    validate_lineage_completeness(result.artifacts, output_specs, result.lineage)
    return emission, result


class StreamedOccurrences:
    """Finalize drafts and keep their identities, roles and parents.

    Artifact content is not kept, so memory grows only with the number of drafts.
    """

    def __init__(
        self,
        boundary: BoundaryProjection,
        output_specs: dict[str, OutputSpec],
        *,
        invocation_id: str,
        step_number: int,
    ) -> None:
        """Bind the admitted inputs, which every streamed parent must name.

        Args:
            boundary: Projection of the admitted inputs alone.
            output_specs: Declared outputs by role.
            invocation_id: Producer identity of every streamed occurrence.
            step_number: Origin step given to each finalized artifact.
        """
        self._boundary = boundary
        self._specs = output_specs
        self._invocation_id = invocation_id
        self._step_number = step_number
        identities = {item.address: item.artifact_id for item in boundary.occurrences}
        self._inputs: dict[str, dict[str, OccurrenceAddress]] = {}
        for group in boundary.boundary_inputs:
            members = self._inputs.setdefault(group.role, {})
            for address in group.occurrences:
                members.setdefault(identities[address], address)
        self._input_ids = {role: set(items) for role, items in self._inputs.items()}
        self._produced: list[ProjectedOccurrence] = []
        self._exports: dict[str, list[OccurrenceAddress]] = {
            role: [] for role in output_specs
        }
        self._parents: list[OccurrenceRelation] = []

    def record(self, value: object) -> Artifact:
        """Finalize one emission of a stream and record its occurrence.

        A parent ID that its input role repeats names the first entry with that ID.

        Returns:
            The finalized artifact, which this record does not keep.
        """
        emission, result = validate_emission(value, self._input_ids, self._specs)
        return self._record(
            emission.role, emission.artifact, result.lineage[emission.role]
        )

    def record_result(self, result: ArtifactResult) -> list[Artifact]:
        """Finalize a complete result, whose artifacts may descend from each other.

        Returns:
            The finalized artifacts in role order, which this record does not keep.
        """
        validate_artifacts_match_specs(
            result.artifacts, self._specs, allow_dynamic_outputs=True
        )
        validate_lineage_integrity(
            result.lineage,
            {},
            result.artifacts,
            self._specs,
            prepared_input_ids=self._input_ids,
        )
        validate_lineage_completeness(result.artifacts, self._specs, result.lineage)
        finalized = []
        for role, artifacts in result.artifacts.items():
            parents: dict[int, list[LineageMapping]] = defaultdict(list)
            for mapping in result.lineage[role]:
                parents[mapping.draft_index].append(mapping)
            for index, artifact in enumerate(artifacts):
                finalized.append(self._record(role, artifact, parents[index]))
        return finalized

    def _address(self, role: str, index: int) -> OccurrenceAddress:
        return OccurrenceAddress(
            invocation_id=self._invocation_id, role=role, index=index
        )

    def _record(
        self, role: str, draft: Artifact, lineage: Sequence[LineageMapping]
    ) -> Artifact:
        sources = dict.fromkeys(
            self._address(item.source_role, item.source_output_index)
            if item.source_output_index is not None
            else self._inputs[item.source_role][cast(str, item.source_artifact_id)]
            for item in lineage
        )
        if draft.is_draft:
            draft.origin_step_number = self._step_number
        artifact = draft.finalize()
        members = self._exports.setdefault(role, [])
        address = self._address(role, len(members))
        members.append(address)
        self._produced.append(
            ProjectedOccurrence(
                address=address,
                artifact_id=cast(str, artifact.artifact_id),
                artifact_type=artifact.artifact_type,
            )
        )
        self._parents.extend(
            OccurrenceRelation(source=source, target=address) for source in sources
        )
        return artifact

    def project(self) -> BoundaryProjection:
        """Project the complete stream, without its required references.

        Raises:
            ArtifactValidationError: If a required output role received no draft.
        """
        require_stream_roles(self._specs, self._exports)
        relations = tuple(
            sorted(self._parents, key=lambda edge: (edge.source.key, edge.target.key))
        )
        return BoundaryProjection(
            boundary_inputs=self._boundary.boundary_inputs,
            input_attribution=self._boundary.input_attribution,
            occurrences=(*self._boundary.occurrences, *self._produced),
            exports=tuple(
                RoleOccurrences(role=role, occurrences=tuple(members))
                for role, members in self._exports.items()
            ),
            parents=relations,
            associations=relations,
            frozen_context=self._boundary.frozen_context,
        )
