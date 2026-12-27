"""Validation helpers for execution artifacts and lineage."""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from artisan.execution.exceptions import (
    ArtifactValidationError,
    LineageCompletenessError,
    LineageIntegrityError,
)
from artisan.execution.inputs._validation import is_hex_id
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.artifact.types import ArtifactTypes
from artisan.schemas.provenance.lineage_mapping import LineageMapping
from artisan.schemas.specs.output_spec import OutputSpec


def validate_artifacts_match_specs(
    artifacts: dict[str, list[Artifact]],
    output_specs: dict[str, OutputSpec],
    *,
    allow_dynamic_outputs: bool = False,
    check_required_roles: bool = True,
) -> None:
    """Verify artifacts satisfy output specs (presence, types, no extras).

    Only curators may allow dynamic output roles, and only with empty specs.

    Raises:
        ArtifactValidationError: On missing roles, empty required lists,
            type mismatches, or undeclared output roles.
    """
    validate_types_match_specs(
        {
            role: [artifact.artifact_type for artifact in values]
            for role, values in artifacts.items()
        },
        output_specs,
        allow_dynamic_outputs=allow_dynamic_outputs,
        check_required_roles=check_required_roles,
    )


def validate_types_match_specs(
    artifact_types: Mapping[str, Sequence[str]],
    output_specs: dict[str, OutputSpec],
    *,
    allow_dynamic_outputs: bool = False,
    check_required_roles: bool = True,
) -> None:
    """Verify output specs from the ordered artifact types in each role.

    Raises:
        ArtifactValidationError: As ``validate_artifacts_match_specs`` does.
    """
    for role, spec in output_specs.items():
        if check_required_roles and spec.required and role not in artifact_types:
            msg = f"Missing required output role: {role}"
            raise ArtifactValidationError(msg)
        if role not in artifact_types:
            continue
        if not artifact_types[role] and spec.required:
            msg = f"Empty artifact list for required role: {role}"
            raise ArtifactValidationError(msg)
        for artifact_type in artifact_types[role]:
            if not ArtifactTypes.matches(spec.artifact_type, artifact_type):
                msg = (
                    f"Artifact type mismatch for role '{role}': "
                    f"expected {spec.artifact_type!r}, got {artifact_type!r}"
                )
                raise ArtifactValidationError(msg)

    if output_specs or not allow_dynamic_outputs:
        extra_roles = set(artifact_types) - set(output_specs)
        if extra_roles:
            msg = f"Unexpected output roles: {extra_roles}"
            raise ArtifactValidationError(msg)


def validate_lineage_completeness(
    artifacts: dict[str, list[Artifact]],
    output_specs: dict[str, OutputSpec],
    lineage: dict[str, list[LineageMapping]],
) -> None:
    """Require every derived occurrence to declare all required parent roles.

    Raises:
        LineageCompletenessError: If a role or required parent is missing.
    """
    missing = set(artifacts) - set(lineage)
    if missing:
        msg = f"Missing lineage for output roles: {sorted(missing)}"
        raise LineageCompletenessError(msg)
    for role, artifact_list in artifacts.items():
        spec = output_specs.get(role)
        required_roles = (
            {
                (kind, parent_role)
                for kind, roles in (spec.derives_from or {}).items()
                for parent_role in roles
                if parent_role not in spec.optional_parent_roles
            }
            if spec
            else set()
        )
        roles_by_index: dict[int, set[tuple[str, str]]] = {}
        for mapping in lineage[role]:
            kind = "outputs" if mapping.source_output_index is not None else "inputs"
            roles_by_index.setdefault(mapping.draft_index, set()).add(
                (kind, mapping.source_role)
            )
        for index in range(len(artifact_list)):
            missing_roles = required_roles - roles_by_index.get(index, set())
            if missing_roles:
                missing_names = sorted(
                    f"{kind}.{parent_role}" for kind, parent_role in missing_roles
                )
                msg = (
                    f"Output {role!r}[{index}] is missing lineage mappings "
                    f"from source roles: {missing_names}"
                )
                raise LineageCompletenessError(msg)


def _lineage_contract(
    target_role: str,
    output_specs: dict[str, OutputSpec],
) -> dict[str, set[str]]:
    """Return the roles allowed in each parent namespace for an emitted role."""
    if not output_specs:
        return {"inputs": set()}
    spec = output_specs.get(target_role)
    if spec is None or spec.derives_from is None:
        msg = f"Artifact output role {target_role!r} must declare derives_from"
        raise LineageIntegrityError(msg)
    return {kind: set(roles) for kind, roles in spec.derives_from.items()}


def _validate_mapping_reference(
    mapping: LineageMapping,
    input_ids: dict[str, set[str]],
    output_artifacts: dict[str, list[Artifact]],
    reference_kind: str,
) -> None:
    """Check a source in its explicitly declared input or output namespace."""
    if reference_kind == "inputs":
        if mapping.source_artifact_id is None:
            msg = "Input lineage requires source_artifact_id"
            raise LineageIntegrityError(msg)
        if not is_hex_id(mapping.source_artifact_id):
            msg = f"Malformed source ID: {mapping.source_artifact_id!r}"
            raise LineageIntegrityError(msg)
        if mapping.source_artifact_id not in input_ids.get(mapping.source_role, set()):
            msg = (
                f"Lineage references non-existent input source {mapping.source_artifact_id} "
                f"in role {mapping.source_role!r}"
            )
            raise LineageIntegrityError(msg)
    else:
        index = mapping.source_output_index
        if index is None:
            msg = "Output lineage requires source_output_index"
            raise LineageIntegrityError(msg)
        if not 0 <= index < len(output_artifacts.get(mapping.source_role, [])):
            msg = f"Lineage references non-existent output source {mapping.source_role!r}[{index}]"
            raise LineageIntegrityError(msg)


def resolve_input_index(
    mapping: LineageMapping,
    input_artifact_ids: dict[str, list[str]],
    *,
    invocation_id: str,
) -> int:
    """Resolve a parent to its exact input position without merging equal IDs.

    Args:
        mapping: One input-parent declaration.
        input_artifact_ids: Ordered IDs in each input role.
        invocation_id: Consuming invocation that owns the input positions.

    Returns:
        The declared or uniquely resolved index in the source input role.

    Raises:
        LineageIntegrityError: If the owner, position, or identity is invalid,
            or an ID-only reference matches more than one input position.
    """
    if not invocation_id:
        msg = "Exact lineage resolution requires an invocation identity"
        raise LineageIntegrityError(msg)
    if mapping.source_artifact_id is None:
        msg = "Input lineage requires source_artifact_id"
        raise LineageIntegrityError(msg)
    values = input_artifact_ids.get(mapping.source_role, [])
    if mapping.source_input_index is not None:
        if mapping.source_invocation != invocation_id:
            msg = "Input lineage belongs to another invocation"
            raise LineageIntegrityError(msg)
        index = mapping.source_input_index
        if not 0 <= index < len(values):
            msg = "Input lineage index is outside the referenced role"
            raise LineageIntegrityError(msg)
        if values[index] != mapping.source_artifact_id:
            msg = "Input lineage expected artifact identity does not match"
            raise LineageIntegrityError(msg)
        return index
    matches = [
        index
        for index, artifact_id in enumerate(values)
        if artifact_id == mapping.source_artifact_id
    ]
    if len(matches) != 1:
        msg = "Input ID lineage is missing or ambiguous; use an exact occurrence"
        raise LineageIntegrityError(msg)
    return matches[0]


def validate_lineage_integrity(
    lineage: dict[str, list[LineageMapping]],
    input_artifact_ids: dict[str, list[str]],
    output_artifacts: dict[str, list[Artifact]],
    output_specs: dict[str, OutputSpec],
    *,
    prepared_input_ids: dict[str, set[str]] | None = None,
    invocation_id: str | None = None,
) -> None:
    """Validate explicit role coverage, contracts, references, and uniqueness.

    Different parents in the same role are valid fan-in. Only an identical
    reference for the same target occurrence is a duplicate. Supplying the
    consuming invocation enables exact ordered input resolution; precomputed
    ID sets cannot substitute for ordered inputs on that path.

    Raises:
        LineageIntegrityError: If role coverage, contracts, or references fail.
    """
    if set(lineage) != set(output_artifacts):
        msg = (
            "Lineage roles must exactly match artifact roles: "
            f"missing={sorted(set(output_artifacts) - set(lineage))}, "
            f"extra={sorted(set(lineage) - set(output_artifacts))}"
        )
        raise LineageIntegrityError(msg)
    input_ids = (
        prepared_input_ids
        if prepared_input_ids is not None
        else {role: set(ids) for role, ids in input_artifact_ids.items()}
    )
    for target_role, mappings in lineage.items():
        contract = _lineage_contract(target_role, output_specs)
        if not any(contract.values()) and mappings:
            msg = f"Root output role {target_role!r} must have empty lineage"
            raise LineageIntegrityError(msg)
        seen: set[tuple[int, str, str, str | int | None]] = set()
        for mapping in mappings:
            if not 0 <= mapping.draft_index < len(output_artifacts[target_role]):
                msg = f"Lineage references non-existent output {target_role!r}[{mapping.draft_index}]"
                raise LineageIntegrityError(msg)
            kind = "outputs" if mapping.source_output_index is not None else "inputs"
            allowed_roles = contract.get(kind, set())
            if mapping.source_role not in allowed_roles:
                msg = (
                    f"Output {target_role!r}[{mapping.draft_index}] has forbidden source role "
                    f"{mapping.source_role!r} in {kind}; allowed roles: {sorted(allowed_roles)}"
                )
                raise LineageIntegrityError(msg)
            source: str | int | None = (
                mapping.source_output_index
                if kind == "outputs"
                else mapping.source_artifact_id
            )
            if kind == "inputs" and invocation_id is not None:
                source = resolve_input_index(
                    mapping, input_artifact_ids, invocation_id=invocation_id
                )
            else:
                if mapping.source_input_index is not None:
                    msg = "Precise input lineage requires its consuming invocation"
                    raise LineageIntegrityError(msg)
                _validate_mapping_reference(mapping, input_ids, output_artifacts, kind)
            key = (
                mapping.draft_index,
                kind,
                mapping.source_role,
                source,
            )
            if key in seen:
                msg = (
                    f"Duplicate lineage mapping for output {target_role!r}[{mapping.draft_index}]: "
                    f"source role {mapping.source_role!r}"
                )
                raise LineageIntegrityError(msg)
            seen.add(key)
