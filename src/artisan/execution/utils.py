"""Shared utility helpers for execution flows.

Provides artifact finalization and curator result validation.
"""

from __future__ import annotations

from collections.abc import Mapping

from artisan.execution.exceptions import PassthroughValidationError
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.execution.cache_reuse import CACHE_REUSE_KEY
from artisan.schemas.execution.curator_result import PassthroughResult
from artisan.schemas.execution.step_admission import ADMISSION_DIGEST
from artisan.schemas.specs.output_spec import OutputSpec

_RESERVED_METADATA = {
    "timings",
    "skip_reason",
    "status",
    "cancelled",
    "skipped",
    CACHE_REUSE_KEY,
    ADMISSION_DIGEST,
}


def finalize_artifacts(
    draft_artifacts: dict[str, list[Artifact]],
) -> dict[str, list[Artifact]]:
    """Finalize all draft artifacts, computing content hashes and IDs.

    Args:
        draft_artifacts: Role -> draft artifacts to finalize.

    Returns:
        Role -> finalized artifacts.
    """
    return {
        role: [draft.finalize() for draft in drafts]
        for role, drafts in draft_artifacts.items()
    }


def validate_curator_metadata(metadata: Mapping[str, object]) -> None:
    """Reject authored metadata that would overwrite framework-owned fields."""
    if _RESERVED_METADATA.intersection(metadata):
        msg = "Curator metadata uses reserved framework keys"
        raise ValueError(msg)


def validate_passthrough_result(
    result: PassthroughResult,
    output_specs: dict[str, OutputSpec],
) -> None:
    """Validate passthrough result before staging.

    Ensures all required output roles are present in the passthrough result
    and that they contain valid artifact IDs.

    Args:
        result: PassthroughResult from a passthrough curator operation.
        output_specs: Dict of role -> OutputSpec from operation.outputs.

    Raises:
        PassthroughValidationError: If validation fails.

    Example:
        >>> result = PassthroughResult(passthrough={"filtered": ["abc123..."]})
        >>> specs = {"filtered": OutputSpec(artifact_type=ArtifactTypes.ANY)}
        >>> validate_passthrough_result(result, specs)  # No error
    """
    for role, spec in output_specs.items():
        if not spec.required:
            continue

        if role not in result.passthrough:
            message = f"Missing required output role: {role}"
            raise PassthroughValidationError(message)

        artifact_ids = result.passthrough[role]
        if not artifact_ids:
            message = f"Empty artifact ID list for required output role: {role}"
            raise PassthroughValidationError(message)
