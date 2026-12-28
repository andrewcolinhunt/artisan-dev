"""Scientific cache identity independent of fresh consuming occurrence owners."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from artisan.errors import StoreIntegrityError
from artisan.schemas.composites.plan import ExecutionRecipe
from artisan.schemas.execution.assignment import AssignmentAttempt
from artisan.schemas.execution.cache_reuse import MissReason
from artisan.schemas.provenance.occurrence import OccurrenceAddress
from artisan.schemas.provenance.projection import BoundaryProjection
from artisan.utils.hashing import canonical_json_bytes, compute_content_digest


def ineligible_reason(
    *, skip_cache: bool, cacheable: bool, software_cacheable: bool
) -> MissReason | None:
    """Say why a step cannot reuse anything, before any lookup."""
    if skip_cache:
        return MissReason.DISABLED
    if not cacheable:
        return MissReason.OPERATION_NOT_CACHEABLE
    if not software_cacheable:
        return MissReason.SOFTWARE_NOT_QUALIFIED
    return None


def cache_eligible(recipe: ExecutionRecipe, attempt: AssignmentAttempt) -> bool:
    """Return whether this science and software can ever share cached results."""
    return (
        recipe.cacheable
        and attempt.software_cacheable
        and attempt.replay_of_execution_run_id is None
    )


def retained_match_key(
    recipe: ExecutionRecipe,
    attempt: AssignmentAttempt,
    inputs: BoundaryProjection,
) -> str | None:
    """Digest what decides a unit's result, or return None if it can never be reused.

    The key covers the recipe, the software and the content of the inputs with their
    roles, order and links. It leaves out which executions produced the inputs. The
    attempt stores it, so nothing recomputes the key of a recorded unit. A matching
    result still requires its durable winner and completed commit before reuse.
    """
    attempt = AssignmentAttempt.model_validate(attempt)
    inputs = BoundaryProjection.model_validate(inputs)
    if (
        recipe.digest != attempt.recipe_digest
        or inputs.input_context_digest != attempt.input_context_digest
    ):
        msg = "A match key requires the exact admitted recipe and input context"
        raise ValueError(msg)
    if not cache_eligible(recipe, attempt):
        return None
    semantics, _ = _input_semantics(inputs)
    return _digest(recipe, attempt, semantics)


def with_match_key(
    attempt: AssignmentAttempt, recipe: ExecutionRecipe, inputs: BoundaryProjection
) -> AssignmentAttempt:
    """Return an attempt that stores its match key, before it is admitted."""
    key = retained_match_key(recipe, attempt, inputs)
    return attempt.model_copy(update={"match_key": key})


def match_inputs(
    original: BoundaryProjection, current: BoundaryProjection
) -> dict[OccurrenceAddress, OccurrenceAddress]:
    """Map each input of an earlier unit to the one in its place in a unit that reuses it.

    Units with equal match keys number their inputs in the same order.

    Raises:
        StoreIntegrityError: If the units do not hold equal content at every position.
    """
    (_, earlier), (_, later) = _input_semantics(original), _input_semantics(current)
    if _content(original, earlier) != _content(current, later):
        msg = "A reused unit holds other input content than the unit that ran"
        raise StoreIntegrityError(msg)
    return dict(zip(earlier, later, strict=True))


def _digest(
    recipe: ExecutionRecipe,
    attempt: AssignmentAttempt,
    semantics: dict[str, Any],
) -> str:
    descriptor = {
        "recipe": recipe.digest,
        "software": attempt.software_digest,
        "inputs": semantics,
    }
    return compute_content_digest(
        b"artisan.retained-cache\0" + canonical_json_bytes(descriptor)
    )


def input_artifact_ids(inputs: BoundaryProjection) -> dict[str, tuple[str, ...]]:
    """List the content of each input role, linked artifacts included."""
    semantics, _ = _input_semantics(inputs)
    links = [
        (item["primary"], item["members"]) for item in semantics["associations"]
    ] + [
        (item["source"], [*item["members"], *item["direct_parents"]])
        for item in semantics["references"]
    ]
    roles: dict[str, set[int]] = {}
    for group in [*semantics["roles"], *semantics.get("constants", [])]:
        members = set(group["members"])
        for source, linked in links:
            if source in members:
                members.update(linked)
        roles.setdefault(group["role"], set()).update(members)
    return {
        role: tuple(
            semantics["content"][slot]["artifact_id"] for slot in sorted(members)
        )
        for role, members in roles.items()
    }


def _input_semantics(
    inputs: BoundaryProjection,
) -> tuple[dict[str, Any], tuple[OccurrenceAddress, ...]]:
    """Describe a unit's inputs by position, and list the inputs in that order."""
    slots: dict[OccurrenceAddress, int] = {}

    def slot(address: OccurrenceAddress) -> int:
        return slots.setdefault(address, len(slots))

    roles = [
        {
            "role": group.role,
            "members": [slot(address) for address in group.occurrences],
        }
        for group in inputs.boundary_inputs
    ]
    associations = [
        {
            "primary": slot(capture.primary),
            "artifact_type": capture.artifact_type,
            "members": [slot(address) for address in capture.members],
        }
        for capture in inputs.frozen_context.associations
    ]
    references = [
        {
            "source": slot(capture.source),
            "members": [slot(address) for address in capture.members],
            "direct_parents": [slot(address) for address in capture.direct_parents],
        }
        for capture in inputs.frozen_context.references
    ]
    constants = [
        {
            "call_path": list(capture.call_path),
            "role": capture.role,
            "members": [slot(address) for address in capture.occurrences],
        }
        for capture in inputs.frozen_context.constants
    ]
    descriptor = {
        "roles": roles,
        "content": _content(inputs, slots),
        "associations": associations,
        "references": references,
    }
    if constants:
        descriptor["constants"] = constants
    return descriptor, tuple(slots)


def _content(
    inputs: BoundaryProjection, addresses: Iterable[OccurrenceAddress]
) -> list[dict[str, str]]:
    occurrences = {item.address: item for item in inputs.occurrences}
    return [
        {
            "artifact_id": occurrences[address].artifact_id,
            "artifact_type": occurrences[address].artifact_type,
        }
        for address in addresses
    ]
