"""Scientific cache identity independent of fresh consuming occurrence owners."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from artisan.schemas.composites.plan import ExecutionRecipe
from artisan.schemas.execution.assignment import AssignmentAttempt
from artisan.schemas.execution.cache_reuse import MissReason
from artisan.schemas.provenance.occurrence import OccurrenceAddress
from artisan.schemas.provenance.projection import BoundaryProjection
from artisan.utils.hashing import canonical_json_bytes, compute_content_digest


@dataclass(frozen=True)
class UnitKey:
    """One unit's cache key, and what explains a miss on it.

    ``content_key`` is the key without the executions that produced the inputs.
    ``producers`` lists those executions per input role.
    """

    key: str
    content_key: str
    producers: Mapping[str, tuple[Any, ...]]

    def recomputed_roles(self, earlier: UnitKey) -> tuple[str, ...]:
        """Name the roles whose equal inputs came from other executions."""
        return tuple(
            sorted(
                role
                for role, producers in self.producers.items()
                if producers != earlier.producers[role]
            )
        )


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


def retained_unit_key(
    recipe: ExecutionRecipe,
    attempt: AssignmentAttempt,
    inputs: BoundaryProjection,
) -> UnitKey | None:
    """Bind admitted science/software/input semantics, or disable ordinary reuse.

    Input admission must precede cache lookup. Fresh consuming addresses are
    normalized, while selected accepted producers remain exact. This computes
    identity only: a matching result still requires the durable winner and
    completed logical commit before either cache may return it.
    """
    attempt = AssignmentAttempt.model_validate(attempt)
    inputs = BoundaryProjection.model_validate(inputs)
    if (
        recipe.digest != attempt.recipe_digest
        or inputs.input_context_digest != attempt.input_context_digest
    ):
        msg = "Cache identity requires the exact admitted recipe and input context"
        raise ValueError(msg)
    if not cache_eligible(recipe, attempt):
        return None
    semantics = _input_semantics(inputs)
    content = [
        {key: value for key, value in item.items() if key != "producer"}
        for item in semantics["content"]
    ]
    return UnitKey(
        key=_digest(recipe, attempt, semantics),
        content_key=_digest(recipe, attempt, semantics | {"content": content}),
        producers=_role_values(semantics, "producer"),
    )


def retained_cache_key(
    recipe: ExecutionRecipe,
    attempt: AssignmentAttempt,
    inputs: BoundaryProjection,
) -> str | None:
    """Return only the key of ``retained_unit_key``."""
    unit = retained_unit_key(recipe, attempt, inputs)
    return None if unit is None else unit.key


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
    return _role_values(_input_semantics(inputs), "artifact_id")


def _role_values(semantics: dict[str, Any], field: str) -> dict[str, tuple[Any, ...]]:
    """Collect one content field of each role's inputs, linked artifacts included."""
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
        role: tuple(semantics["content"][slot][field] for slot in sorted(members))
        for role, members in roles.items()
    }


def _input_semantics(inputs: BoundaryProjection) -> dict[str, Any]:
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
    occurrences = {item.address: item for item in inputs.occurrences}
    attribution = {
        item.boundary: item.producer.model_dump(mode="json")
        if item.producer is not None
        else None
        for item in inputs.input_attribution
    }
    content = [
        {
            "artifact_id": occurrences[address].artifact_id,
            "artifact_type": occurrences[address].artifact_type,
            "producer": attribution[address],
        }
        for address in slots
    ]
    descriptor = {
        "roles": roles,
        "content": content,
        "associations": associations,
        "references": references,
    }
    if constants:
        descriptor["constants"] = constants
    return descriptor
