"""Pair existing artifact IDs for curator lineage declarations."""

from __future__ import annotations

import logging
from collections.abc import Iterable, Mapping
from itertools import product
from typing import TYPE_CHECKING

from artisan.utils.filename import strip_extensions

if TYPE_CHECKING:
    from artisan.storage.core.artifact_store import ArtifactStore

logger = logging.getLogger(__name__)


def validate_stem_match_uniqueness(
    role_name: str,
    artifact_names: list[str],
) -> None:
    """Validate that artifacts in the stem-matched role have unique names.

    NAME grouping requires one artifact per stripped filename stem in each
    role so pairing is unambiguous.

    Args:
        role_name: Name of the role being validated (for error messages).
        artifact_names: Extension-stripped names from one input role.

    Raises:
        ValueError: If any names are duplicated.
    """
    seen: dict[str, int] = {}
    duplicates: list[str] = []
    for name in artifact_names:
        count = seen.get(name, 0)
        if count == 1:
            duplicates.append(name)
        seen[name] = count + 1

    if duplicates:
        msg = (
            f"Stem-matched role '{role_name}' has duplicate original_name values: "
            f"{sorted(duplicates)}. Each artifact in the stem-matched role must "
            f"have a unique name for NAME input grouping."
        )
        raise ValueError(msg)


def names_in_every_role(names: Mapping[str, Iterable[str]]) -> list[str]:
    """Return the names that NAME grouping can pair, in sorted order.

    Args:
        names: Extension-stripped names of nonempty input streams by role.

    Raises:
        ValueError: If no name appears in every role.
    """
    common = sorted(set.intersection(*(set(values) for values in names.values())))
    if not common:
        roles = "; ".join(
            f"{role} has {_name_sample(values)}" for role, values in names.items()
        )
        msg = (
            f"NAME found no pairs, because no file name stem appears in every input "
            f"role: {roles}. Rename the items or use another pairing strategy."
        )
        raise ValueError(msg)
    return common


def _name_sample(names: Iterable[str]) -> str:
    found = sorted(names)
    more = f" and {len(found) - 3} more" if len(found) > 3 else ""
    return ", ".join(found[:3]) + more if found else "no named items"


def _match_zip(inputs: dict[str, list[str]]) -> list[dict[str, str]]:
    """Positional matching: 1st with 1st, 2nd with 2nd, etc.

    All input lists must have the same length, unless one is empty and leaves
    nothing to match.
    """
    roles = list(inputs.keys())
    if not roles or not all(inputs.values()):
        return []

    first_role = roles[0]
    expected_len = len(inputs[first_role])
    for role, artifact_ids in inputs.items():
        if len(artifact_ids) != expected_len:
            msg = (
                f"ZIP matching requires all inputs to have same length. "
                f"'{first_role}' has {expected_len}, "
                f"'{role}' has {len(artifact_ids)}"
            )
            raise ValueError(msg)

    matched_sets: list[dict[str, str]] = []
    for i in range(expected_len):
        matched_sets.append({role: inputs[role][i] for role in roles})

    return matched_sets


def _match_cross_product(inputs: dict[str, list[str]]) -> list[dict[str, str]]:
    """All combinations: N * M * ... groups."""
    roles = list(inputs.keys())
    if not roles:
        return []

    lists = [inputs[role] for role in roles]

    matched_sets: list[dict[str, str]] = []
    for combo in product(*lists):
        matched_sets.append(dict(zip(roles, combo, strict=True)))

    return matched_sets


def _match_by_name(
    inputs: dict[str, list[str]],
    artifact_store: ArtifactStore | None,
) -> list[dict[str, str]]:
    """Match artifacts whose ``original_name`` stem appears in every role.

    Stems are computed via :func:`strip_extensions` (greedy ``strip_all=True``).
    Each role must have unique stems among artifacts with a non-null
    ``original_name``; duplicates raise ``ValueError``. For every stem present
    in all roles, emits a matched set. Raises ``ValueError`` if there is none.

    Artifacts without an ``original_name`` are silently skipped.
    """
    if artifact_store is None:
        msg = "NAME matching requires artifact_store for original_name access."
        raise RuntimeError(msg)

    if any(not ids for ids in inputs.values()):
        return []

    stems_by_role = _build_stems_by_role(inputs, artifact_store)
    common_stems = names_in_every_role(stems_by_role)

    missing = set().union(*stems_by_role.values()) - set(common_stems)
    if missing:
        logger.warning(
            "NAME matching: %d stem(s) present in some roles but not all; "
            "skipped (sample: %s)",
            len(missing),
            sorted(missing)[:5],
        )

    return [
        {role: stems_by_role[role][stem] for role in inputs} for stem in common_stems
    ]


def _build_stems_by_role(
    inputs: dict[str, list[str]],
    artifact_store: ArtifactStore,
) -> dict[str, dict[str, str]]:
    """Build per-role ``{stem: artifact_id}`` index for NAME matching.

    Loads ``original_name`` for all input IDs in one pass, strips
    extensions, and validates uniqueness within each role. Artifacts
    without an ``original_name`` are silently skipped.

    Raises:
        ValueError: If any role has duplicate stems among named artifacts.
    """
    all_ids = [aid for ids in inputs.values() for aid in ids]
    name_map = artifact_store.load_original_names(all_ids)

    skipped = len(all_ids) - len(name_map)
    if skipped:
        logger.debug(
            "NAME matching: %d artifact(s) skipped — no original_name", skipped
        )

    stems_by_role: dict[str, dict[str, str]] = {}
    for role, ids in inputs.items():
        role_stems = [
            (strip_extensions(name_map[aid]), aid) for aid in ids if aid in name_map
        ]
        validate_stem_match_uniqueness(role, [stem for stem, _ in role_stems])
        stems_by_role[role] = dict(role_stems)
    return stems_by_role
