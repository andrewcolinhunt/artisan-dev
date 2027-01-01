"""Refuse positional pairs that recorded ancestry shows are misplaced."""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from graphlib import TopologicalSorter
from itertools import permutations

from artisan.execution.inputs.common_ancestor_matching import (
    CommonAncestorMatch,
    match_by_common_ancestor,
)
from artisan.orchestration.engine.pipeline_inputs import StoredInput
from artisan.schemas.provenance.projection import AcceptedOccurrence
from artisan.storage.core.artifact_store import ArtifactStore
from artisan.storage.core.occurrence_ancestry import (
    Occurrence,
    read_occurrence_ancestry,
)
from artisan.storage.core.retained_reader import AcceptedArtifact
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.utils.filename import strip_extensions


def check_zip_ancestry(
    streams: Mapping[str, Sequence[object]],
    committer: RetainedCommitter,
    *,
    setting: str,
    lineage: bool,
) -> None:
    """Raise if ZIP separated two items that belong together.

    Two pairs are wrong when an item of one and an item of the other are more
    closely related to each other than each is to its own partner. More closely
    related means sharing every recorded ancestor that the partner shares, and at
    least one more. One item that prefers another is not enough: in a refinement
    loop, a round's outputs often share more with later rounds than with each other.

    Everything else is left to the author's order: ties, unrelated streams, and
    items passed as plain artifacts or registered IDs, which have no recorded
    producer. A wrong pair also passes when the right partners of both its items
    are missing.

    Args:
        streams: Paired items by input role. Unequal lengths are not judged.
        committer: Store that recorded the items.
        setting: Name of the caller's pairing setting, for the error message.
        lineage: Whether that setting accepts ancestry strategies
            (``ANCESTOR_DESCENDANT`` and ``COMMON_ANCESTOR``).

    Raises:
        ValueError: If any pair is wrong. The message names one and says how to
            pair the streams instead.
    """
    lengths = {len(items) for items in streams.values()}
    references = {
        role: [_reference(item) for item in items] for role, items in streams.items()
    }
    producers = [item for items in references.values() for item in items if item]
    if len(streams) < 2 or len(lengths) != 1 or lengths == {1} or not producers:
        return
    ancestry = read_occurrence_ancestry(producers, committer)
    # An item that a curator passed on is a child of the original here, so that its
    # copies in two streams are close relatives and not one item used twice.
    parents: dict[Occurrence | AcceptedOccurrence, tuple[Occurrence, ...]] = {
        copy: (original,) for copy, original in ancestry.selected.items()
    }
    parents.update(ancestry.parents.items())
    misplaced = misplaced_pairs(references, parents)
    if misplaced:
        by_ancestor_descendant: bool | None = None
        common_ancestor_pairs_once: bool | None = None
        common_ancestor_match: CommonAncestorMatch | None = None
        if lineage:
            canonical_streams = {
                role: [
                    None if item is None else ancestry.selected[item] for item in items
                ]
                for role, items in references.items()
            }
            if len(streams) == 2:
                left, right = canonical_streams.values()
                by_ancestor_descendant = _ancestor_descendant_pairs_once(
                    left, right, ancestry.parents
                )
            else:
                by_ancestor_descendant = False
            common_ancestor_pairs_once, common_ancestor_match = _common_ancestor_fit(
                canonical_streams, ancestry.parents
            )
        ids = {role: list(map(_known_id, items)) for role, items in streams.items()}
        names = _names(ids, committer)
        raise ValueError(
            _message(
                ids,
                names,
                misplaced,
                setting,
                by_ancestor_descendant=by_ancestor_descendant,
                common_ancestor_pairs_once=common_ancestor_pairs_once,
                common_ancestor_match=common_ancestor_match,
            )
        )


def _reference(item: object) -> AcceptedOccurrence | None:
    if isinstance(item, StoredInput):
        return item.producer
    return item.reference if isinstance(item, AcceptedArtifact) else None


def _known_id(item: object) -> str | None:
    """Return the artifact ID of an item that names its producer."""
    if _reference(item) is None:
        return None
    if isinstance(item, StoredInput):
        return item.artifact_id
    assert isinstance(item, AcceptedArtifact)
    return item.artifact.artifact_id


def _names(
    ids: Mapping[str, Sequence[str | None]], committer: RetainedCommitter
) -> dict[str, str]:
    store = ArtifactStore(
        committer.delta_root,
        fs=committer.fs,
        storage_options=committer.storage_options,
        files_root=committer.files_root,
    )
    found = store.load_original_names(
        sorted({item for items in ids.values() for item in items if item})
    )
    return {
        item: strip_extensions(name, strip_all=True) for item, name in found.items()
    }


@dataclass(frozen=True)
class MisplacedPair:
    """An item and a closer relative that are both paired with someone else.

    Attributes:
        position: Position of the pair.
        role: Role of the item.
        partner_role: Role of its partner and of the closer relative.
        closer_position: Position of the closer relative in ``partner_role``.
    """

    position: int
    role: str
    partner_role: str
    closer_position: int


def misplaced_pairs[T](
    streams: Mapping[str, Sequence[T | None]], parents: Mapping[T, Sequence[T]]
) -> list[MisplacedPair]:
    """Find items of different pairs that are closer to each other than to their partners.

    Args:
        streams: Items of equal-length streams by role. A pair with None is not judged.
        parents: Direct parents of every item and of every ancestor.

    Returns:
        Items separated from a closer relative, in position order. If an item
        repeats, a relative it is paired with anywhere does not count. Items whose
        relative belongs with a third item are left out, because their own pair may
        be right.
    """
    kinship = _Kinship(streams, parents)
    pairs = [
        (position, role, item, other, partner)
        for role, other in permutations(streams, 2)
        for position, (item, partner) in enumerate(
            zip(streams[role], streams[other], strict=True)
        )
        if item is not None and partner is not None
    ]
    partners: dict[tuple[str, T, str], int] = defaultdict(int)
    for _, role, item, other, partner in pairs:
        partners[role, item, other] |= kinship.bits[other, partner]
    closer = [
        kinship.closer(role, item, other, partner) & ~partners[role, item, other]
        for _, role, item, other, partner in pairs
    ]
    preferred: dict[tuple[str, T, str], int] = defaultdict(int)
    for (_, role, item, other, _), relatives in zip(pairs, closer, strict=True):
        if relatives:
            preferred[role, item, other] |= relatives
    mutual = _returned(preferred, kinship)
    misplaced: list[MisplacedPair] = []
    contested: list[MisplacedPair] = []
    for (position, role, item, other, _), relatives in zip(pairs, closer, strict=True):
        separated = relatives & mutual[role, item, other]
        if separated:
            relative = kinship.closest(role, item, separated)
            pair = MisplacedPair(position, role, other, streams[other].index(relative))
            nearer = kinship.closer(other, relative, role, item)
            third = nearer & mutual[other, relative, role]
            (contested if third else misplaced).append(pair)
    return sorted(misplaced or contested, key=lambda pair: pair.position)


def _returned[T](
    preferred: Mapping[tuple[str, T, str], int], kinship: _Kinship[T]
) -> dict[tuple[str, T, str], int]:
    """Keep the items of each other stream that prefer this item in return."""
    choosers: dict[tuple[str, str], int] = defaultdict(int)
    for role, item, other in preferred:
        choosers[role, other] |= kinship.bits[role, item]
    mutual: dict[tuple[str, T, str], int] = defaultdict(int)
    for (role, item, other), relatives in preferred.items():
        for relative in kinship.members(relatives & choosers[other, role]):
            if preferred[other, relative, role] & kinship.bits[role, item]:
                mutual[role, item, other] |= kinship.bits[other, relative]
    return mutual


class _Kinship[T]:
    """Shared ancestry of stream items, with one bit per distinct item of a stream.

    An ancestor is reduced to the set of items that descend from it, so ancestors
    with the same descendants count once, however long the shared history is.
    """

    def __init__(
        self,
        streams: Mapping[str, Sequence[T | None]],
        parents: Mapping[T, Sequence[T]],
    ) -> None:
        self._items = [
            (role, item)
            for role, items in streams.items()
            for item in dict.fromkeys(items)
            if item is not None
        ]
        self.bits = {member: 1 << index for index, member in enumerate(self._items)}
        self._streams: dict[str, int] = defaultdict(int)
        self._descendants = dict.fromkeys(parents, 0)
        for (role, item), bit in self.bits.items():
            self._streams[role] |= bit
            self._descendants[item] |= bit
        for ancestor in reversed(tuple(TopologicalSorter(parents).static_order())):
            for parent in parents[ancestor]:
                self._descendants[parent] |= self._descendants[ancestor]
        self._ancestors: dict[int, list[int]] = defaultdict(list)
        for descendants in set(self._descendants.values()):
            for bit in _single_bits(descendants):
                self._ancestors[bit].append(descendants)

    def closer(self, role: str, item: T, other: str, partner: T) -> int:
        """Return the items of ``other`` that share strictly more than ``partner``."""
        shared, extra = self._streams[other], 0
        for descendants in self._ancestors[self.bits[role, item]]:
            if descendants & self.bits[other, partner]:
                shared &= descendants
            else:
                extra |= descendants
        return shared & extra & ~self.bits.get((other, item), 0)

    def closest(self, role: str, item: T, others: int) -> T:
        """Return one of ``others`` such that none shares strictly more with ``item``."""
        for descendants in self._ancestors[self.bits[role, item]]:
            others = others & descendants or others
        return next(self.members(others))

    def members(self, bits: int) -> Iterator[T]:
        """Yield the items behind these bits, in stream order."""
        for bit in _single_bits(bits):
            yield self._items[bit.bit_length() - 1][1]


def _single_bits(bits: int) -> Iterator[int]:
    while bits:
        lowest = bits & -bits
        yield lowest
        bits ^= lowest


def _ancestor_descendant_pairs_once[T](
    left: Sequence[T | None],
    right: Sequence[T | None],
    parents: Mapping[T, Sequence[T]],
) -> bool:
    """Return whether ANCESTOR_DESCENDANT would give every item one partner.

    It pairs each item of the descending stream with its nearest ancestor in the
    other stream, and needs a recorded producer for every item.
    """
    above = {item for item in left if item is not None}
    below = {item for item in right if item is not None}
    if not len(above) == len(below) == len(left):
        return False
    if _descends(above, below, parents):
        if _descends(below, above, parents):
            return False
        above, below = below, above
    matches = [_nearest({item}, above, parents) for item in below]
    return all(len(found) == 1 for found in matches) and set().union(*matches) == above


def _common_ancestor_fit[T](
    streams: Mapping[str, Sequence[T | None]],
    parents: Mapping[T, Sequence[T]],
) -> tuple[bool, CommonAncestorMatch | None]:
    """Check whether COMMON_ANCESTOR gives every item one partner, plus its fit."""
    if len(streams) < 2 or any(
        item is None for items in streams.values() for item in items
    ):
        return False, None
    typed_streams: dict[str, list[T]] = {
        role: [item for item in items if item is not None]
        for role, items in streams.items()
    }
    try:
        result = match_by_common_ancestor(typed_streams, parents)
    except ValueError:
        return False, None
    expected = len(next(iter(typed_streams.values())))
    pairs_once = len(result.tuples) == expected and not any(
        result.unmatched_by_role.values()
    )
    return pairs_once, result


def _common_ancestor_pairs_once[T](
    streams: Mapping[str, Sequence[T | None]],
    parents: Mapping[T, Sequence[T]],
) -> bool:
    """Return whether COMMON_ANCESTOR would give every item one partner."""
    pairs_once, _ = _common_ancestor_fit(streams, parents)
    return pairs_once


def _descends[T](
    items: set[T], others: set[T], parents: Mapping[T, Sequence[T]]
) -> bool:
    direct = {parent for item in items for parent in parents[item]}
    return bool(_nearest(direct, others, parents))


def _nearest[T](
    start: set[T], targets: set[T], parents: Mapping[T, Sequence[T]]
) -> set[T]:
    """Return the targets that are the fewest steps back from ``start``."""
    seen, frontier = set(start), start
    while frontier and not frontier & targets:
        frontier = {parent for item in frontier for parent in parents[item]} - seen
        seen |= frontier
    return frontier & targets


def _message(
    streams: Mapping[str, Sequence[str | None]],
    names: Mapping[str, str],
    misplaced: Sequence[MisplacedPair],
    setting: str,
    *,
    by_ancestor_descendant: bool | None,
    common_ancestor_pairs_once: bool | None,
    common_ancestor_match: CommonAncestorMatch | None,
) -> str:
    """Name one misplaced pair and a fix.

    ``by_ancestor_descendant`` and ``common_ancestor_pairs_once`` are ``None``
    when the caller's setting does not accept ancestry strategies.
    """
    first = misplaced[0]
    item, partner, relative = (
        (role, streams[role][position] or "")
        for role, position in (
            (first.role, first.position),
            (first.partner_role, first.position),
            (first.partner_role, first.closer_position),
        )
    )
    if by_ancestor_descendant:
        advice = (
            f"One of these streams descends from the other, so "
            f"{setting}=GroupByStrategy.ANCESTOR_DESCENDANT pairs them."
        )
    elif common_ancestor_pairs_once:
        advice = (
            f"These streams descend from common ancestors, so "
            f"{setting}=GroupByStrategy.COMMON_ANCESTOR pairs them."
        )
    elif _paired_by_name(streams, names, item[1], relative[1]):
        advice = (
            f"Related items have the same name, so {setting}=GroupByStrategy.NAME "
            f"pairs them."
        )
    else:
        advice = (
            "Pair the streams before items are dropped or reordered, rerun failed "
            "units, or run one operation on the other's output."
        )
        if by_ancestor_descendant is not None:
            if (
                common_ancestor_match is not None
                and common_ancestor_match.tuples
                and any(common_ancestor_match.unmatched_by_role.values())
            ):
                advice += (
                    " Neither ANCESTOR_DESCENDANT nor COMMON_ANCESTOR would give "
                    f"every item exactly one partner here (COMMON_ANCESTOR would "
                    f"pair {len(common_ancestor_match.tuples)} tuple(s) and drop "
                    "unmatched items)."
                )
            else:
                advice += (
                    " Neither ANCESTOR_DESCENDANT nor COMMON_ANCESTOR would give "
                    "every item exactly one partner here."
                )
    affected = len({pair.position for pair in misplaced})
    return (
        f"ZIP pairs items by position, and recorded ancestry shows that at least "
        f"{affected} of {len(streams[first.role])} pairs are misplaced. At index "
        f"{first.position}, {_label(*item, names)} is paired with "
        f"{_label(*partner, names)}, but shares more ancestry with "
        f"{_label(*relative, names)} at index {first.closer_position}. "
        f"Curators such as Filter can drop or reorder items, and failed "
        f"units leave gaps. {advice} If this order is intended, pass "
        f"{first.partner_role!r} as a list of artifact IDs in that order instead of "
        f"output references. ZIP does not check registered IDs."
    )


def _label(role: str, artifact_id: str, names: Mapping[str, str]) -> str:
    return f"{role} {names.get(artifact_id, '')}".strip() + f" (artifact {artifact_id})"


def _paired_by_name(
    streams: Mapping[str, Sequence[str | None]],
    names: Mapping[str, str],
    item: str,
    relative: str,
) -> bool:
    """Return whether NAME would pair these two, given that it needs unique names."""
    used = [[names.get(value or "") for value in ids] for ids in streams.values()]
    unique = all(max(Counter(values).values()) == 1 for values in used)
    return unique and item in names and names[item] == names.get(relative)
