"""Refuse positional pairs that recorded ancestry shows are misplaced."""

from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from graphlib import TopologicalSorter
from itertools import permutations

from artisan.storage.core.occurrence_ancestry import (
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
    """Raise if ZIP separated an item from one that is more closely related.

    A pair is wrong when another item of the partner's stream shares every
    recorded ancestor that the partner shares, and at least one more. Everything
    else is left to the author's order: ties, unrelated streams, and items passed
    as plain artifacts or registered IDs, which have no recorded producer. A wrong
    pair also passes when the right partners of both its items are missing.

    Args:
        streams: Paired items by input role. Unequal lengths are not judged.
        committer: Store that recorded the items.
        setting: Name of the caller's pairing setting, for the error message.
        lineage: Whether that setting accepts LINEAGE.

    Raises:
        ValueError: If any pair is wrong. The message names one and says how to
            pair the streams instead.
    """
    lengths = {len(items) for items in streams.values()}
    producers = [
        item.reference
        for items in streams.values()
        for item in items
        if isinstance(item, AcceptedArtifact)
    ]
    if len(streams) < 2 or len(lengths) != 1 or lengths == {1} or not producers:
        return
    with committer._read_snapshot() as read:
        ancestry = read_occurrence_ancestry(producers, read)
    occurrences = {
        role: [
            ancestry.selected[item.reference]
            if isinstance(item, AcceptedArtifact)
            else None
            for item in items
        ]
        for role, items in streams.items()
    }
    misplaced = misplaced_pairs(occurrences, ancestry.parents)
    if misplaced:
        raise ValueError(
            _message(streams, misplaced, setting, lineage and len(streams) == 2)
        )


@dataclass(frozen=True)
class MisplacedPair:
    """An item whose partner at the same position is not its closest relative.

    Attributes:
        position: Position of the pair.
        role: Role of the item.
        partner_role: Role of its partner and of the closer relative.
        closer_position: Position of the closer relative in ``partner_role``.
        descends: Whether the item or the closer relative is the other's ancestor.
    """

    position: int
    role: str
    partner_role: str
    closer_position: int
    descends: bool


def misplaced_pairs[T](
    streams: Mapping[str, Sequence[T | None]], parents: Mapping[T, Sequence[T]]
) -> list[MisplacedPair]:
    """Compare each item's partner with the other items of the partner's stream.

    Args:
        streams: Items of equal-length streams by role. None is never judged.
        parents: Direct parents of every item and of every ancestor.

    Returns:
        Items separated from a closer relative, in position order. If an item
        repeats, a relative it is paired with anywhere does not count.
    """
    kinship = _Kinship(streams, parents)
    found = []
    for role, other in permutations(streams, 2):
        pairs = list(zip(streams[role], streams[other], strict=True))
        partners: dict[T, int] = defaultdict(int)
        for item, partner in pairs:
            if item is not None and partner is not None:
                partners[item] |= kinship.bits[other, partner]
        for position, (item, partner) in enumerate(pairs):
            if item is None or partner is None:
                continue
            closer = kinship.closer(role, item, other, partner) & ~partners[item]
            if closer:
                relative = kinship.first(closer)
                found.append(
                    MisplacedPair(
                        position,
                        role,
                        other,
                        closer_position=streams[other].index(relative),
                        descends=kinship.descends(role, item, other, relative),
                    )
                )
    return sorted(found, key=lambda pair: pair.position)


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
        for members in set(self._descendants.values()):
            remaining = members
            while remaining:
                bit = remaining & -remaining
                self._ancestors[bit].append(members)
                remaining ^= bit

    def closer(self, role: str, item: T, other: str, partner: T) -> int:
        """Return the items of ``other`` that share strictly more than ``partner``."""
        shared, extra = self._streams[other], 0
        for descendants in self._ancestors[self.bits[role, item]]:
            if descendants & self.bits[other, partner]:
                shared &= descendants
            else:
                extra |= descendants
        closer = shared & extra & ~self.bits.get((other, item), 0)
        if self._descendants[partner] & self.bits[role, item]:
            # In a chain of generations, the next one is not a closer relative.
            closer &= ~self._descendants[item]
        return closer

    def first(self, members: int) -> T:
        """Return the member that comes first in its stream."""
        return self._items[(members & -members).bit_length() - 1][1]

    def descends(self, role: str, item: T, other: str, relative: T) -> bool:
        """Return whether either item is an ancestor of the other."""
        return bool(
            self._descendants[item] & self.bits[other, relative]
            or self._descendants[relative] & self.bits[role, item]
        )


def _message(
    streams: Mapping[str, Sequence[object]],
    misplaced: Sequence[MisplacedPair],
    setting: str,
    lineage: bool,
) -> str:
    first = misplaced[0]
    item = streams[first.role][first.position]
    partner = streams[first.partner_role][first.position]
    relative = streams[first.partner_role][first.closer_position]
    if lineage and first.descends:
        advice = (
            f"One of these streams descends from the other, so "
            f"{setting}=GroupByStrategy.LINEAGE pairs them."
        )
    elif _paired_by_name(streams, item, relative):
        advice = (
            f"Related items have the same name, so {setting}=GroupByStrategy.NAME "
            f"pairs them."
        )
    else:
        advice = (
            "Pair the streams before items are dropped or reordered, rerun failed "
            "units, or run one operation on the other's output."
        )
        if lineage:
            advice += " LINEAGE cannot pair items that only share an ancestor."
    affected = len({pair.position for pair in misplaced})
    return (
        f"ZIP pairs items by position, and recorded ancestry shows that {affected} "
        f"of {len(streams[first.role])} pairs are misplaced. At index "
        f"{first.position}, {_label(first.role, item)} is paired with "
        f"{_label(first.partner_role, partner)}, but shares more ancestry with "
        f"{_label(first.partner_role, relative)} at index {first.closer_position}. "
        f"Curators such as Filter and Merge can drop or reorder items, and failed "
        f"units leave gaps. {advice} If this order is intended, pass "
        f"{first.partner_role!r} as a list of artifact IDs in that order instead of "
        f"output references. ZIP does not check registered IDs."
    )


def _label(role: str, item: object) -> str:
    assert isinstance(item, AcceptedArtifact)
    name = _name(item)
    return f"{role} {name or ''}".strip() + f" (artifact {item.artifact.artifact_id})"


def _name(item: object) -> str | None:
    if not isinstance(item, AcceptedArtifact):
        return None
    name = getattr(item.artifact, "original_name", None)
    return strip_extensions(name, strip_all=True) if isinstance(name, str) else None


def _paired_by_name(
    streams: Mapping[str, Sequence[object]], item: object, relative: object
) -> bool:
    """Return whether NAME would pair these two, given that it needs unique names."""
    names = [[_name(value) for value in values] for values in streams.values()]
    unique = all(max(Counter(values).values()) == 1 for values in names)
    return unique and _name(item) is not None and _name(item) == _name(relative)
