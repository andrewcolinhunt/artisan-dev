"""Common-ancestor matching across parallel provenance branches.

Pairs ``k >= 2`` parallel input streams using group-wide mutual maximal
shared-ancestry dominance over a verified parent DAG. Strict directed ancestry
and bidirectional ancestry are rejected loudly; ``1:1`` and ``1:N`` fan-out are
allowed while ``N:M`` Cartesian fan-out and incomparable multi-ancestor matches
fail loudly with witness frontier ancestors.
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from graphlib import TopologicalSorter

__all__ = [
    "CommonAncestorMatch",
    "match_by_common_ancestor",
]


@dataclass(frozen=True)
class CommonAncestorMatch:
    """Pure result of matching input positions across ``k >= 2`` roles.

    Attributes:
        tuples: Matched input-position tuples in deterministic lexicographic
            order, aligned with the caller's role dict order.
        unmatched_by_role: Sorted input positions per role that did not appear
            in any emitted complete tuple.
    """

    tuples: tuple[tuple[int, ...], ...]
    unmatched_by_role: Mapping[str, tuple[int, ...]]


def match_by_common_ancestor[T](
    streams: Mapping[str, Sequence[T]],
    parents: Mapping[T, Sequence[T]],
    *,
    format_node: Callable[[T], str] = str,
) -> CommonAncestorMatch:
    """Match ``k >= 2`` parallel branch streams by mutual maximal common ancestors.

    Pure and side-effect-free (emits no log warnings) so both outer input
    grouping and ``ZIP`` ancestry diagnostics can reuse the exact same logic.

    Args:
        streams: Non-shared input streams keyed by role name, containing
            canonical provenance nodes.
        parents: Direct parent mapping ``child -> (parent, ...)`` forming a
            DAG over all nodes in ``streams`` and their ancestors.
        format_node: Formatter for node labels in error messages.

    Returns:
        Matched position tuples and per-role unmatched positions.

    Raises:
        ValueError: If fewer than two roles are provided, any role pair has
            strict directed or bidirectional ancestry, any node matches
            multiple incomparable common-ancestor groups, or any matched group
            produces ``N:M`` fan-out across two roles.
    """
    if len(streams) < 2:
        msg = "COMMON_ANCESTOR grouping requires at least two input roles"
        raise ValueError(msg)

    roles = tuple(streams)
    if any(not items for items in streams.values()):
        return CommonAncestorMatch(
            tuples=(),
            unmatched_by_role={
                role: tuple(range(len(items))) for role, items in streams.items()
            },
        )

    k = len(roles)
    distinct_nodes: list[tuple[T, ...]] = []
    node_bits: list[dict[T, int]] = []
    positions_by_bit: list[dict[int, tuple[int, ...]]] = []
    for role in roles:
        pos_map: dict[T, list[int]] = {}
        for pos, node in enumerate(streams[role]):
            pos_map.setdefault(node, []).append(pos)
        nodes = tuple(pos_map)
        bits: dict[T, int] = {}
        bit_positions: dict[int, tuple[int, ...]] = {}
        for idx, node in enumerate(nodes):
            bit = 1 << idx
            bits[node] = bit
            bit_positions[bit] = tuple(pos_map[node])
        distinct_nodes.append(nodes)
        node_bits.append(bits)
        positions_by_bit.append(bit_positions)

    sorter: TopologicalSorter[T] = TopologicalSorter()
    for node, node_parents in parents.items():
        sorter.add(node, *node_parents)
    for nodes in distinct_nodes:
        for node in nodes:
            sorter.add(node)
    order = tuple(sorter.static_order())

    strict_desc: list[dict[T, int]] = [dict.fromkeys(order, 0) for _ in range(k)]
    desc: list[dict[T, int]] = [{} for _ in range(k)]
    for node in reversed(order):
        node_parents = parents.get(node, ())
        for r_idx in range(k):
            sd = strict_desc[r_idx][node]
            d = sd | node_bits[r_idx].get(node, 0)
            desc[r_idx][node] = d
            if d and node_parents:
                target_strict = strict_desc[r_idx]
                for parent in node_parents:
                    target_strict[parent] |= d

    _reject_directed_ancestry(roles, distinct_nodes, strict_desc)

    desc_by_sig, nodes_by_sig, role_sigs = _compress_ancestor_signatures(
        order, distinct_nodes, desc
    )

    pairwise_adj: list[list[dict[int, set[int]]]] = [
        [{} for _ in range(k)] for _ in range(k)
    ]
    for i in range(k):
        for j in range(i + 1, k):
            pairwise_adj[i][j] = _match_role_pair(
                i,
                j,
                roles=roles,
                distinct_nodes=distinct_nodes,
                positions_by_bit=positions_by_bit,
                role_sigs=role_sigs,
                desc_by_sig=desc_by_sig,
                nodes_by_sig=nodes_by_sig,
                parents=parents,
                format_node=format_node,
            )

    tuples = _assemble_cliques(roles, streams, pairwise_adj)
    matched_by_role: list[set[int]] = [set() for _ in range(k)]
    for tup in tuples:
        for role_idx, pos in enumerate(tup):
            matched_by_role[role_idx].add(pos)
    unmatched_by_role = {
        roles[role_idx]: tuple(
            pos
            for pos in range(len(streams[roles[role_idx]]))
            if pos not in matched_by_role[role_idx]
        )
        for role_idx in range(k)
    }
    return CommonAncestorMatch(
        tuples=tuple(tuples),
        unmatched_by_role=unmatched_by_role,
    )


def _reject_directed_ancestry[T](
    roles: tuple[str, ...],
    distinct_nodes: Sequence[tuple[T, ...]],
    strict_desc: Sequence[Mapping[T, int]],
) -> None:
    """Reject bidirectional and unidirectional strict descent across roles."""
    k = len(roles)
    # descends[i][j] is True iff role j strictly descends from role i.
    descends = [
        [
            i != j and any(strict_desc[j][u] != 0 for u in distinct_nodes[i])
            for j in range(k)
        ]
        for i in range(k)
    ]
    for i in range(k):
        for j in range(i + 1, k):
            if descends[i][j] and descends[j][i]:
                msg = (
                    f"COMMON_ANCESTOR grouping cannot pair roles with directed "
                    f"ancestry: roles {roles[i]!r} and {roles[j]!r} have "
                    f"bidirectional ancestry (each contains descendants of the "
                    f"other). For same-round iterative refinement loops, use "
                    f"GroupByStrategy.ZIP; for single-direction parent-child "
                    f"pairing, split rounds and use "
                    f"GroupByStrategy.ANCESTOR_DESCENDANT."
                )
                raise ValueError(msg)
    for i in range(k):
        for j in range(k):
            if descends[i][j]:
                if k == 2:
                    msg = (
                        f"COMMON_ANCESTOR grouping requires parallel branches "
                        f"descending from a shared ancestor, but role "
                        f"{roles[j]!r} descends from role {roles[i]!r}. Use "
                        f"GroupByStrategy.ANCESTOR_DESCENDANT to pair ancestor "
                        f"and descendant streams directly (or "
                        f"GroupByStrategy.ZIP if positions align across rounds "
                        f"of an iterative loop)."
                    )
                else:
                    msg = (
                        f"COMMON_ANCESTOR grouping requires parallel branches "
                        f"descending from a shared ancestor, but role "
                        f"{roles[j]!r} descends from role {roles[i]!r}. "
                        f"GroupByStrategy.ANCESTOR_DESCENDANT supports two roles "
                        f"for direct parent-child pairing; if {roles[i]!r} is a "
                        f"shared upstream input, declare it in shared_input_roles "
                        f"(or use GroupByStrategy.ZIP if positions align across "
                        f"rounds of an iterative loop)."
                    )
                raise ValueError(msg)


def _compress_ancestor_signatures[T](
    order: tuple[T, ...],
    distinct_nodes: Sequence[tuple[T, ...]],
    desc: Sequence[Mapping[T, int]],
) -> tuple[list[list[int]], list[list[T]], list[list[list[int]]]]:
    """Collapse ancestors sharing identical k-role descendant bitmasks."""
    k = len(distinct_nodes)
    sig_to_id: dict[tuple[int, ...], int] = {}
    desc_by_sig: list[list[int]] = [[] for _ in range(k)]
    nodes_by_sig: list[list[T]] = []

    for node in order:
        sig = tuple(desc[r_idx][node] for r_idx in range(k))
        if sum(1 for mask in sig if mask) < 2:
            continue
        sig_id = sig_to_id.get(sig)
        if sig_id is None:
            sig_id = len(nodes_by_sig)
            sig_to_id[sig] = sig_id
            nodes_by_sig.append([node])
            for r_idx in range(k):
                desc_by_sig[r_idx].append(sig[r_idx])
        else:
            nodes_by_sig[sig_id].append(node)

    role_sigs: list[list[list[int]]] = [
        [[] for _ in range(len(distinct_nodes[r_idx]))] for r_idx in range(k)
    ]
    for sig_id in range(len(nodes_by_sig)):
        for r_idx in range(k):
            mask = desc_by_sig[r_idx][sig_id]
            while mask:
                lsb = mask & -mask
                role_sigs[r_idx][lsb.bit_length() - 1].append(sig_id)
                mask ^= lsb

    return desc_by_sig, nodes_by_sig, role_sigs


def _match_role_pair[T](
    i: int,
    j: int,
    *,
    roles: tuple[str, ...],
    distinct_nodes: Sequence[tuple[T, ...]],
    positions_by_bit: Sequence[Mapping[int, tuple[int, ...]]],
    role_sigs: Sequence[Sequence[Sequence[int]]],
    desc_by_sig: Sequence[Sequence[int]],
    nodes_by_sig: Sequence[Sequence[T]],
    parents: Mapping[T, Sequence[T]],
    format_node: Callable[[T], str],
) -> dict[int, set[int]]:
    """Find valid mutual-maximal groups for one role pair and validate them."""
    u_with_max: dict[frozenset[int], int] = defaultdict(int)
    for u_idx, u_sigs in enumerate(role_sigs[i]):
        u_bit = 1 << u_idx
        for w_sig in _maximal_shared_sets(u_sigs, desc_by_sig[j]):
            u_with_max[w_sig] |= u_bit

    v_with_max: dict[frozenset[int], int] = defaultdict(int)
    for v_idx, v_sigs in enumerate(role_sigs[j]):
        v_bit = 1 << v_idx
        for w_sig in _maximal_shared_sets(v_sigs, desc_by_sig[i]):
            v_with_max[w_sig] |= v_bit

    valid_groups: list[
        tuple[frozenset[int], int, int, tuple[int, ...], tuple[int, ...]]
    ] = []
    for w_sig in u_with_max.keys() & v_with_max.keys():
        full_i = _intersect_masks(w_sig, desc_by_sig[i])
        full_j = _intersect_masks(w_sig, desc_by_sig[j])
        if u_with_max[w_sig] == full_i and v_with_max[w_sig] == full_j:
            pos_i = _positions_from_mask(full_i, positions_by_bit[i])
            pos_j = _positions_from_mask(full_j, positions_by_bit[j])
            valid_groups.append((w_sig, full_i, full_j, pos_i, pos_j))

    valid_groups.sort(key=lambda group: (group[3][0], group[4][0], group[3], group[4]))

    seen_i: dict[int, frozenset[int]] = {}
    seen_j: dict[int, frozenset[int]] = {}
    for w_sig, full_i, full_j, _, _ in valid_groups:
        for u_bit in _single_bits(full_i):
            if u_bit in seen_i:
                _raise_ambiguous(
                    roles[i],
                    roles[j],
                    role=roles[i],
                    item=distinct_nodes[i][u_bit.bit_length() - 1],
                    w_a=seen_i[u_bit],
                    w_b=w_sig,
                    nodes_by_sig=nodes_by_sig,
                    parents=parents,
                    format_node=format_node,
                )
            seen_i[u_bit] = w_sig
        for v_bit in _single_bits(full_j):
            if v_bit in seen_j:
                _raise_ambiguous(
                    roles[i],
                    roles[j],
                    role=roles[j],
                    item=distinct_nodes[j][v_bit.bit_length() - 1],
                    w_a=seen_j[v_bit],
                    w_b=w_sig,
                    nodes_by_sig=nodes_by_sig,
                    parents=parents,
                    format_node=format_node,
                )
            seen_j[v_bit] = w_sig

    pair_adj: dict[int, set[int]] = {}
    for w_sig, _, _, pos_i, pos_j in valid_groups:
        if len(pos_i) > 1 and len(pos_j) > 1:
            anc_label = _format_frontier(
                _frontier(w_sig, nodes_by_sig, parents), format_node
            )
            msg = (
                f"COMMON_ANCESTOR grouping rejected N:M fan-out at common ancestor "
                f"{anc_label}: role {roles[i]!r} has {len(pos_i)} items and role "
                f"{roles[j]!r} has {len(pos_j)} items. COMMON_ANCESTOR allows only "
                f"1:1 or 1:N pairing per common ancestor (to prevent accidental "
                f"Cartesian blowups). Filter or aggregate one branch, pair at a "
                f"finer shared ancestor, or use GroupByStrategy.CROSS_PRODUCT if a "
                f"full cross-product across the streams is intended."
            )
            raise ValueError(msg)
        for p_i in pos_i:
            pair_adj.setdefault(p_i, set()).update(pos_j)

    return pair_adj


def _maximal_shared_sets(
    u_sigs: Sequence[int],
    target_desc_by_sig: Sequence[int],
) -> tuple[frozenset[int], ...]:
    """Return inclusion-maximal shared-signature sets reachable in the target role."""
    shared = [s for s in u_sigs if target_desc_by_sig[s]]
    if not shared:
        return ()

    # Fast path: single unique maximal set when all shared signatures intersect.
    all_mask = target_desc_by_sig[shared[0]]
    for s in shared[1:]:
        all_mask &= target_desc_by_sig[s]
        if not all_mask:
            break
    if all_mask:
        return (frozenset(shared),)

    # General path: partition-refine reachable targets by shared signatures.
    union_mask = 0
    for s in shared:
        union_mask |= target_desc_by_sig[s]
    buckets: list[tuple[int, int]] = [(union_mask, 0)]
    for bit_idx, s in enumerate(shared):
        s_mask = target_desc_by_sig[s]
        s_bit = 1 << bit_idx
        next_buckets: list[tuple[int, int]] = []
        for v_mask, w_bits in buckets:
            inside = v_mask & s_mask
            outside = v_mask & ~s_mask
            if inside:
                next_buckets.append((inside, w_bits | s_bit))
            if outside:
                next_buckets.append((outside, w_bits))
        buckets = next_buckets

    buckets.sort(key=lambda item: item[1].bit_count(), reverse=True)
    kept_bits: list[int] = []
    for _, w_bits in buckets:
        if not any((w_bits & kept) == w_bits for kept in kept_bits):
            kept_bits.append(w_bits)
    return tuple(
        frozenset(shared[bit.bit_length() - 1] for bit in _single_bits(w_bits))
        for w_bits in kept_bits
    )


def _assemble_cliques[T](
    roles: tuple[str, ...],
    streams: Mapping[str, Sequence[T]],
    pairwise_adj: Sequence[Sequence[Mapping[int, set[int]]]],
) -> list[tuple[int, ...]]:
    """Emit all complete k-cliques in lexicographic position order."""
    k = len(roles)
    tuples: list[tuple[int, ...]] = []
    if k == 2:
        adj = pairwise_adj[0][1]
        for p0 in sorted(adj):
            for p1 in sorted(adj[p0]):
                tuples.append((p0, p1))
        return tuples

    chosen = [0] * k

    def _extend(role_idx: int) -> None:
        neighbor_sets: list[set[int]] = []
        for prev in range(role_idx):
            neighbors = pairwise_adj[prev][role_idx].get(chosen[prev])
            if not neighbors:
                return
            neighbor_sets.append(neighbors)
        base = min(neighbor_sets, key=len)
        candidates = sorted(
            pos
            for pos in base
            if all(pos in other for other in neighbor_sets if other is not base)
        )
        if role_idx == k - 1:
            for pos in candidates:
                chosen[role_idx] = pos
                tuples.append(tuple(chosen))
            return
        for pos in candidates:
            chosen[role_idx] = pos
            _extend(role_idx + 1)

    for p0 in range(len(streams[roles[0]])):
        if all(p0 in pairwise_adj[0][b] for b in range(1, k)):
            chosen[0] = p0
            _extend(1)

    return tuples


def _intersect_masks(w_sig: frozenset[int], desc_by_sig: Sequence[int]) -> int:
    it = iter(w_sig)
    mask = desc_by_sig[next(it)]
    for sig_id in it:
        mask &= desc_by_sig[sig_id]
    return mask


def _positions_from_mask(
    mask: int, positions_by_bit: Mapping[int, tuple[int, ...]]
) -> tuple[int, ...]:
    positions = [pos for bit in _single_bits(mask) for pos in positions_by_bit[bit]]
    positions.sort()
    return tuple(positions)


def _frontier[T](
    w_sig: frozenset[int],
    nodes_by_sig: Sequence[Sequence[T]],
    parents: Mapping[T, Sequence[T]],
) -> list[T]:
    """Return lowest (non-dominated) witness ancestors of an upward-closed set."""
    w_nodes = {node for sig_id in w_sig for node in nodes_by_sig[sig_id]}
    dominated = {parent for node in w_nodes for parent in parents.get(node, ())}
    return list(w_nodes - dominated)


def _format_frontier[T](
    frontier_nodes: Sequence[T], format_node: Callable[[T], str]
) -> str:
    labels = sorted({format_node(node) for node in frontier_nodes})
    if len(labels) == 1:
        return labels[0]
    return f"({', '.join(labels)})"


def _raise_ambiguous[T](
    role_i: str,
    role_j: str,
    *,
    role: str,
    item: T,
    w_a: frozenset[int],
    w_b: frozenset[int],
    nodes_by_sig: Sequence[Sequence[T]],
    parents: Mapping[T, Sequence[T]],
    format_node: Callable[[T], str],
) -> None:
    anc_a, anc_b = sorted(
        (
            _format_frontier(_frontier(w_a, nodes_by_sig, parents), format_node),
            _format_frontier(_frontier(w_b, nodes_by_sig, parents), format_node),
        )
    )
    msg = (
        f"COMMON_ANCESTOR grouping is ambiguous between roles {role_i!r} and "
        f"{role_j!r}: item {format_node(item)} in role {role!r} matches "
        f"distinct incomparable common ancestors {anc_a} and {anc_b}. "
        f"Restructure inputs or pair by ZIP or NAME."
    )
    raise ValueError(msg)


def _single_bits(bits: int) -> Iterator[int]:
    while bits:
        lowest = bits & -bits
        yield lowest
        bits ^= lowest
