"""Unit tests for pure common-ancestor matching across parallel branches."""

from __future__ import annotations

import logging
import random

import pytest

from artisan.execution.inputs.common_ancestor_matching import (
    CommonAncestorMatch,
    match_by_common_ancestor,
)


def _graph(spec: dict[str, str]) -> dict[str, tuple[str, ...]]:
    """Build a parent map from ``{child: 'p1 p2 ...'}`` strings."""
    parents: dict[str, tuple[str, ...]] = {}
    for child, raw in spec.items():
        ps = tuple(raw.split())
        parents[child] = ps
        for parent in ps:
            parents.setdefault(parent, ())
    return parents


class TestCommonAncestorTopologies:
    """Core supported topologies for k >= 2 parallel branches."""

    def test_symmetric_diamond_one_to_one(self) -> None:
        parents = _graph(
            {
                "d1": "seed",
                "d2": "seed",
                "x1": "d1",
                "y1": "d1",
                "x2": "d2",
                "y2": "d2",
            }
        )
        result = match_by_common_ancestor(
            {"left": ["x1", "x2"], "right": ["y2", "y1"]},
            parents,
        )
        assert result == CommonAncestorMatch(
            tuples=((0, 1), (1, 0)),
            unmatched_by_role={"left": (), "right": ()},
        )

    def test_asymmetric_depth_and_one_to_many_and_many_to_one(self) -> None:
        parents = _graph(
            {
                "d1": "target",
                "d2": "target",
                "holo1": "d1",
                "seq1": "d1",
                "apo1a": "seq1",
                "apo1b": "seq1",
                "holo2": "d2",
                "seq2": "d2",
                "mid2": "seq2",
                "apo2": "mid2",
            }
        )
        one_to_n = match_by_common_ancestor(
            {"left": ["holo1", "holo2"], "right": ["apo1a", "apo1b", "apo2"]},
            parents,
        )
        assert one_to_n.tuples == ((0, 0), (0, 1), (1, 2))
        assert one_to_n.unmatched_by_role == {"left": (), "right": ()}

        n_to_one = match_by_common_ancestor(
            {"left": ["apo1a", "apo1b", "apo2"], "right": ["holo1", "holo2"]},
            parents,
        )
        assert n_to_one.tuples == ((0, 0), (1, 0), (2, 1))
        assert n_to_one.unmatched_by_role == {"left": (), "right": ()}

    def test_shared_weights_closer_by_hop_count_do_not_override_design(self) -> None:
        """Graph dominance ignores hop count: {d_i, weights} strictly dominates {weights}."""
        parents = _graph(
            {
                "a1": "d1",
                "b1": "a1",
                "x1": "b1 weights",
                "c1": "d1",
                "e1": "c1",
                "y1": "e1 weights",
                "a2": "d2",
                "b2": "a2",
                "x2": "b2 weights",
                "c2": "d2",
                "e2": "c2",
                "y2": "e2 weights",
            }
        )
        result = match_by_common_ancestor(
            {"left": ["x1", "x2"], "right": ["y2", "y1"]},
            parents,
        )
        assert result.tuples == ((0, 1), (1, 0))
        assert result.unmatched_by_role == {"left": (), "right": ()}

    def test_shared_root_with_partial_drops_on_one_and_both_sides(
        self, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Orphans under a shared root are dropped cleanly and never cross-paired."""
        monkeypatch.setattr(logging.getLogger("artisan"), "propagate", True)
        parents = _graph(
            {
                "d1": "target_pdb",
                "d2": "target_pdb",
                "d3": "target_pdb",
                "x1": "d1",
                "y1": "d1",
                "y2": "d2",
                "x3": "d3",
            }
        )
        # Drops on one side only
        one_side = match_by_common_ancestor(
            {"left": ["x1", "x3"], "right": ["y1"]},
            parents,
        )
        assert one_side == CommonAncestorMatch(
            tuples=((0, 0),),
            unmatched_by_role={"left": (1,), "right": ()},
        )

        # Drops on both sides
        both_sides = match_by_common_ancestor(
            {"left": ["x1", "x3"], "right": ["y1", "y2"]},
            parents,
        )
        assert both_sides == CommonAncestorMatch(
            tuples=((0, 0),),
            unmatched_by_role={"left": (1,), "right": (1,)},
        )
        # Pure matcher must not emit any log warnings directly
        assert caplog.records == []

    def test_one_to_many_combined_with_orphans_on_both_sides(self) -> None:
        parents = _graph(
            {
                "d1": "seed",
                "d2": "seed",
                "d3": "seed",
                "x1": "d1",
                "y1a": "d1",
                "y1b": "d1",
                "y2a": "d2",
                "y2b": "d2",
                "x3": "d3",
            }
        )
        result = match_by_common_ancestor(
            {"left": ["x1", "x3"], "right": ["y1a", "y1b", "y2a", "y2b"]},
            parents,
        )
        assert result == CommonAncestorMatch(
            tuples=((0, 0), (0, 1)),
            unmatched_by_role={"left": (1,), "right": (2, 3)},
        )

    def test_duplicate_items_in_one_role_only_allowed_as_many_to_one(self) -> None:
        parents = _graph({"x1": "d1", "y1": "d1"})
        result = match_by_common_ancestor(
            {"left": ["x1", "x1"], "right": ["y1"]},
            parents,
        )
        assert result == CommonAncestorMatch(
            tuples=((0, 0), (1, 0)),
            unmatched_by_role={"left": (), "right": ()},
        )

    def test_depth_zero_identical_canonical_occurrences_and_roots(self) -> None:
        """Parallel filters of the same stream self-match cleanly, including roots."""
        parents = _graph({"d1": "seed", "d2": "seed", "d3": "seed"})
        result = match_by_common_ancestor(
            {"left": ["d2", "d1"], "right": ["d1", "d3"]},
            parents,
        )
        assert result == CommonAncestorMatch(
            tuples=((1, 0),),
            unmatched_by_role={"left": (0,), "right": (1,)},
        )

        # Roots with empty strict ancestors
        root_result = match_by_common_ancestor(
            {"a": ["r2", "r1"], "b": ["r1", "r3"], "c": ["r1"]},
            {"r1": (), "r2": (), "r3": ()},
        )
        assert root_result == CommonAncestorMatch(
            tuples=((1, 0, 0),),
            unmatched_by_role={"a": (0,), "b": (1,), "c": ()},
        )

    def test_empty_role_returns_empty_without_error(self) -> None:
        parents = _graph({"x1": "d1"})
        result = match_by_common_ancestor(
            {"left": ["x1"], "right": []},
            parents,
        )
        assert result == CommonAncestorMatch(
            tuples=(),
            unmatched_by_role={"left": (0,), "right": ()},
        )


class TestCommonAncestorMultiRole:
    """Three-way and four-way diamonds (flat, hierarchical, partial drops)."""

    def test_three_way_flat_one_to_one_and_one_to_many(self) -> None:
        parents = _graph(
            {
                "a1": "d1",
                "b1": "d1",
                "c1": "d1",
                "c2": "d1",
                "a2": "d2",
                "b2": "d2",
                "c3": "d2",
            }
        )
        result = match_by_common_ancestor(
            {"a": ["a1", "a2"], "b": ["b2", "b1"], "c": ["c1", "c2", "c3"]},
            parents,
        )
        assert result == CommonAncestorMatch(
            tuples=((0, 1, 0), (0, 1, 1), (1, 0, 2)),
            unmatched_by_role={"a": (), "b": (), "c": ()},
        )

    def test_three_way_flat_one_to_n_to_m_fails_loudly(self) -> None:
        parents = _graph(
            {
                "a1": "d1",
                "b1": "d1",
                "b2": "d1",
                "c1": "d1",
                "c2": "d1",
            }
        )
        with pytest.raises(ValueError) as exc_info:
            match_by_common_ancestor(
                {"a": ["a1"], "b": ["b1", "b2"], "c": ["c1", "c2"]},
                parents,
            )
        msg = str(exc_info.value)
        assert "N:M fan-out" in msg
        assert "d1" in msg
        assert "role 'b' has 2 items" in msg
        assert "role 'c' has 2 items" in msg

    def test_three_way_hierarchical_diamond_avoids_spurious_n_to_m(self) -> None:
        """d1 -> a1; d1 -> s1 -> (b1, c1); d1 -> s2 -> (b2, c2) emits 2 triples."""
        parents = _graph(
            {
                "a1": "d1",
                "s1": "d1",
                "s2": "d1",
                "b1": "s1",
                "c1": "s1",
                "b2": "s2",
                "c2": "s2",
            }
        )
        result = match_by_common_ancestor(
            {"a": ["a1"], "b": ["b1", "b2"], "c": ["c2", "c1"]},
            parents,
        )
        assert result == CommonAncestorMatch(
            tuples=((0, 0, 1), (0, 1, 0)),
            unmatched_by_role={"a": (), "b": (), "c": ()},
        )

    def test_three_way_partial_drops_and_incomplete_cliques(self) -> None:
        parents = _graph(
            {
                "d1": "seed",
                "d2": "seed",
                "d3": "seed",
                "a1": "d1",
                "b1": "d1",
                "c1": "d1",
                "a2": "d2",
                "b2": "d2",
                "c3": "d3",
            }
        )
        result = match_by_common_ancestor(
            {"a": ["a1", "a2"], "b": ["b1", "b2"], "c": ["c1", "c3"]},
            parents,
        )
        assert result == CommonAncestorMatch(
            tuples=((0, 0, 0),),
            unmatched_by_role={"a": (1,), "b": (1,), "c": (1,)},
        )

        # Pairwise matches exist, but no complete 3-clique exists
        no_clique_parents = _graph(
            {
                "a1": "d1",
                "b1": "d1",
                "a2": "d2",
                "c2": "d2",
                "b3": "d3",
                "c3": "d3",
            }
        )
        no_clique = match_by_common_ancestor(
            {"a": ["a1", "a2"], "b": ["b1", "b3"], "c": ["c2", "c3"]},
            no_clique_parents,
        )
        assert no_clique == CommonAncestorMatch(
            tuples=(),
            unmatched_by_role={"a": (0, 1), "b": (0, 1), "c": (0, 1)},
        )

    def test_four_way_hierarchical_diamond(self) -> None:
        parents = _graph(
            {
                "a1": "d1",
                "s1": "d1",
                "s2": "d1",
                "b1": "s1",
                "c1": "s1",
                "e1": "s1",
                "b2": "s2",
                "c2": "s2",
                "e2": "s2",
            }
        )
        result = match_by_common_ancestor(
            {"a": ["a1"], "b": ["b1", "b2"], "c": ["c1", "c2"], "e": ["e2", "e1"]},
            parents,
        )
        assert result.tuples == ((0, 0, 0, 1), (0, 1, 1, 0))
        assert result.unmatched_by_role == {"a": (), "b": (), "c": (), "e": ()}


class TestCommonAncestorMultiAncestorMerges:
    """Multi-ancestor merges exercise partition refinement and ambiguity checks."""

    def test_co_derived_multi_ancestor_beats_single_ancestor_orphan(self) -> None:
        parents = _graph(
            {
                "B1": "A1 A2",
                "B2": "A1 A2",
                "x": "B1",
                "y": "B2",
                "x_other": "A1",
            }
        )
        result = match_by_common_ancestor(
            {"left": ["x", "x_other"], "right": ["y"]},
            parents,
        )
        assert result == CommonAncestorMatch(
            tuples=((0, 0),),
            unmatched_by_role={"left": (1,), "right": ()},
        )

    def test_incomparable_multi_ancestor_ambiguity_raises(self) -> None:
        parents = _graph(
            {
                "x1": "A1",
                "x2": "A2",
                "y": "A1 A2",
            }
        )
        with pytest.raises(ValueError) as exc_info:
            match_by_common_ancestor(
                {"left": ["x1", "x2"], "right": ["y"]},
                parents,
                format_node=lambda n: f"node<{n}>",
            )
        msg = str(exc_info.value)
        assert "ambiguous between roles 'left' and 'right'" in msg
        assert "item node<y> in role 'right'" in msg
        assert "node<A1> and node<A2>" in msg
        assert "ZIP or NAME" in msg

    def test_non_reciprocating_multi_ancestor_orphan_is_cleanly_dropped(self) -> None:
        """An orphan descending from A1 and A2 is dropped when y1/y2 prefer B1/B2."""
        parents = _graph(
            {
                "B1": "A1",
                "B2": "A2",
                "x1": "B1",
                "y1": "B1",
                "x2": "B2",
                "y2": "B2",
                "x_orphan": "A1 A2",
            }
        )
        result = match_by_common_ancestor(
            {"left": ["x1", "x2", "x_orphan"], "right": ["y1", "y2"]},
            parents,
        )
        assert result == CommonAncestorMatch(
            tuples=((0, 0), (1, 1)),
            unmatched_by_role={"left": (2,), "right": ()},
        )

    def test_multi_frontier_n_to_m_names_lowest_frontier_not_root(self) -> None:
        parents = _graph(
            {
                "A1": "root",
                "A2": "root",
                "x1": "A1 A2",
                "x2": "A1 A2",
                "y1": "A1 A2",
                "y2": "A1 A2",
            }
        )
        with pytest.raises(ValueError) as exc_info:
            match_by_common_ancestor(
                {"left": ["x1", "x2"], "right": ["y1", "y2"]},
                parents,
            )
        msg = str(exc_info.value)
        assert "(A1, A2)" in msg
        assert "root" not in msg
        assert "role 'left' has 2 items" in msg
        assert "role 'right' has 2 items" in msg


class TestCommonAncestorRejections:
    """Loud rejections for N:M, directed ancestry, bidirectional loops, and arity."""

    def test_rejects_fewer_than_two_roles(self) -> None:
        with pytest.raises(ValueError, match="at least two input roles"):
            match_by_common_ancestor({"only": ["a"]}, {"a": ()})

    def test_rejects_co_produced_n_to_m_fanout(self) -> None:
        parents = _graph(
            {
                "d1": "seed",
                **{f"x{i}": "d1" for i in range(8)},
                **{f"y{i}": "d1" for i in range(8)},
            }
        )
        with pytest.raises(ValueError) as exc_info:
            match_by_common_ancestor(
                {
                    "left": [f"x{i}" for i in range(8)],
                    "right": [f"y{i}" for i in range(8)],
                },
                parents,
            )
        msg = str(exc_info.value)
        assert "rejected N:M fan-out at common ancestor d1" in msg
        assert "seed" not in msg
        assert "role 'left' has 8 items" in msg
        assert "role 'right' has 8 items" in msg
        assert "GroupByStrategy.CROSS_PRODUCT" in msg

    def test_rejects_all_orphans_under_shared_root_as_n_to_m(self) -> None:
        parents = _graph(
            {
                "d1": "seed",
                "d2": "seed",
                "d3": "seed",
                "d4": "seed",
                "x1": "d1",
                "x2": "d2",
                "y3": "d3",
                "y4": "d4",
            }
        )
        with pytest.raises(ValueError) as exc_info:
            match_by_common_ancestor(
                {"left": ["x1", "x2"], "right": ["y3", "y4"]},
                parents,
            )
        msg = str(exc_info.value)
        assert "at common ancestor seed" in msg
        assert "role 'left' has 2 items" in msg
        assert "role 'right' has 2 items" in msg

    def test_rejects_duplicate_items_in_both_roles_as_n_to_m(self) -> None:
        parents = _graph({"x1": "d1", "y1": "d1"})
        with pytest.raises(ValueError) as exc_info:
            match_by_common_ancestor(
                {"left": ["x1", "x1"], "right": ["y1", "y1"]},
                parents,
            )
        msg = str(exc_info.value)
        assert "at common ancestor d1" in msg
        assert "role 'left' has 2 items" in msg
        assert "role 'right' has 2 items" in msg

    @pytest.mark.parametrize("reverse_roles", [False, True])
    def test_rejects_unidirectional_directed_ancestry_two_roles(
        self, reverse_roles: bool
    ) -> None:
        parents = _graph({"x1": "d1"})
        streams = (
            {"child": ["x1"], "parent": ["d1"]}
            if reverse_roles
            else {"parent": ["d1"], "child": ["x1"]}
        )
        with pytest.raises(ValueError) as exc_info:
            match_by_common_ancestor(streams, parents)
        msg = str(exc_info.value)
        assert "role 'child' descends from role 'parent'" in msg
        assert "GroupByStrategy.ANCESTOR_DESCENDANT" in msg
        assert "GroupByStrategy.ZIP" in msg

    def test_rejects_unidirectional_directed_ancestry_three_roles(self) -> None:
        parents = _graph({"x1": "d1", "y1": "d1"})
        with pytest.raises(ValueError) as exc_info:
            match_by_common_ancestor(
                {"root": ["d1"], "left": ["x1"], "right": ["y1"]},
                parents,
            )
        msg = str(exc_info.value)
        assert "descends from role 'root'" in msg
        assert "GroupByStrategy.ANCESTOR_DESCENDANT supports two roles" in msg
        assert "shared_input_roles" in msg

    def test_rejects_bidirectional_ancestry_before_unidirectional(self) -> None:
        parents = _graph({"b0": "a0", "a1": "b1"})
        with pytest.raises(ValueError) as exc_info:
            match_by_common_ancestor(
                {"left": ["a0", "a1"], "right": ["b0", "b1"]},
                parents,
            )
        msg = str(exc_info.value)
        assert "bidirectional ancestry" in msg
        assert "roles 'left' and 'right'" in msg
        assert "GroupByStrategy.ZIP" in msg
        assert "GroupByStrategy.ANCESTOR_DESCENDANT" in msg

    def test_rejects_iterative_refinement_loop(self) -> None:
        rounds = _graph(
            {
                "x1": "d1",
                "s1": "d1",
                "d2": "x1",
                "x2": "d2",
                "s2": "d2",
                "d3": "x2",
                "x3": "d3",
                "s3": "d3",
            }
        )
        with pytest.raises(ValueError) as exc_info:
            match_by_common_ancestor(
                {"left": ["x1", "x2", "x3"], "right": ["s1", "s2", "s3"]},
                rounds,
            )
        msg = str(exc_info.value)
        assert "role 'right' descends from role 'left'" in msg
        assert "GroupByStrategy.ZIP" in msg


class TestCommonAncestorDeterminismAndScaling:
    """Deterministic ordering/error selection and large-graph algorithmic scaling."""

    def test_deterministic_error_selection_independent_of_graph_dict_order(
        self,
    ) -> None:
        """First N:M group in (min(pos_i), min(pos_j)) order is always reported."""
        base_spec = {
            "d1": "seed",
            "d2": "seed",
            "x1a": "d1",
            "x1b": "d1",
            "y1a": "d1",
            "y1b": "d1",
            "x2a": "d2",
            "x2b": "d2",
            "y2a": "d2",
            "y2b": "d2",
        }
        keys = list(base_spec)
        rng = random.Random(12345)
        for _ in range(10):
            rng.shuffle(keys)
            shuffled_parents = _graph({k: base_spec[k] for k in keys})
            with pytest.raises(ValueError) as exc_info:
                match_by_common_ancestor(
                    {
                        "left": ["x2a", "x1a", "x2b", "x1b"],
                        "right": ["y1a", "y2a", "y1b", "y2b"],
                    },
                    shuffled_parents,
                )
            # Group d2 has min(pos_left)=0 < min(pos_left)=1 for d1.
            assert "at common ancestor d2:" in str(exc_info.value)

    def test_large_graph_with_deep_shared_history_chain(self) -> None:
        """1,200 designs per branch behind a 500-hop shared history chain."""
        depth = 500
        count = 1200
        parents: dict[str, tuple[str, ...]] = {"h0": ()}
        for i in range(1, depth):
            parents[f"h{i}"] = (f"h{i - 1}",)
        top = f"h{depth - 1}"
        left: list[str] = []
        right: list[str] = []
        for i in range(count):
            d = f"d{i}"
            x = f"x{i}"
            y = f"y{i}"
            parents[d] = (top,)
            parents[x] = (d,)
            parents[y] = (d,)
            left.append(x)
            right.append(y)
        # Drop 2 designs on each side and reverse right
        left_stream = [x for i, x in enumerate(left) if i != 10]
        right_stream = list(reversed([y for i, y in enumerate(right) if i != 20]))

        result = match_by_common_ancestor(
            {"left": left_stream, "right": right_stream},
            parents,
        )
        assert len(result.tuples) == count - 2
        assert result.tuples == tuple(sorted(result.tuples))
        for p_l, p_r in result.tuples:
            assert left_stream[p_l][1:] == right_stream[p_r][1:]
        assert result.unmatched_by_role["left"] == (19,)  # x20 after x10 removed
        assert len(result.unmatched_by_role["right"]) == 1
        assert right_stream[result.unmatched_by_role["right"][0]] == "y10"

    def test_four_way_one_to_n_scaling(self) -> None:
        """k = 4 hierarchical 1:N fan-out with N = 1,000 stays linear via smallest-neighbor."""
        n = 1000
        parents: dict[str, tuple[str, ...]] = {"root": (), "a0": ("root",)}
        b_stream: list[str] = []
        c_stream: list[str] = []
        e_stream: list[str] = []
        for i in range(n):
            s = f"s{i}"
            parents[s] = ("root",)
            parents[f"b{i}"] = (s,)
            parents[f"c{i}"] = (s,)
            parents[f"e{i}"] = (s,)
            b_stream.append(f"b{i}")
            c_stream.append(f"c{i}")
            e_stream.append(f"e{i}")
        e_stream.reverse()

        result = match_by_common_ancestor(
            {"a": ["a0"], "b": b_stream, "c": c_stream, "e": e_stream},
            parents,
        )
        assert len(result.tuples) == n
        assert result.tuples[0] == (0, 0, 0, n - 1)
        assert result.tuples[-1] == (0, n - 1, n - 1, 0)
        assert all(not v for v in result.unmatched_by_role.values())

    def test_multi_ancestor_merge_stress_case(self) -> None:
        """200 pairs each co-derived from distinct ancestor pairs plus non-reciprocating orphans."""
        n = 200
        parents: dict[str, tuple[str, ...]] = {"root": ()}
        left: list[str] = []
        right: list[str] = []
        for i in range(n):
            a1, a2 = f"a1_{i}", f"a2_{i}"
            m1, m2 = f"m1_{i}", f"m2_{i}"
            x, y = f"x_{i}", f"y_{i}"
            parents[a1] = ("root",)
            parents[a2] = ("root",)
            parents[m1] = (a1, a2)
            parents[m2] = (a1, a2)
            parents[x] = (m1,)
            parents[y] = (m2,)
            left.append(x)
            right.append(y)
        # Add 50 orphans merging two different designs' a1 ancestors
        for i in range(0, 100, 2):
            orphan = f"orphan_{i}"
            parents[orphan] = (f"a1_{i}", f"a1_{i + 1}")
            left.append(orphan)

        result = match_by_common_ancestor({"left": left, "right": right}, parents)
        assert result.tuples == tuple((i, i) for i in range(n))
        assert result.unmatched_by_role["left"] == tuple(range(n, n + 50))
        assert result.unmatched_by_role["right"] == ()
