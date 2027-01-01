"""Outer occurrence grouping handles 1-role passthrough and DAG-derived lineage direction."""

from __future__ import annotations

import logging
from types import MappingProxyType

import pytest
from fixtures.input_contract_operations import metric, named_metric

from artisan.execution.inputs.occurrence_grouping import (
    InputSelection,
    LineageSnapshot,
    partition_occurrence_inputs,
)
from artisan.schemas.composites.plan import InvocationPolicy
from artisan.schemas.enums import GroupByStrategy
from artisan.schemas.execution.assignment import AssignmentIdentity
from artisan.schemas.provenance.occurrence import OccurrenceAddress
from artisan.schemas.provenance.projection import AcceptedOccurrence


def _accepted(
    delivery_hex: str,
    role: str,
    index: int,
    *,
    value: int,
    name: str | None = None,
) -> InputSelection:
    delivery_id = delivery_hex * 32
    producer = AcceptedOccurrence(
        unit_id=delivery_id,
        accepted_by=AssignmentIdentity(step_run_id="9" * 32, unit_index=0),
        address=OccurrenceAddress(invocation_id=delivery_id, role=role, index=index),
    )
    artifact = metric(value) if name is None else named_metric(name, value)
    return InputSelection(artifact=artifact, key=producer)


def _unscoped(
    role: str, index: int, *, value: int, name: str | None = None
) -> InputSelection:
    artifact = metric(value) if name is None else named_metric(name, value)
    return InputSelection(
        artifact=artifact,
        key=OccurrenceAddress(invocation_id="supplied", role=role, index=index),
    )


def _snapshot(
    parents: dict[AcceptedOccurrence, tuple[AcceptedOccurrence, ...]],
) -> LineageSnapshot:
    return LineageSnapshot(
        canonical=MappingProxyType({node: node for node in parents}),
        parents=MappingProxyType(parents),
    )


@pytest.mark.parametrize(
    "strategy",
    [
        GroupByStrategy.ANCESTOR_DESCENDANT,
        GroupByStrategy.COMMON_ANCESTOR,
        GroupByStrategy.NAME,
    ],
)
@pytest.mark.parametrize("artifacts_per_unit", [1, 2])
@pytest.mark.parametrize("with_shared", [False, True])
@pytest.mark.parametrize("count", [1, 3])
def test_single_role_passthrough_rewrites_strategy_and_batches(
    strategy: GroupByStrategy,
    artifacts_per_unit: int,
    with_shared: bool,
    count: int,
) -> None:
    sources = tuple(
        _unscoped("source", index, value=index, name="duplicate.json")
        for index in range(count)
    )
    inputs: dict[str, tuple[InputSelection, ...]] = {"source": sources}
    shared_roles: tuple[str, ...] = ()
    if with_shared:
        offset = (_unscoped("offset", 0, value=10, name="offset.json"),)
        inputs["offset"] = offset
        shared_roles = ("offset",)

    policy = InvocationPolicy(
        group_by=strategy,
        shared_input_roles=shared_roles,
        artifacts_per_unit=artifacts_per_unit,
    )
    units = list(partition_occurrence_inputs(inputs, policy, lineage=None))

    expected_sizes = [artifacts_per_unit] * (count // artifacts_per_unit)
    if count % artifacts_per_unit:
        expected_sizes.append(count % artifacts_per_unit)
    assert [len(unit["source"]) for unit in units] == expected_sizes
    assert tuple(item for unit in units for item in unit["source"]) == sources
    if with_shared:
        assert all(unit["offset"] == inputs["offset"] for unit in units)


@pytest.mark.parametrize("reverse_order", [False, True])
def test_lineage_two_role_one_to_n_pairing_and_dag_direction(
    reverse_order: bool,
) -> None:
    a0 = _accepted("a", "config", 0, value=1)
    a1 = _accepted("a", "config", 1, value=2)
    b0 = _accepted("b", "state", 0, value=10)
    b1 = _accepted("b", "state", 1, value=11)
    b2 = _accepted("b", "state", 2, value=20)
    shared = _unscoped("offset", 0, value=100)

    p_a0, p_a1 = a0.accepted_producer(), a1.accepted_producer()
    p_b0, p_b1, p_b2 = (
        b0.accepted_producer(),
        b1.accepted_producer(),
        b2.accepted_producer(),
    )
    snapshot = _snapshot(
        {
            p_a0: (),
            p_a1: (),
            p_b0: (p_a0,),
            p_b1: (p_a0,),
            p_b2: (p_a1,),
        }
    )

    inputs = (
        {"state": (b0, b1, b2), "config": (a0, a1), "offset": (shared,)}
        if reverse_order
        else {"config": (a0, a1), "state": (b0, b1, b2), "offset": (shared,)}
    )
    policy = InvocationPolicy(
        group_by=GroupByStrategy.ANCESTOR_DESCENDANT,
        shared_input_roles=("offset",),
        artifacts_per_unit=2,
    )
    units = list(partition_occurrence_inputs(inputs, policy, lineage=snapshot))

    assert [len(unit["config"]) for unit in units] == [2, 1]
    pairs = [
        (cfg, state)
        for unit in units
        for cfg, state in zip(unit["config"], unit["state"], strict=True)
    ]
    assert pairs == [(a0, b0), (a0, b1), (a1, b2)]
    assert all(unit["offset"] == (shared,) for unit in units)


def test_lineage_same_delivery_reversed_dict_key_order() -> None:
    parent = _accepted("1", "structure", 0, value=1)
    child = _accepted("1", "metric", 0, value=2)
    p_parent, p_child = parent.accepted_producer(), child.accepted_producer()
    snapshot = _snapshot({p_parent: (), p_child: (p_parent,)})

    units = list(
        partition_occurrence_inputs(
            {"child": (child,), "parent": (parent,)},
            InvocationPolicy(group_by=GroupByStrategy.ANCESTOR_DESCENDANT),
            lineage=snapshot,
        )
    )
    assert units == [{"child": (child,), "parent": (parent,)}]


@pytest.mark.parametrize("reverse_order", [False, True])
def test_lineage_bidirectional_ancestry_raises(reverse_order: bool) -> None:
    a0 = _accepted("a", "left", 0, value=1)
    a1 = _accepted("a", "left", 1, value=2)
    b0 = _accepted("b", "right", 0, value=10)
    b1 = _accepted("b", "right", 1, value=20)
    p_a0, p_a1 = a0.accepted_producer(), a1.accepted_producer()
    p_b0, p_b1 = b0.accepted_producer(), b1.accepted_producer()
    snapshot = _snapshot(
        {
            p_a0: (),
            p_b1: (),
            p_b0: (p_a0,),
            p_a1: (p_b1,),
        }
    )

    inputs = (
        {"right": (b0, b1), "left": (a0, a1)}
        if reverse_order
        else {"left": (a0, a1), "right": (b0, b1)}
    )
    with pytest.raises(
        RuntimeError, match=r"bidirectional ancestry.*GroupByStrategy\.ZIP"
    ):
        list(
            partition_occurrence_inputs(
                inputs,
                InvocationPolicy(group_by=GroupByStrategy.ANCESTOR_DESCENDANT),
                lineage=snapshot,
            )
        )


def test_lineage_pairs_an_item_with_itself_and_refuses_disjoint_streams() -> None:
    a0 = _accepted("a", "items", 0, value=1)
    b0 = _accepted("b", "items", 0, value=2)
    p_a0, p_b0 = a0.accepted_producer(), b0.accepted_producer()
    snapshot = _snapshot({p_a0: (), p_b0: ()})
    policy = InvocationPolicy(group_by=GroupByStrategy.ANCESTOR_DESCENDANT)

    self_units = list(
        partition_occurrence_inputs(
            {"left": (a0,), "right": (a0,)}, policy, lineage=snapshot
        )
    )
    assert self_units == [{"left": (a0,), "right": (a0,)}]

    with pytest.raises(ValueError) as exc_info:
        list(
            partition_occurrence_inputs(
                {"left": (a0,), "right": (b0,)}, policy, lineage=snapshot
            )
        )
    msg = str(exc_info.value)
    assert (
        "ANCESTOR_DESCENDANT found no pairs between the 1 'left' and 1 'right' inputs"
        in msg
    )
    assert "share no common ancestor" in msg
    assert "COMMON_ANCESTOR" not in msg


def test_ancestor_descendant_sibling_diamond_recommends_common_ancestor() -> None:
    root = _accepted("0", "root", 0, value=0)
    left = _accepted("a", "left", 0, value=1)
    right = _accepted("b", "right", 0, value=2)
    p_root = root.accepted_producer()
    p_left = left.accepted_producer()
    p_right = right.accepted_producer()
    snapshot = _snapshot({p_root: (), p_left: (p_root,), p_right: (p_root,)})
    policy = InvocationPolicy(group_by=GroupByStrategy.ANCESTOR_DESCENDANT)

    with pytest.raises(ValueError) as exc_info:
        list(
            partition_occurrence_inputs(
                {"left": (left,), "right": (right,)}, policy, lineage=snapshot
            )
        )
    msg = str(exc_info.value)
    assert "ANCESTOR_DESCENDANT found no pairs" in msg
    assert "group_by=GroupByStrategy.COMMON_ANCESTOR" in msg


@pytest.mark.parametrize(
    "strategy",
    [GroupByStrategy.ANCESTOR_DESCENDANT, GroupByStrategy.COMMON_ANCESTOR],
)
def test_ancestry_empty_roles_yield_zero_partitions(
    strategy: GroupByStrategy,
) -> None:
    a0 = _accepted("a", "config", 0, value=1)
    shared = _unscoped("offset", 0, value=10)
    p_a0 = a0.accepted_producer()
    snapshot = _snapshot({p_a0: ()})

    policy = InvocationPolicy(group_by=strategy, shared_input_roles=("offset",))
    assert (
        list(
            partition_occurrence_inputs(
                {"config": (), "offset": (shared,)}, policy, lineage=None
            )
        )
        == []
    )
    assert (
        list(
            partition_occurrence_inputs(
                {"config": (a0,), "state": (), "offset": (shared,)},
                policy,
                lineage=snapshot,
            )
        )
        == []
    )
    assert (
        list(
            partition_occurrence_inputs(
                {"config": (), "state": (a0,), "offset": (shared,)},
                policy,
                lineage=snapshot,
            )
        )
        == []
    )


def test_lineage_three_roles_and_missing_snapshot_raise() -> None:
    a0 = _accepted("a", "r0", 0, value=1)
    b0 = _accepted("b", "r1", 0, value=2)
    c0 = _accepted("c", "r2", 0, value=3)
    p_a0, p_b0, p_c0 = (
        a0.accepted_producer(),
        b0.accepted_producer(),
        c0.accepted_producer(),
    )
    snapshot = _snapshot({p_a0: (), p_b0: (p_a0,), p_c0: (p_b0,)})
    policy = InvocationPolicy(group_by=GroupByStrategy.ANCESTOR_DESCENDANT)

    with pytest.raises(ValueError, match="verified accepted occurrence ancestry"):
        list(
            partition_occurrence_inputs({"a": (a0,), "b": (b0,)}, policy, lineage=None)
        )

    with pytest.raises(
        ValueError,
        match=r"exactly two input roles.*GroupByStrategy\.COMMON_ANCESTOR",
    ):
        list(
            partition_occurrence_inputs(
                {"a": (a0,), "b": (b0,), "c": (c0,)}, policy, lineage=snapshot
            )
        )


def test_common_ancestor_missing_snapshot_and_unscoped_input_raise() -> None:
    a0 = _accepted("a", "left", 0, value=1)
    b0 = _accepted("b", "right", 0, value=2)
    unscoped = _unscoped("right", 0, value=3)
    snapshot = _snapshot({a0.accepted_producer(): (), b0.accepted_producer(): ()})
    policy = InvocationPolicy(group_by=GroupByStrategy.COMMON_ANCESTOR)

    with pytest.raises(
        ValueError,
        match="COMMON_ANCESTOR grouping requires verified accepted occurrence ancestry",
    ):
        list(
            partition_occurrence_inputs({"a": (a0,), "b": (b0,)}, policy, lineage=None)
        )

    with pytest.raises(
        ValueError,
        match="COMMON_ANCESTOR grouping requires accepted producer scope for every input",
    ):
        list(
            partition_occurrence_inputs(
                {"a": (a0,), "b": (unscoped,)}, policy, lineage=snapshot
            )
        )


def test_common_ancestor_pairing_batching_shared_role_and_orphan_warnings(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(logging.getLogger("artisan"), "propagate", True)
    seed = _accepted("0", "seed", 0, value=0)
    d1 = _accepted("1", "design", 0, value=1)
    d2 = _accepted("2", "design", 1, value=2)
    d3 = _accepted("3", "design", 2, value=3)
    x1 = _accepted("a", "left", 0, value=10)
    x3 = _accepted("a", "left", 1, value=30)
    y1a = _accepted("b", "right", 0, value=11)
    y1b = _accepted("b", "right", 1, value=12)
    y2 = _accepted("b", "right", 2, value=21)
    shared = _unscoped("offset", 0, value=100)

    p_seed, p_d1, p_d2, p_d3 = (
        seed.accepted_producer(),
        d1.accepted_producer(),
        d2.accepted_producer(),
        d3.accepted_producer(),
    )
    p_x1, p_x3 = x1.accepted_producer(), x3.accepted_producer()
    p_y1a, p_y1b, p_y2 = (
        y1a.accepted_producer(),
        y1b.accepted_producer(),
        y2.accepted_producer(),
    )
    snapshot = _snapshot(
        {
            p_seed: (),
            p_d1: (p_seed,),
            p_d2: (p_seed,),
            p_d3: (p_seed,),
            p_x1: (p_d1,),
            p_x3: (p_d3,),
            p_y1a: (p_d1,),
            p_y1b: (p_d1,),
            p_y2: (p_d2,),
        }
    )
    policy = InvocationPolicy(
        group_by=GroupByStrategy.COMMON_ANCESTOR,
        shared_input_roles=("offset",),
        artifacts_per_unit=1,
    )
    with caplog.at_level(logging.WARNING):
        units = list(
            partition_occurrence_inputs(
                {"left": (x1, x3), "right": (y1a, y1b, y2), "offset": (shared,)},
                policy,
                lineage=snapshot,
            )
        )
    assert units == [
        {"left": (x1,), "right": (y1a,), "offset": (shared,)},
        {"left": (x1,), "right": (y1b,), "offset": (shared,)},
    ]
    warnings = [
        rec.getMessage() for rec in caplog.records if rec.levelname == "WARNING"
    ]
    assert len(warnings) == 2
    assert any(
        "1 item(s) in role 'left'" in w and "unit aaaaaaaa (left[1])" in w
        for w in warnings
    )
    assert any(
        "1 item(s) in role 'right'" in w and "unit bbbbbbbb (right[2])" in w
        for w in warnings
    )


def test_common_ancestor_zero_matches_raises_before_logging_warnings(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(logging.getLogger("artisan"), "propagate", True)
    a0 = _accepted("a", "left", 0, value=1)
    b0 = _accepted("b", "right", 0, value=2)
    snapshot = _snapshot({a0.accepted_producer(): (), b0.accepted_producer(): ()})
    policy = InvocationPolicy(group_by=GroupByStrategy.COMMON_ANCESTOR)

    with caplog.at_level(logging.WARNING), pytest.raises(ValueError) as exc_info:
        list(
            partition_occurrence_inputs(
                {"left": (a0,), "right": (b0,)}, policy, lineage=snapshot
            )
        )
    assert (
        "COMMON_ANCESTOR found no matching groups across roles 'left' (1), 'right' (1)"
        in str(exc_info.value)
    )
    assert caplog.records == []
