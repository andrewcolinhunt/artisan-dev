"""Outer occurrence grouping handles 1-role passthrough and DAG-derived lineage direction."""

from __future__ import annotations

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
        delivery_id=delivery_id,
        seal_digest=delivery_id,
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


@pytest.mark.parametrize("strategy", [GroupByStrategy.LINEAGE, GroupByStrategy.NAME])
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
        group_by=GroupByStrategy.LINEAGE,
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
            InvocationPolicy(group_by=GroupByStrategy.LINEAGE),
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
    with pytest.raises(RuntimeError, match="bidirectional ancestry"):
        list(
            partition_occurrence_inputs(
                inputs,
                InvocationPolicy(group_by=GroupByStrategy.LINEAGE),
                lineage=snapshot,
            )
        )


def test_lineage_pairs_an_item_with_itself_and_refuses_disjoint_streams() -> None:
    a0 = _accepted("a", "items", 0, value=1)
    b0 = _accepted("b", "items", 0, value=2)
    p_a0, p_b0 = a0.accepted_producer(), b0.accepted_producer()
    snapshot = _snapshot({p_a0: (), p_b0: ()})
    policy = InvocationPolicy(group_by=GroupByStrategy.LINEAGE)

    self_units = list(
        partition_occurrence_inputs(
            {"left": (a0,), "right": (a0,)}, policy, lineage=snapshot
        )
    )
    assert self_units == [{"left": (a0,), "right": (a0,)}]

    with pytest.raises(
        ValueError,
        match="LINEAGE found no pairs between the 1 'left' and 1 'right' inputs",
    ):
        list(
            partition_occurrence_inputs(
                {"left": (a0,), "right": (b0,)}, policy, lineage=snapshot
            )
        )


def test_lineage_empty_roles_yield_zero_partitions() -> None:
    a0 = _accepted("a", "config", 0, value=1)
    shared = _unscoped("offset", 0, value=10)
    p_a0 = a0.accepted_producer()
    snapshot = _snapshot({p_a0: ()})

    policy = InvocationPolicy(
        group_by=GroupByStrategy.LINEAGE, shared_input_roles=("offset",)
    )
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
    policy = InvocationPolicy(group_by=GroupByStrategy.LINEAGE)

    with pytest.raises(ValueError, match="verified accepted occurrence ancestry"):
        list(
            partition_occurrence_inputs({"a": (a0,), "b": (b0,)}, policy, lineage=None)
        )

    with pytest.raises(ValueError, match="exactly two input roles"):
        list(
            partition_occurrence_inputs(
                {"a": (a0,), "b": (b0,), "c": (c0,)}, policy, lineage=snapshot
            )
        )
