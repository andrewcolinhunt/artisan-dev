"""Shared singleton inputs and optional parents retain exact invocation semantics."""

from __future__ import annotations

import json

import pytest
from fixtures.input_contract_operations import (
    NestedSharedOffset,
    SharedOffset,
    SplitSharedOffset,
    metric,
    named_metric,
)

from artisan.composites.base.compiler import compile_definition
from artisan.execution import run_operation
from artisan.execution.composition import validate_local_inputs
from artisan.execution.inputs.occurrence_grouping import (
    InputSelection,
    partition_occurrence_inputs,
)
from artisan.execution.inputs.partitioning import partition_local_inputs
from artisan.schemas.composites.plan import InvocationPolicy
from artisan.schemas.enums import GroupByStrategy
from artisan.schemas.provenance.occurrence import OccurrenceAddress


@pytest.mark.parametrize(
    "strategy", [None, GroupByStrategy.ZIP, GroupByStrategy.CROSS_PRODUCT]
)
def test_shared_selection_preserves_biological_partition_order(
    strategy: GroupByStrategy | None,
) -> None:
    original = {"a": ("a0", "a1", "a0"), "b": ("b0", "b1", "b2")}
    base = InvocationPolicy(group_by=strategy, artifacts_per_unit=2)
    expected = list(partition_local_inputs(original, base))
    shared = base.model_copy(update={"shared_input_roles": ("offset",)})
    actual = list(partition_local_inputs({"offset": ("one",), **original}, shared))
    assert actual == [{"offset": ("one",), **unit} for unit in expected]


@pytest.mark.parametrize("selected", [None, (), ("same", "same"), ("one", "two")])
@pytest.mark.parametrize("source", [(), ("work",)])
def test_shared_cardinality_is_checked_before_zero_work(
    selected: tuple[str, ...] | None, source: tuple[str, ...]
) -> None:
    inputs = {"source": source}
    if selected is not None:
        inputs["offset"] = selected
    policy = InvocationPolicy(shared_input_roles=("offset",))
    with pytest.raises(ValueError, match="exactly one occurrence"):
        list(partition_local_inputs(inputs, policy))


def test_shared_dependency_does_not_create_biological_work() -> None:
    policy = InvocationPolicy(shared_input_roles=("offset",))
    assert (
        list(partition_local_inputs({"source": (), "offset": ("one",)}, policy)) == []
    )


@pytest.mark.parametrize(
    "operation", [SharedOffset, SplitSharedOffset, NestedSharedOffset]
)
def test_local_execution_preserves_singleton_and_optional_exact_edges(
    operation: type,
) -> None:
    inputs = {"source": [metric(value) for value in range(3)]}
    if operation is not NestedSharedOffset:
        inputs = {
            "offset": [metric(10)],
            **inputs,
            "context": [metric(20 + value) for value in range(3)],
        }
    result = run_operation(operation, inputs=inputs)
    assert [artifact.values["value"] for artifact in result.artifacts["metrics"]] == [
        10,
        11,
        12,
    ]
    assert result.support is not None
    projection = result.support.projection
    outputs = projection.export_roles()["metrics"]
    for output in outputs:
        parents = [edge.source for edge in projection.parents if edge.target == output]
        assert "source" in {parent.role for parent in parents}
        if operation is not NestedSharedOffset:
            assert [parent.index for parent in parents if parent.role == "offset"] == [
                0
            ]
    if operation is not NestedSharedOffset:
        assert [
            len(
                [
                    edge
                    for edge in projection.parents
                    if edge.target == output and edge.source.role == "context"
                ]
            )
            for output in outputs
        ] == [1, 0, 1]


def test_local_execution_preserves_boundary_and_nested_partition_identities() -> None:
    source = metric(3)
    result = run_operation(NestedSharedOffset, inputs={"source": [source] * 5})

    assert result.support is not None
    projection = result.support.projection
    visible_inputs = projection.input_roles()["source"]
    boundary_id = visible_inputs[0].invocation_id
    assert [(address.invocation_id, address.index) for address in visible_inputs] == [
        (boundary_id, index) for index in range(5)
    ]
    assert [
        (lineage.source_invocation, lineage.source_input_index)
        for lineage in result.lineage["metrics"]
    ] == [(boundary_id, index) for index in range(5)]

    child = compile_definition(NestedSharedOffset).recipe.calls[1].name
    outputs = projection.export_roles()["metrics"]
    assert [(output.invocation_id, output.index) for output in outputs] == [
        (
            f"{boundary_id}/root/{root}/"
            + json.dumps([[child], partition], separators=(",", ":")),
            index,
        )
        for root, partition, index in [
            (0, 0, 0),
            (0, 0, 1),
            (0, 1, 0),
            (1, 0, 0),
            (1, 0, 1),
        ]
    ]


def test_standalone_validation_rejects_bad_shared_selection_before_runtime() -> None:
    plan = compile_definition(SharedOffset)
    with pytest.raises(ValueError, match="exactly one occurrence"):
        validate_local_inputs(plan, {"source": [], "offset": [metric(1), metric(1)]})


def test_legacy_unit_counts_paired_rows_and_rejects_shared_only_work() -> None:
    from artisan.execution.models.execution_unit import ExecutionUnit

    unit = ExecutionUnit(
        operation=SharedOffset(),
        inputs={"offset": ["a" * 32], "source": ["b" * 32, "c" * 32]},
    )
    assert unit.get_batch_size() == 2
    with pytest.raises(ValueError, match="no admitted work"):
        ExecutionUnit(
            operation=SharedOffset(), inputs={"offset": ["a" * 32], "source": []}
        )


@pytest.mark.parametrize(("source_count", "shared_count"), [(2, 0), (2, 2), (0, 1)])
def test_admission_shape_rejects_invalid_shared_membership(
    source_count: int, shared_count: int
) -> None:
    from artisan.errors import StoreIntegrityError
    from artisan.execution.lineage.graph import OccurrenceGraph
    from artisan.storage.io.admission import _validate_input_contract

    graph = OccurrenceGraph()
    for role, count in (("source", source_count), ("offset", shared_count)):
        graph.declare_input_role(role)
        for _ in range(count):
            graph.add_input(role, metric(1))
    with pytest.raises(StoreIntegrityError):
        _validate_input_contract(
            compile_definition(SharedOffset).recipe, graph.project({}, {})
        )


def test_name_pairing_matches_stems_without_pairing_the_shared_dependency() -> None:
    artifacts = {
        "source": [
            named_metric("b.tar.gz", 0),
            named_metric("a.json", 1),
            named_metric("unmatched.bin", 2),
        ],
        "context": [named_metric("a.cfg", 20), named_metric("b.csv", 21)],
        "offset": [named_metric("reference.json", 10)],
    }
    selected = {
        role: tuple(
            InputSelection(
                artifact,
                OccurrenceAddress(invocation_id="supplied", role=role, index=index),
            )
            for index, artifact in enumerate(values)
        )
        for role, values in artifacts.items()
    }
    policy = InvocationPolicy(
        group_by=GroupByStrategy.NAME,
        shared_input_roles=("offset",),
        artifacts_per_unit=1,
    )
    units = list(partition_occurrence_inputs(selected, policy))
    assert units == [
        {
            "source": (selected["source"][1],),
            "context": (selected["context"][0],),
            "offset": selected["offset"],
        },
        {
            "source": (selected["source"][0],),
            "context": (selected["context"][1],),
            "offset": selected["offset"],
        },
    ]
