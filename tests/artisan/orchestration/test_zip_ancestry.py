"""ZIP refuses only pairs that recorded ancestry shows are misplaced."""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Iterator
from contextlib import contextmanager
from enum import StrEnum
from pathlib import Path
from typing import Any, ClassVar

import pytest
from fixtures.composition_operations import Measure, Transform, coordinate, structure
from fixtures.pipeline_store import pipeline_store
from fixtures.retained_pipeline import NativePipelineRunner
from pydantic import Field

from artisan.composites import CompositeContext, CompositeDefinition
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.operations.curator import DeclareLineage, Filter, Merge
from artisan.orchestration.engine.current_outputs import read_current_step_outputs
from artisan.orchestration.engine.zip_ancestry import (
    _ancestor_descendant_pairs_once,
    _common_ancestor_pairs_once,
    misplaced_pairs,
)
from artisan.orchestration.pipeline_manager import PipelineManager
from artisan.schemas import (
    ArtifactResult,
    BatchStrategy,
    CSVArtifact,
    GroupByStrategy,
    InputSpec,
    MetricArtifact,
    OutputSpec,
)
from artisan.schemas.execution.curator_result import PassthroughResult
from artisan.schemas.orchestration.output_reference import OutputReference
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.specs.input_models import (
    ExecuteInput,
    PostprocessInput,
    PreprocessInput,
)


def _misplaced(
    streams: dict[str, str], ancestry: dict[str, str]
) -> list[tuple[int, str, str, int]]:
    """Compare space-separated items, given each one's space-separated parents."""
    parents = {item: tuple(value.split()) for item, value in ancestry.items()}
    items = {
        role: [None if item == "?" else item for item in value.split()]
        for role, value in streams.items()
    }
    known = {item for values in items.values() for item in values if item}
    known.update(parent for values in parents.values() for parent in values)
    return [
        (pair.position, pair.role, pair.partner_role, pair.closer_position)
        for pair in misplaced_pairs(
            items, {item: parents.get(item, ()) for item in known | parents.keys()}
        )
    ]


# Four designs, each with a structure and a score of its own, from one seed.
_FAMILY = {
    **{f"d{i}": "seed" for i in range(1, 6)},
    **{f"x{i}": f"d{i}" for i in range(1, 6)},
    **{f"y{i}": f"d{i}" for i in range(1, 6)},
    **{f"z{i}": f"x{i}" for i in range(1, 6)},
}


@pytest.mark.parametrize(
    ("left", "right"),
    [
        ("d1 d2 d3", "x1 x2 x3"),
        ("x1 x2 x3", "y1 y2 y3"),
        ("d1 d2 d3", "z1 z2 z3"),
        ("y3 y1 y2", "z3 z1 z2"),
        ("d1 d2", "d1 d2"),
    ],
    ids=["child", "siblings", "grandchild", "same_reordering", "same_stream"],
)
def test_related_streams_in_step_are_accepted(left: str, right: str) -> None:
    assert _misplaced({"a": left, "b": right}, _FAMILY) == []


@pytest.mark.parametrize(
    ("left", "right", "ancestry"),
    [
        ("d1 d2 d3", "r1 r2 r3", _FAMILY),
        ("p1 p2 p3", "r1 r2 r3", {}),
        ("x1 x2 x3", "m1 m2 m3", {**_FAMILY, "m1": "seed", "m2": "seed", "m3": "seed"}),
        ("p1 p2", "r1 r2", dict.fromkeys(("p1", "p2", "r1", "r2"), "d1 d2")),
        ("p1 p2", "r1 r2", {"p1": "a b", "p2": "a b", "r1": "a", "r2": "b"}),
        ("x1 x2 c1", "y1 y2 c2", {**_FAMILY, "c1": "raw1", "c2": "raw2"}),
    ],
    ids=[
        "one_without_history",
        "two_without_history",
        "shared_seed",
        "all_from_all",
        "different_shared_ancestors",
        "one_pair_from_unregistered_inputs",
    ],
)
def test_ties_are_left_to_the_author(
    left: str, right: str, ancestry: dict[str, str]
) -> None:
    assert _misplaced({"a": left, "b": right}, ancestry) == []


def test_a_reordered_stream_is_misplaced_in_both_directions() -> None:
    assert _misplaced({"a": "d1 d2 d3", "b": "x2 x1 x3"}, _FAMILY) == [
        (0, "a", "b", 1),
        (0, "b", "a", 1),
        (1, "a", "b", 0),
        (1, "b", "a", 0),
    ]


def test_streams_that_lost_different_items_are_misplaced() -> None:
    found = _misplaced({"a": "x2 x3 x4", "b": "y1 y2 y3"}, _FAMILY)
    assert {(position, role) for position, role, _, _ in found} == {
        (0, "a"),
        (1, "a"),
        (1, "b"),
        (2, "b"),
    }


def test_a_lost_neighbour_leaves_one_pair_that_cannot_be_judged() -> None:
    """x3 and y2 are the only items left without a partner, so neither prefers one."""
    assert _misplaced({"a": "x1 x3 x4", "b": "y1 y2 y4"}, _FAMILY) == []


def test_one_related_pair_is_enough_to_find_a_misplaced_item() -> None:
    ancestry = {"r2": "d1"}
    assert _misplaced({"a": "d1 d2", "b": "r1 r2"}, ancestry) == [
        (0, "a", "b", 1),
        (1, "b", "a", 0),
    ]


@pytest.mark.parametrize(
    ("left", "right"),
    [
        ("d1 d1 d1", "d1 x1 z1"),
        ("d1 d1 d2 d2", "x1 y1 x2 y2"),
        ("d1 d1 d2 d2", "x1 x2 x2 x1"),
    ],
    ids=["reference", "grouped", "every_combination"],
)
def test_repeated_items_may_have_several_partners(left: str, right: str) -> None:
    assert _misplaced({"a": left, "b": right}, _FAMILY) == []


def test_a_repeated_item_does_not_hide_another_items_wrong_partner() -> None:
    assert _misplaced({"a": "d1 d1 d2", "b": "x1 x2 x3"}, _FAMILY) == [
        (1, "b", "a", 2),
        (2, "a", "b", 1),
    ]


def test_consecutive_generations_are_accepted() -> None:
    chain = {"g2": "g1", "g3": "g2", "g4": "g3"}
    assert _misplaced({"before": "g1 g2 g3", "after": "g2 g3 g4"}, chain) == []


# Each round makes x and s from a design d; the next design comes from x.
_ROUNDS = {
    "x1": "d1", "s1": "d1", "d2": "x1",
    "x2": "d2", "s2": "d2", "d3": "x2",
    "x3": "d3", "s3": "d3",
}  # fmt: skip


@pytest.mark.parametrize(
    ("left", "right", "ancestry"),
    [
        ("x1 x2 x3", "s1 s2 s3", _ROUNDS),
        ("d1 d2 d3", "s1 s2 s3", _ROUNDS),
        ("s1 s2", "s2 s3", _ROUNDS),
        ("s1 s2", "d2 d3", _ROUNDS),
        ("p1 q1", "p2 q2", {"p1": "a", "p2": "a", "a2": "p1", "q1": "a2", "q2": "a2"}),
        (
            "x1 x2",
            "s1 s2",
            {
                "b1": "d1",
                "x1": "b1",
                "c1": "d1",
                "s1": "c1",
                "d2": "s1",
                "b2": "d2",
                "x2": "b2",
                "c2": "d2",
                "s2": "c2 b1",
            },
        ),
    ],
    ids=[
        "same_round",
        "design_and_score",
        "scores_one_round_apart",
        "score_and_next_design",
        "parent_and_redesign",
        "score_compares_with_the_round_before",
    ],
)
def test_rounds_of_a_loop_are_accepted_in_order(
    left: str, right: str, ancestry: dict[str, str]
) -> None:
    assert _misplaced({"a": left, "b": right}, ancestry) == []


def test_rounds_of_a_loop_that_are_out_of_order_are_misplaced() -> None:
    assert _misplaced({"a": "x1 x2 x3", "b": "s1 s3 s2"}, _ROUNDS) == [
        (1, "b", "a", 2),
        (2, "a", "b", 1),
    ]


def test_an_item_beside_its_own_partner_is_not_reported() -> None:
    """x2 is closer to s3 than to s2, but s3 belongs with x3."""
    assert _misplaced({"a": "x1 x2 x3", "b": "s3 s2 s1"}, _ROUNDS) == [
        (0, "b", "a", 2),
        (2, "a", "b", 0),
    ]


@pytest.mark.parametrize(
    ("left", "right", "ancestry", "expected"),
    [
        ("d1 d2 d3", "x2 x1 x3", _FAMILY, True),
        ("x2 x1 x3", "d1 d2 d3", _FAMILY, True),
        ("d1 d2 d3", "z2 z1 z3", _FAMILY, True),
        ("d1 d2 d3", "x2 x3 x4", _FAMILY, False),
        ("d1 d1 d2 d2", "x2 y2 x1 y1", _FAMILY, False),
        ("x1 x2 x3", "y2 y1 y3", _FAMILY, False),
        ("d1 d2 d3", "x3 x2 x1", _ROUNDS, False),
        ("d1 d2 ?", "x2 x1 ?", _FAMILY, False),
    ],
    ids=[
        "children",
        "parents",
        "grandchildren",
        "lost_different_items",
        "repeated_items",
        "siblings",
        "each_descends_from_the_other",
        "no_producer",
    ],
)
def test_ancestor_descendant_is_suggested_only_if_it_pairs_every_item_once(
    left: str, right: str, ancestry: dict[str, str], expected: bool
) -> None:
    streams = [
        [None if item == "?" else item for item in value.split()]
        for value in (left, right)
    ]
    parents = defaultdict(
        tuple, {item: tuple(value.split()) for item, value in ancestry.items()}
    )
    assert _ancestor_descendant_pairs_once(*streams, parents) is expected


@pytest.mark.parametrize(
    ("streams_spec", "ancestry", "expected"),
    [
        ({"a": "x1 x2 x3", "b": "y2 y1 y3"}, _FAMILY, True),
        ({"a": "x1 x2 x3", "b": "y2 y1 y3", "c": "z3 z1 z2"}, _FAMILY, False),
        (
            {"a": "x1 x2 x3", "b": "y2 y1 y3", "c": "w3 w1 w2"},
            {**_FAMILY, "w1": "d1", "w2": "d2", "w3": "d3"},
            True,
        ),
        ({"a": "d1 d2 d3", "b": "x2 x1 x3"}, _FAMILY, False),
        ({"a": "x1 x2 x3", "b": "y2 y3 y4"}, _FAMILY, False),
        ({"a": "x1 x2 ?", "b": "y2 y1 ?"}, _FAMILY, False),
        ({"a": "x1 x2 x3", "b": "s2 s1 s3"}, _ROUNDS, False),
    ],
    ids=[
        "two_branch_diamond",
        "three_branch_with_directed_pair",
        "three_branch_parallel_diamond",
        "directed_parent_child",
        "lost_different_items",
        "no_producer",
        "iterative_rounds",
    ],
)
def test_common_ancestor_is_suggested_only_if_it_pairs_every_item_once(
    streams_spec: dict[str, str], ancestry: dict[str, str], expected: bool
) -> None:
    streams = {
        role: [None if item == "?" else item for item in value.split()]
        for role, value in streams_spec.items()
    }
    parents = defaultdict(
        tuple, {item: tuple(value.split()) for item, value in ancestry.items()}
    )
    assert _common_ancestor_pairs_once(streams, parents) is expected


def test_every_pair_of_streams_is_compared() -> None:
    assert _misplaced({"a": "d1 d2", "b": "x1 x2", "c": "z1 z2"}, _FAMILY) == []
    found = _misplaced({"a": "d1 d2", "b": "x1 x2", "c": "z2 z1"}, _FAMILY)
    assert {(role, other) for _, role, other, _ in found} == {
        ("a", "c"),
        ("b", "c"),
        ("c", "a"),
        ("c", "b"),
    }


def test_items_without_a_producer_are_never_judged() -> None:
    assert _misplaced({"a": "? ? ?", "b": "x1 x2 x3"}, _FAMILY) == []
    assert _misplaced({"a": "? d1 d2", "b": "x1 ? x2"}, _FAMILY) == []
    assert _misplaced({"a": "? d2 d1", "b": "x2 x1 ?"}, _FAMILY) == []
    assert _misplaced({"a": "? d2 d1", "b": "? x1 x2"}, _FAMILY) == [
        (1, "a", "b", 2),
        (1, "b", "a", 2),
        (2, "a", "b", 1),
        (2, "b", "a", 1),
    ]


def test_a_long_shared_history_is_compared_once() -> None:
    """Every item descends from a pool of many ancestors, round after round."""
    ancestry = {f"pool{i}": f"pool{i - 1} n{i}" for i in range(1, 2000)}
    ancestry |= {f"d{i}": "pool1999" for i in range(200)}
    ancestry |= {f"x{i}": f"d{i}" for i in range(200)}
    order = [f"x{i}" for i in range(200)]
    left = " ".join(f"d{i}" for i in range(200))
    assert _misplaced({"a": left, "b": " ".join(order)}, ancestry) == []
    order[3], order[7] = order[7], order[3]
    found = _misplaced({"a": left, "b": " ".join(order)}, ancestry)
    assert {position for position, *_ in found} == {3, 7}


class _Pair(OperationDefinition):
    """Record which coordinates were paired."""

    name = "zip_ancestry_pair"
    per_artifact_dispatch = False

    class InputRole(StrEnum):
        left = "left"
        right = "right"

    class OutputRole(StrEnum):
        metrics = "metrics"

    inputs: ClassVar = {
        role: InputSpec(artifact_type="csv", materialize=False)
        for role in ("left", "right")
    }
    outputs: ClassVar = {
        "metrics": OutputSpec(
            artifact_type="metric", derives_from={"inputs": ["left", "right"]}
        )
    }
    batch_strategy: BatchStrategy = BatchStrategy(artifacts_per_unit=100)

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        return {
            "pairs": [
                [coordinate(artifact) for artifact in pair]
                for pair in zip(*inputs.input_artifacts.values(), strict=True)
            ]
        }

    def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
        return {"pairs": inputs.inputs["pairs"]}

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        result = ArtifactResult()
        for index, pair in enumerate(inputs.memory_outputs["pairs"]):
            result.add_artifact(
                "metrics",
                MetricArtifact.draft(
                    {"pair": pair}, f"{pair[0]}.json", inputs.step_number
                ),
                sources={role: [inputs.ref(role, index=index)] for role in self.inputs},
            )
        return result


class _Triple(_Pair):
    """Record which coordinates of three streams were paired."""

    name = "zip_ancestry_triple"

    class InputRole(StrEnum):
        left = "left"
        middle = "middle"
        right = "right"

    inputs: ClassVar = {
        role: InputSpec(artifact_type="csv", materialize=False)
        for role in ("left", "middle", "right")
    }
    outputs: ClassVar = {
        "metrics": OutputSpec(
            artifact_type="metric",
            derives_from={"inputs": ["left", "middle", "right"]},
        )
    }


class _PairComposite(CompositeDefinition):
    name = "zip_ancestry_pair_composite"

    class InputRole(StrEnum):
        left = "left"
        right = "right"

    class OutputRole(StrEnum):
        metrics = "metrics"

    inputs: ClassVar = _Pair.inputs
    outputs: ClassVar = {"metrics": OutputSpec(artifact_type="metric")}
    batch_strategy: BatchStrategy = BatchStrategy(artifacts_per_unit=6)

    def compose(self, ctx: CompositeContext) -> None:
        moved = ctx.call(Transform, inputs={"structure": ctx.input("left")})
        paired = ctx.call(
            _Pair,
            inputs={"left": moved.output("structure"), "right": ctx.input("right")},
        )
        ctx.output("metrics", paired.output("metrics"))


class _Named(Transform):
    """Name each output after its design, and lose the units of given designs."""

    name = "zip_ancestry_named"

    class Params(Transform.Params):
        lose: list[int] = Field(default=[], description="Designs that fail.")

    params: Params = Params()

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        source = coordinate(inputs.input_artifacts["structure"][0])
        if source // 100 in self.params.lose:
            msg = "synthetic unit failure"
            raise RuntimeError(msg)
        return super().preprocess(inputs)

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        result = ArtifactResult()
        for index, value in enumerate(inputs.memory_outputs["values"]):
            result.add_artifact(
                "structure",
                CSVArtifact.draft(
                    f"coordinate\n{value}\n".encode(),
                    f"design_{value // 100}.csv",
                    inputs.step_number,
                ),
                sources={"structure": [inputs.ref("structure", index=index)]},
            )
        return result


class _Predict(Transform):
    """Make a structure and a score from each design."""

    name = "zip_ancestry_predict"

    class OutputRole(StrEnum):
        structure = "structure"
        score = "score"

    outputs: ClassVar = {
        role: OutputSpec(artifact_type="csv", derives_from={"inputs": ["structure"]})
        for role in ("structure", "score")
    }

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        result = ArtifactResult()
        for index, value in enumerate(inputs.memory_outputs["values"]):
            for role, offset in (("structure", 1), ("score", 2)):
                result.add_artifact(
                    role,
                    CSVArtifact.draft(
                        f"coordinate\n{value + offset}\n".encode(),
                        f"{role}.csv",
                        inputs.step_number,
                    ),
                    sources={"structure": [inputs.ref("structure", index=index)]},
                )
        return result


class _Reverse(OperationDefinition):
    """Pass the inputs on in reverse order."""

    name = "zip_ancestry_reverse"

    class InputRole(StrEnum):
        items = "items"

    class OutputRole(StrEnum):
        items = "items"

    inputs: ClassVar = {"items": InputSpec(artifact_type="any")}
    outputs: ClassVar = {"items": OutputSpec(artifact_type="any")}
    hydrate_inputs: ClassVar[bool] = False
    independent_input_streams: ClassVar[bool] = True

    def execute_curator(
        self, inputs: Any, step_number: int, artifact_store: Any
    ) -> PassthroughResult:
        items = inputs["items"]["artifact_id"].to_list()
        return PassthroughResult(passthrough={"items": items[::-1]})


class _Store:
    """One pipeline with designs 1 to 6, at coordinates 100 to 600."""

    def __init__(self, pipeline: PipelineManager) -> None:
        self.pipeline = pipeline
        self.designs = self.derive([structure(i) for i in range(1, 7)], multiply=100)

    def run(self, definition: Any, inputs: Any, **options: Any) -> StepResult:
        return self.pipeline.run(definition, inputs=inputs, **options)

    def derive(self, source: Any, **params: int) -> OutputReference:
        return self.run(
            Transform,
            {"structure": source},
            params={"add": 0, **params},
            batch_strategy={"artifacts_per_unit": 6},
        ).output("structure")

    def drop(self, source: OutputReference, *lost: int) -> OutputReference:
        """Filter out the designs with these numbers by their measured coordinate."""
        criteria = [
            {"metric": "score", "operator": "ne", "value": number * 100}
            for number in lost
        ]
        return self.run(
            Filter, {"passthrough": source}, params={"criteria": criteria}
        ).output("passthrough")

    def reorder(self, source: OutputReference) -> OutputReference:
        return self.run(_Reverse, {"items": source}).output("items")

    def lose(self, source: OutputReference, *lost: int, add: int) -> OutputReference:
        result = self.run(
            _Named,
            {"structure": source},
            params={"add": add, "lose": lost},
            batch_strategy={"units_per_worker": 6},
        )
        assert result.status == StepStatus.PARTIAL
        return result.output("structure")

    def members(self, reference: OutputReference) -> list[Any]:
        outputs = read_current_step_outputs(
            pipeline_store(self.pipeline), reference.source.step_run_id
        )
        role = next(role for role in outputs if role.role == reference.role)
        return [item.artifact for item in role.occurrences]

    def pairs(self, result: StepResult) -> set[tuple[int, ...]]:
        """Return the design number behind each paired item."""
        assert result.status == StepStatus.SUCCEEDED, result.error
        return {
            tuple(value // 100 for value in metric.values["pair"])
            for metric in self.members(result.output("metrics"))
        }


@contextmanager
def _open(root: Path) -> Iterator[_Store]:
    pipeline = PipelineManager.create(
        "zip-ancestry",
        str(root / "store"),
        str(root / "staging"),
        working_root=str(root / "work"),
    )
    pipeline.runner = NativePipelineRunner()
    with pipeline:
        yield _Store(pipeline)


@pytest.fixture
def store(tmp_path: Path) -> Iterator[_Store]:
    with _open(tmp_path) as opened:
        yield opened


def _own(*numbers: int) -> set[tuple[int, ...]]:
    return {(number, number) for number in numbers}


def test_creator_streams_in_step_still_pair(store: _Store) -> None:
    child = store.derive(store.designs, add=1)
    sibling = store.derive(store.designs, add=2)
    unrelated = store.derive([structure(i) for i in range(11, 17)], multiply=100)
    everyone = range(1, 7)
    for left, right in ((store.designs, child), (child, sibling)):
        assert store.pairs(store.run(_Pair, {"left": left, "right": right})) == _own(
            *everyone
        )
    result = store.run(_Pair, {"left": child, "right": unrelated})
    assert store.pairs(result) == {(i, i + 10) for i in everyone}


def test_reordered_curator_output_is_refused_and_ancestor_descendant_pairs_it(
    store: _Store,
) -> None:
    child = store.derive(store.designs, add=1)
    reordered = store.reorder(store.designs)
    for right in (reordered, store.drop(reordered)):
        streams = {"left": child, "right": right}
        result = store.run(_Pair, streams)
        assert result.status == StepStatus.FAILED
        assert "pairs are misplaced" in (result.error or "")
        assert "group_by=GroupByStrategy.ANCESTOR_DESCENDANT" in (result.error or "")
        paired = store.run(_Pair, streams, group_by=GroupByStrategy.ANCESTOR_DESCENDANT)
        assert store.pairs(paired) == _own(*range(1, 7))

    followed = store.derive(reordered, add=1)
    assert store.pairs(
        store.run(_Pair, {"left": followed, "right": reordered})
    ) == _own(*range(1, 7))
    streams = {"left": store.designs, "right": reordered}
    result = store.run(_Pair, streams)
    assert "group_by=GroupByStrategy.ANCESTOR_DESCENDANT" in (result.error or "")
    paired = store.run(_Pair, streams, group_by=GroupByStrategy.ANCESTOR_DESCENDANT)
    assert store.pairs(paired) == _own(*range(1, 7))


def test_reordered_parallel_diamonds_suggest_common_ancestor(store: _Store) -> None:
    branch_a = store.derive(store.designs, add=1)
    branch_b = store.derive(store.designs, add=2)
    branch_c = store.derive(store.designs, add=3)
    reordered_b = store.reorder(branch_b)

    # 2-role reordered parallel diamond
    two_streams = {"left": branch_a, "right": reordered_b}
    result = store.run(_Pair, two_streams)
    assert result.status == StepStatus.FAILED
    assert "group_by=GroupByStrategy.COMMON_ANCESTOR" in (result.error or "")
    paired = store.run(_Pair, two_streams, group_by=GroupByStrategy.COMMON_ANCESTOR)
    assert store.pairs(paired) == _own(*range(1, 7))

    # 3-role reordered parallel diamond
    three_streams = {"left": branch_a, "middle": reordered_b, "right": branch_c}
    result3 = store.run(_Triple, three_streams)
    assert result3.status == StepStatus.FAILED
    assert "group_by=GroupByStrategy.COMMON_ANCESTOR" in (result3.error or "")
    paired3 = store.run(
        _Triple, three_streams, group_by=GroupByStrategy.COMMON_ANCESTOR
    )
    assert store.pairs(paired3) == {(i, i, i) for i in range(1, 7)}


def test_merged_streams_pair_by_position(store: _Store) -> None:
    child = store.derive(store.designs, add=1)
    more = store.derive([structure(i) for i in range(11, 17)], multiply=100)
    designs = store.run(Merge, [store.designs, more, store.designs]).output("merged")
    more_children = store.derive(more, add=1)
    children = store.run(Merge, [child, more_children, child]).output("merged")
    order = [*range(1, 7), *range(11, 17), *range(1, 7)]
    assert [coordinate(item) // 100 for item in store.members(designs)] == order
    result = store.run(_Pair, {"left": designs, "right": children})
    assert store.pairs(result) == _own(*order)

    ordered = store.run(Merge, [store.designs, more]).output("merged")
    swapped = store.run(Merge, [more_children, child]).output("merged")
    result = store.run(_Pair, {"left": ordered, "right": swapped})
    assert result.status == StepStatus.FAILED
    assert "12 of 12 pairs are misplaced" in (result.error or "")


def test_filters_that_drop_different_items_are_refused(store: _Store) -> None:
    store.run(
        Measure, {"structure": store.designs}, batch_strategy={"artifacts_per_unit": 6}
    )
    first, last = store.drop(store.designs, 1), store.drop(store.designs, 6)
    for left, right in (
        (first, last),
        (store.derive(first, add=1), store.derive(last, add=2)),
    ):
        result = store.run(_Pair, {"left": left, "right": right})
        assert result.status == StepStatus.FAILED
        assert "of 5 pairs are misplaced" in (result.error or "")
        assert "COMMON_ANCESTOR would pair 4 tuple(s) and drop unmatched items" in (
            result.error or ""
        )


def test_creators_that_lose_different_units_are_refused_and_names_pair_them(
    store: _Store,
) -> None:
    left = store.lose(store.designs, 1, add=1)
    right = store.lose(store.designs, 6, add=2)
    result = store.run(_Pair, {"left": left, "right": right})
    assert result.status == StepStatus.FAILED
    assert "5 of 5 pairs are misplaced" in (result.error or "")
    assert "group_by=GroupByStrategy.NAME" in (result.error or "")
    streams = {"left": left, "right": right}
    paired = store.run(_Pair, streams, group_by=GroupByStrategy.NAME)
    assert store.pairs(paired) == _own(*range(2, 6))

    streams = {"parents": left, "children": right}
    zipped = {"pairing": GroupByStrategy.ZIP}
    result = store.run(DeclareLineage, streams, params=zipped)
    assert result.status == StepStatus.FAILED
    assert "pairing=GroupByStrategy.NAME" in (result.error or "")
    named = {"pairing": GroupByStrategy.NAME}
    result = store.run(DeclareLineage, streams, params=named)
    assert result.status == StepStatus.SUCCEEDED, result.error

    same = store.lose(store.designs, 1, add=2)
    assert store.pairs(store.run(_Pair, {"left": left, "right": same})) == _own(
        *range(2, 7)
    )


def test_the_error_names_the_items_and_an_input_to_pass_as_ids(store: _Store) -> None:
    left = store.lose(store.designs, 1, add=1)
    right = store.lose(store.designs, 6, add=2)
    lefts, rights = store.members(left), store.members(right)
    error = store.run(_Pair, {"left": left, "right": right}).error or ""
    named = re.search(
        r"At index 0, left design_2 \(artifact (\w+)\) is paired with "
        r"right design_1 \(artifact (\w+)\), but shares more ancestry with "
        r"right design_2 \(artifact (\w+)\) at index 1",
        error,
    )
    assert named is not None, error
    assert named.groups() == (
        lefts[0].artifact_id,
        rights[0].artifact_id,
        rights[1].artifact_id,
    )
    assert "pass 'right' as a list of artifact IDs" in error
    registered = [item.artifact_id for item in rights]
    shifted = store.run(_Pair, {"left": left, "right": registered})
    assert store.pairs(shifted) == {(i + 1, i) for i in range(1, 6)}
    result = store.run(
        DeclareLineage,
        {"parents": left, "children": registered},
        params={"pairing": GroupByStrategy.ZIP},
    )
    assert result.status == StepStatus.SUCCEEDED, result.error


def test_all_rounds_of_a_refinement_loop_pair_in_order(store: _Store) -> None:
    """Each next design comes from the structure, so structures precede later scores."""
    design, structures, scores = store.designs, [], []
    for _ in range(3):
        predicted = store.run(
            _Predict,
            {"structure": design},
            params={"add": 0},
            batch_strategy={"artifacts_per_unit": 6},
        )
        structures.append(predicted.output("structure"))
        scores.append(predicted.output("score"))
        design = store.derive(structures[-1], add=999)
    items = [turn * 10 + number for turn in range(3) for number in range(1, 7)]
    zipped = {"pairing": GroupByStrategy.ZIP}

    result = store.run(_Pair, {"left": structures, "right": scores})
    assert store.pairs(result) == _own(*items)
    streams = {"parents": structures, "children": scores}
    result = store.run(DeclareLineage, streams, params=zipped)
    assert result.status == StepStatus.SUCCEEDED, result.error
    result = store.run(_Pair, {"left": scores[:-1], "right": scores[1:]})
    assert store.pairs(result) == {(item, item + 10) for item in items[:12]}

    result = store.run(_Pair, {"left": structures, "right": scores[::-1]})
    assert result.status == StepStatus.FAILED
    assert "12 of 18 pairs are misplaced" in (result.error or "")


def test_a_rerun_records_the_declared_parents_again(tmp_path: Path) -> None:
    """The store already holds these declarations from the first run."""
    zipped = {"pairing": GroupByStrategy.ZIP}
    for count in (6, 6, 7):
        with _open(tmp_path) as store:
            raw = [structure(i) for i in range(1, count + 1)]
            parents = store.derive(raw, multiply=100)
            children = store.derive(raw, multiply=1000)
            result = store.run(
                DeclareLineage,
                {"parents": parents, "children": children},
                params=zipped,
            )
            declared = store.reorder(result.output("children"))
            streams = {"left": parents, "right": declared}
            result = store.run(_Pair, streams)
            assert result.status == StepStatus.FAILED
            assert "group_by=GroupByStrategy.ANCESTOR_DESCENDANT" in (
                result.error or ""
            )
            merged = store.run(Merge, [declared]).output("merged")
            for right in (declared, merged):
                result = store.run(
                    _Pair,
                    {"left": parents, "right": right},
                    group_by=GroupByStrategy.ANCESTOR_DESCENDANT,
                )
                assert result.status == StepStatus.SUCCEEDED, result.error
                assert sorted(
                    metric.values["pair"]
                    for metric in store.members(result.output("metrics"))
                ) == [[i * 100, i * 1000] for i in range(1, count + 1)]


def test_composite_inputs_are_checked(store: _Store) -> None:
    child = store.derive(store.designs, add=1)
    result = store.run(_PairComposite, {"left": store.designs, "right": child})
    assert store.pairs(result) == _own(*range(1, 7))
    reordered = store.reorder(store.designs)
    result = store.run(_PairComposite, {"left": reordered, "right": child})
    assert result.status == StepStatus.FAILED
    assert "pairs are misplaced" in (result.error or "")


def test_three_streams_are_checked_without_suggesting_lineage(store: _Store) -> None:
    child = store.derive(store.designs, add=1)
    reordered = store.reorder(store.designs)
    streams = {"left": store.designs, "middle": child, "right": child}
    result = store.run(_Triple, streams)
    assert store.pairs(result) == {(i, i, i) for i in range(1, 7)}
    result = store.run(_Triple, {**streams, "right": reordered})
    assert result.status == StepStatus.FAILED
    assert "GroupByStrategy.ANCESTOR_DESCENDANT" not in (result.error or "")
    assert "GroupByStrategy.COMMON_ANCESTOR" not in (result.error or "")


def test_declared_lineage_refuses_misplaced_parents(store: _Store) -> None:
    child = store.derive(store.designs, add=1)
    reordered = store.reorder(store.designs)
    zipped = {"pairing": GroupByStrategy.ZIP}
    result = store.run(
        DeclareLineage, {"parents": reordered, "children": child}, params=zipped
    )
    assert result.status == StepStatus.FAILED
    assert "pairs are misplaced" in (result.error or "")
    assert "GroupByStrategy.ANCESTOR_DESCENDANT" not in (result.error or "")
    assert "GroupByStrategy.COMMON_ANCESTOR" not in (result.error or "")
    assert "Neither ANCESTOR_DESCENDANT nor COMMON_ANCESTOR" not in (result.error or "")

    # Also check parallel diamond on DeclareLineage (lineage=False must not suggest COMMON_ANCESTOR)
    branch_a = store.derive(store.designs, add=1)
    branch_b = store.reorder(store.derive(store.designs, add=2))
    diamond_result = store.run(
        DeclareLineage,
        {"parents": branch_a, "children": branch_b},
        params=zipped,
    )
    assert diamond_result.status == StepStatus.FAILED
    assert "GroupByStrategy.COMMON_ANCESTOR" not in (diamond_result.error or "")
    assert "GroupByStrategy.ANCESTOR_DESCENDANT" not in (diamond_result.error or "")

    unrelated = store.derive([structure(i) for i in range(11, 17)], multiply=100)
    mixed = store.reorder(unrelated)
    for parents, children in ((store.designs, child), (reordered, mixed)):
        result = store.run(
            DeclareLineage, {"parents": parents, "children": children}, params=zipped
        )
        assert result.status == StepStatus.SUCCEEDED, result.error


def test_the_whole_history_is_read_once(
    store: _Store, monkeypatch: pytest.MonkeyPatch
) -> None:
    from artisan.orchestration.engine import zip_ancestry

    reads = []
    read = zip_ancestry.read_occurrence_ancestry
    monkeypatch.setattr(
        zip_ancestry,
        "read_occurrence_ancestry",
        lambda *args: reads.append(args) or read(*args),
    )
    current = store.designs
    for _ in range(3):
        current = store.derive(current, add=1)
    assert not reads
    store.pairs(store.run(_Pair, {"left": store.designs, "right": current}))
    assert len(reads) == 1
