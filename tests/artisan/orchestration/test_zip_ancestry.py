"""ZIP refuses only pairs that recorded ancestry shows are misplaced."""

from __future__ import annotations

import re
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
from artisan.orchestration.engine.zip_ancestry import misplaced_pairs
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
from artisan.schemas.orchestration.output_reference import OutputReference
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.specs.input_models import (
    ExecuteInput,
    PostprocessInput,
    PreprocessInput,
)
from artisan.storage import ArtifactStore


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
    assert _misplaced({"a": "? d2 d1", "b": "x2 x1 ?"}, _FAMILY) == [
        (1, "a", "b", 0),
        (1, "b", "a", 2),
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
    pipeline.runner = NativePipelineRunner(pipeline_store(pipeline))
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


def test_reordered_curator_output_is_refused_and_lineage_pairs_it(
    store: _Store,
) -> None:
    child = store.derive(store.designs, add=1)
    for definition, inputs, role in (
        (Merge, [store.designs], "merged"),
        (Filter, {"passthrough": store.designs}, "passthrough"),
    ):
        reordered = store.run(definition, inputs).output(role)
        numbers = [coordinate(item) // 100 for item in store.members(reordered)]
        assert numbers != sorted(numbers)
        result = store.run(_Pair, {"left": child, "right": reordered})
        assert result.status == StepStatus.FAILED
        assert "pairs are misplaced" in (result.error or "")
        # Both descend from the designs and neither from the other.
        assert "GroupByStrategy.LINEAGE" not in (result.error or "")
        assert "LINEAGE cannot pair items that only share" in (result.error or "")

        followed = store.derive(reordered, add=1)
        assert store.pairs(
            store.run(_Pair, {"left": followed, "right": reordered})
        ) == _own(*range(1, 7))
        result = store.run(_Pair, {"left": store.designs, "right": reordered})
        assert "group_by=GroupByStrategy.LINEAGE" in (result.error or "")
        assert store.pairs(
            store.run(
                _Pair,
                {"left": store.designs, "right": reordered},
                group_by=GroupByStrategy.LINEAGE,
            )
        ) == _own(*range(1, 7))


def test_filters_that_drop_different_items_are_refused(store: _Store) -> None:
    store.run(
        Measure, {"structure": store.designs}, batch_strategy={"artifacts_per_unit": 6}
    )
    left = store.derive(store.drop(store.designs, 1), add=1)
    right = store.derive(store.drop(store.designs, 6), add=2)
    result = store.run(_Pair, {"left": left, "right": right})
    assert result.status == StepStatus.FAILED
    assert "of 5 pairs are misplaced" in (result.error or "")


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


def test_scores_of_consecutive_rounds_pair_by_registered_ids(store: _Store) -> None:
    """Later rounds share more ancestors, so references one round apart are refused."""
    design = store.derive([structure(1)], multiply=100)
    scores = []
    for _ in range(4):
        scores.append(
            store.run(
                Transform, {"structure": design}, params={"add": 1}, name="score"
            ).output("structure")
        )
        design = store.derive(design, add=100)
    result = store.run(_Pair, {"left": scores[:-1], "right": scores[1:]})
    assert result.status == StepStatus.FAILED
    assert "If this order is intended" in (result.error or "")

    provenance = ArtifactStore(store.pipeline.config.delta_root).provenance
    accepted = provenance.load_accepted_membership_df(
        pipeline_run_id=store.pipeline.config.pipeline_run_id, step_names=["score"]
    )
    registered = accepted.sort("step_number")["artifact_id"].to_list()
    rounds = {(1, 2), (2, 3), (3, 4)}
    for streams in (
        {"left": registered[:-1], "right": registered[1:]},
        {"left": scores[:-1], "right": registered[1:]},
    ):
        assert store.pairs(store.run(_Pair, streams)) == rounds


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
            declared = result.output("children")
            order = [coordinate(item) // 1000 for item in store.members(declared)]
            assert order != sorted(order)
            streams = {"left": parents, "right": declared}
            result = store.run(_Pair, streams)
            assert result.status == StepStatus.FAILED
            assert "group_by=GroupByStrategy.LINEAGE" in (result.error or "")
            result = store.run(_Pair, streams, group_by=GroupByStrategy.LINEAGE)
            assert result.status == StepStatus.SUCCEEDED, result.error
            assert sorted(
                metric.values["pair"]
                for metric in store.members(result.output("metrics"))
            ) == [[i * 100, i * 1000] for i in range(1, count + 1)]


def test_composite_inputs_are_checked(store: _Store) -> None:
    child = store.derive(store.designs, add=1)
    result = store.run(_PairComposite, {"left": store.designs, "right": child})
    assert store.pairs(result) == _own(*range(1, 7))
    reordered = store.run(Merge, [store.designs]).output("merged")
    result = store.run(_PairComposite, {"left": reordered, "right": child})
    assert result.status == StepStatus.FAILED
    assert "pairs are misplaced" in (result.error or "")


def test_three_streams_are_checked_without_suggesting_lineage(store: _Store) -> None:
    child = store.derive(store.designs, add=1)
    merged = store.run(Merge, [store.designs]).output("merged")
    streams = {"left": store.designs, "middle": child, "right": child}
    result = store.run(_Triple, streams)
    assert store.pairs(result) == {(i, i, i) for i in range(1, 7)}
    result = store.run(_Triple, {**streams, "right": merged})
    assert result.status == StepStatus.FAILED
    assert "GroupByStrategy.LINEAGE" not in (result.error or "")


def test_declared_lineage_refuses_misplaced_parents(store: _Store) -> None:
    child = store.derive(store.designs, add=1)
    merged = store.run(Merge, [store.designs]).output("merged")
    zipped = {"pairing": GroupByStrategy.ZIP}
    result = store.run(
        DeclareLineage, {"parents": merged, "children": child}, params=zipped
    )
    assert result.status == StepStatus.FAILED
    assert "pairs are misplaced" in (result.error or "")
    assert "GroupByStrategy.LINEAGE" not in (result.error or "")

    unrelated = store.derive([structure(i) for i in range(11, 17)], multiply=100)
    mixed = store.run(Merge, [unrelated]).output("merged")
    for parents, children in ((store.designs, child), (merged, mixed)):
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
