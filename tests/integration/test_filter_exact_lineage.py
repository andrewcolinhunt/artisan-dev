"""Check that Filter follows the executions that really led to a metric or an item.

Equal content is stored once, so one artifact can carry the parents that several
executions recorded. These pipelines name their items to make that happen.
"""

from __future__ import annotations

from collections.abc import Callable
from enum import StrEnum
from typing import Any, ClassVar

import pytest
from pydantic import BaseModel, Field

from artisan.operations.base.operation_definition import OperationDefinition
from artisan.operations.base.per_artifact import PerArtifact
from artisan.operations.curator import DeclareLineage, Filter, Merge
from artisan.orchestration import PipelineManager, StepStatus
from artisan.schemas import ArtifactResult, InputSpec, MetricArtifact, OutputSpec
from artisan.schemas.artifact.csv import CSVArtifact
from artisan.schemas.enums import GroupByStrategy
from artisan.schemas.execution.batch_strategy import BatchStrategy
from artisan.schemas.orchestration.output_reference import OutputReference
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.specs.input_models import (
    ExecuteInput,
    PostprocessInput,
    PreprocessInput,
)
from artisan.storage import ArtifactStore

from .conftest import create_native_pipeline

pytestmark = pytest.mark.integration

type Inputs = OutputReference | list[OutputReference] | list[str]


def _item(name: str) -> CSVArtifact:
    return CSVArtifact.draft(f"name\n{name}\n".encode(), "item.csv", 0)


def _name(item: Any) -> str:
    return item.content.decode().split()[1]


class MakeItems(OperationDefinition):
    """Make items whose content is only their name."""

    name = "make_items"

    class OutputRole(StrEnum):
        items = "items"

    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.items: OutputSpec(artifact_type="csv", derives_from={"inputs": []})
    }

    class Params(BaseModel):
        names: list[str] = Field(description="Items to make")

    params: Params

    def execute_function(self, inputs: ExecuteInput) -> None:
        return None

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        result = ArtifactResult()
        for name in self.params.names:
            result.add_artifact("items", _item(name), sources={})
        return result


class _NamedInput(OperationDefinition):
    """Pass the names of the input items to postprocess."""

    class InputRole(StrEnum):
        item = "item"

    inputs: ClassVar[dict[str, InputSpec]] = {
        InputRole.item: InputSpec(artifact_type="csv", materialize=False)
    }
    per_artifact_dispatch: ClassVar[bool] = False
    batch_strategy: BatchStrategy = BatchStrategy(artifacts_per_unit=1000)

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        items = inputs.input_artifacts["item"]
        return {"names": PerArtifact([_name(item) for item in items])}

    def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
        return {"names": list(inputs.inputs["names"])}


class DeriveItems(_NamedInput):
    """Make the named children of each input item."""

    name = "derive_items"

    class OutputRole(StrEnum):
        items = "items"

    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.items: OutputSpec(
            artifact_type="csv", derives_from={"inputs": ["item"]}
        )
    }

    class Params(BaseModel):
        children: dict[str, str] = Field(description="Child to make from each item")

    params: Params

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        result = ArtifactResult()
        for index, name in enumerate(inputs.memory_outputs["names"]):
            if name in self.params.children:
                result.add_artifact(
                    "items",
                    _item(self.params.children[name]),
                    sources={"item": [inputs.ref("item", index=index)]},
                )
        return result


class ScoreItems(_NamedInput):
    """Write the metric fields given for each item that has some."""

    name = "score_items"

    class OutputRole(StrEnum):
        metrics = "metrics"

    outputs: ClassVar[dict[str, OutputSpec]] = {
        OutputRole.metrics: OutputSpec(
            artifact_type="metric", derives_from={"inputs": ["item"]}
        )
    }

    class Params(BaseModel):
        fields: dict[str, dict[str, float]] = Field(description="Fields by item")

    params: Params

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        result = ArtifactResult()
        for index, name in enumerate(inputs.memory_outputs["names"]):
            if name in self.params.fields:
                result.add_artifact(
                    "metrics",
                    MetricArtifact.draft(self.params.fields[name], "score.json"),
                    sources={"item": [inputs.ref("item", index=index)]},
                )
        return result


def _make(run: PipelineManager, *names: str) -> OutputReference:
    step = run.run(MakeItems, name="make", params={"names": list(names)})
    return step.output("items")


def _derive(
    run: PipelineManager, name: str, items: Inputs, **children: str
) -> OutputReference:
    step = run.run(
        DeriveItems, name=name, inputs={"item": items}, params={"children": children}
    )
    return step.output("items")


def _score(
    run: PipelineManager, items: Inputs, name: str = "score", **scores: float
) -> OutputReference:
    fields = {item: {"score": score} for item, score in scores.items()}
    step = run.run(
        ScoreItems, name=name, inputs={"item": items}, params={"fields": fields}
    )
    assert step.error is None, step.error
    return step.output("metrics")


def _select(
    run: PipelineManager,
    items: Inputs,
    metrics: Inputs | None = None,
    metric: str = "score",
    **selector: str | int,
) -> StepResult:
    criterion = {"metric": metric, "operator": "gt", "value": 0.5, **selector}
    return run.run(
        Filter,
        name="select",
        inputs={"passthrough": items}
        | ({} if metrics is None else {"metrics": metrics}),
        params={"criteria": [criterion]},
    )


@pytest.fixture
def start(pipeline_env: dict[str, str]) -> Callable[[str], PipelineManager]:
    """Start a run in one shared store."""
    return lambda name: create_native_pipeline(name=name, **pipeline_env)


@pytest.fixture
def ids(pipeline_env: dict[str, str]) -> Callable[..., dict[str, str]]:
    """Read the names and artifact IDs that one step of a run accepted."""

    def read(run: PipelineManager, step: StepResult) -> dict[str, str]:
        assert step.error is None, step.error
        store = ArtifactStore(pipeline_env["delta_root"])
        membership = store.provenance.load_accepted_membership_df(
            pipeline_run_id=run.config.pipeline_run_id,
            step_numbers=[step.step_number],
        )
        return {
            _name(store.get_artifact(artifact_id)): artifact_id
            for artifact_id in membership["artifact_id"]
        }

    return read


def test_given_metrics_follow_the_run_that_scored_them(start, ids) -> None:
    """The filter's own run made the scored sequences from the other parents."""
    with start("first") as first:
        designs = _make(first, "P1", "P2")
        sequences = _derive(first, "sequences", designs, P1="X", P2="W")
        scores = _score(first, sequences, X=0.9, W=0.1)
    with start("second") as second:
        designs = _make(second, "P1", "P2")
        assert set(ids(second, _select(second, designs, scores))) == {"P1"}
        _derive(second, "sequences", designs, P1="W", P2="X")
        assert set(ids(second, _select(second, designs, scores))) == {"P1"}


def test_given_metrics_of_two_runs_keep_their_own_parents(start, ids) -> None:
    scores = []
    for name, children, score in (
        ("first", {"P1": "X", "P2": "W"}, 0.9),
        ("second", {"P1": "W", "P2": "X"}, 0.1),
    ):
        with start(name) as run:
            designs = _make(run, "P1", "P2")
            sequences = _derive(run, "sequences", designs, **children)
            scores.append(_score(run, sequences, X=score))
    with start("third") as third:
        designs = _make(third, "P1", "P2")
        assert set(ids(third, _select(third, designs, scores))) == {"P1"}


def test_two_steps_with_an_equal_output_keep_their_own_parents(start, ids) -> None:
    """P1 also made X, but only the X that P2 made was scored."""
    with start("run") as run:
        designs = _make(run, "P1", "P2")
        _derive(run, "sequences_a", designs, P1="X", P2="W")
        sequences = _derive(run, "sequences_b", designs, P1="Z", P2="X")
        scores = _score(run, sequences, X=0.9)
        for step in (
            _select(run, designs),
            _select(run, designs, step="score"),
            _select(run, designs, scores),
        ):
            assert set(ids(run, step)) == {"P2"}


def test_descendants_take_the_score_of_their_own_ancestor(start, ids) -> None:
    """Both folds come from an X, but only one of those came from the scored P1."""
    with start("run") as run:
        designs = _make(run, "P1", "P2")
        scores = _score(run, designs, P1=0.9)
        folds = [
            _derive(
                run,
                f"folds_{name}",
                _derive(run, f"sequences_{name}", designs, **{parent: "X"}),
                X=f"Y{name}",
            )
            for name, parent in (("a", "P1"), ("b", "P2"))
        ]
        merged = run.run(Merge, inputs={"a": folds[0], "b": folds[1]}).output("merged")
        for step in (
            _select(run, merged, step="score"),
            _select(run, merged, scores),
        ):
            assert set(ids(run, step)) == {"Ya"}


def test_intermediate_of_another_run_keeps_the_parents_it_had_there(start, ids) -> None:
    """An older run made the same X from P1; the scored and folded X came from P2."""
    for name, children in (
        ("first", {"P1": "X", "P2": "W"}),
        ("second", {"P1": "Z", "P2": "X"}),
    ):
        with start(name) as run:
            sequences = _derive(run, "sequences", _make(run, "P1", "P2"), **children)
    with start("third") as third:
        designs = _make(third, "P1", "P2")
        scores = _score(third, sequences, X=0.9)
        for step in (
            _select(third, designs),
            _select(third, designs, step="score"),
            _select(third, designs, scores),
        ):
            assert set(ids(third, step)) == {"P2"}
        _score(third, designs, name="parents", P1=0.9)
        folds = _derive(third, "folds", sequences, X="Yx", Z="Yz")
        step = _select(third, folds, step="parents")
        assert set(ids(third, step)) == {"Yz"}


def test_bare_ids_raise_only_when_their_origin_matters(start, ids) -> None:
    """An ID alone does not say which run's X was scored."""
    for name, children in (
        ("first", {"P1": "X", "P2": "W"}),
        ("second", {"P1": "W", "P2": "X"}),
    ):
        with start(name) as run:
            _derive(run, "sequences", _make(run, "P1", "P2"), **children)
    sequence_ids = ids(run, next(step for step in run if step.step_name == "sequences"))
    with start("third") as third:
        scores = _score(third, [sequence_ids["X"], sequence_ids["W"]], X=0.9, W=0.1)
        step = _select(third, _make(third, "P1", "P2"), scores)
        assert step.status is StepStatus.FAILED
        assert sequence_ids["X"] in step.error or sequence_ids["W"] in step.error
        assert "Pass the output of the step that made it" in step.error
        assert set(ids(third, _select(third, list(sequence_ids.values()), scores))) == {
            "X"
        }
        folds = _derive(third, "folds", list(sequence_ids.values()), X="Yx", W="Yw")
        assert set(ids(third, _select(third, folds, scores))) == {"Yx"}


def test_declared_lineage_applies_to_the_declared_output(start, ids) -> None:
    """Scores of an item count for the parents that a later step declared for it."""
    with start("run") as run:
        designs = _make(run, "P1", "P2")
        external = run.run(
            MakeItems, name="external", params={"names": ["X", "W"]}
        ).output("items")
        scores = _score(run, external, X=0.9, W=0.1)
        run.run(
            DeclareLineage,
            inputs={"parents": designs, "children": external},
            params={"pairing": GroupByStrategy.ZIP},
        )
        for step in (
            _select(run, designs),
            _select(run, designs, step="score"),
            _select(run, designs, scores),
        ):
            assert set(ids(run, step)) == {"P1"}


def test_every_parent_of_a_chain_of_declarations_counts(start, ids) -> None:
    """Each parent takes the score of an item that several steps declared."""
    with start("run") as run:
        first, second = _make(run, "P1"), _make(run, "P2")
        external = run.run(MakeItems, name="external", params={"names": ["X"]})
        scores = _score(run, external.output("items"), X=0.9)
        children = external.output("items")
        for parents in (first, second):
            children = run.run(
                DeclareLineage,
                inputs={"parents": parents, "children": children},
                params={"pairing": GroupByStrategy.ZIP},
            ).output("children")
        for parents, name in ((first, "P1"), (second, "P2")):
            for step in (
                _select(run, parents),
                _select(run, parents, step="score"),
                _select(run, parents, scores),
            ):
                assert set(ids(run, step)) == {name}


def test_scores_split_over_steps_of_one_run_can_be_given_together(start, ids) -> None:
    with start("run") as run:
        items = _make(run, "A", "B", "C")
        _score(run, _make(run, "K"), name="controls", K=0.9)
        first = _score(run, items, name="first", A=0.9, B=0.2)
        second = _score(run, items, name="second", C=0.8)
        step = _select(run, items, [first, second])
        assert set(ids(run, step)) == {"A", "C"}
        assert ids(run, _select(run, items, first)).keys() == {"A"}


def test_equal_score_of_an_unrelated_step_is_not_a_second_source(start, ids) -> None:
    """The control's score is the same metric artifact as A's score."""
    with start("run") as run:
        _score(run, _make(run, "K"), name="controls", K=0.9)
        items = _make(run, "A", "B")
        _score(run, items, name="designs", A=0.9, B=0.2)
        step = _select(run, items)
        assert set(ids(run, step)) == {"A"}
        (criterion,) = step.metadata["diagnostics"]["criteria"]
        assert criterion["resolved_from_step"] == 3


def test_chained_filter_selects_nothing_when_a_field_is_missing_for_all_items(
    start, ids
) -> None:
    with start("run") as run:
        items = _make(run, "A", "B")
        run.run(
            ScoreItems,
            name="score",
            inputs={"item": items},
            params={"fields": {"A": {"score": 0.1, "rmsd": 0.9}, "B": {"score": 0.9}}},
        )
        left = _select(run, items)
        assert set(ids(run, left)) == {"B"}
        step = _select(run, left.output("passthrough"), metric="rmsd")
        assert ids(run, step) == {}
        step = _select(run, left.output("passthrough"), metric="rsmd")
        assert step.status is StepStatus.FAILED
        assert "has the field 'rsmd'. Fields: rmsd, score." in step.error


def test_scores_of_ancestors_are_marked_in_the_diagnostics(start, ids) -> None:
    """An unscored child uses its parent's score only if no item has its own."""
    with start("run") as run:
        parents = _make(run, "P1", "P2")
        children = _derive(run, "children", parents, P1="C1", P2="C2")
        everything = run.run(Merge, inputs={"a": parents, "b": children})
        for name, scores, expected, from_ancestors in (
            ("parents_only", {"P1": 0.9, "P2": 0.9}, {"C1", "C2"}, True),
            ("one_child", {"P1": 0.9, "P2": 0.9, "C1": 0.8}, {"C1"}, False),
        ):
            _score(run, everything.output("merged"), name=name, **scores)
            step = _select(run, children, step=name)
            assert set(ids(run, step)) == expected
            (criterion,) = step.metadata["diagnostics"]["criteria"]
            assert criterion["uses_ancestor_metrics"] is from_ancestors
