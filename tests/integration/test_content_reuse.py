"""Units are reused for equal content, whichever step or run produced it."""

from __future__ import annotations

from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from fixtures.content_reuse import (
    CollectMeasures,
    Measure,
    MeasureComposite,
    PairByLineage,
    Tables,
    suppliers,
)
from fixtures.pipeline_store import pipeline_store

from artisan.operations.curator import DeclareLineage, Filter, Merge
from artisan.operations.examples import DataGenerator, DataTransformer
from artisan.orchestration.engine.current_outputs import (
    read_current_step_outputs,
    read_exact_step_outputs,
)
from artisan.orchestration.pipeline_manager import PipelineManager
from artisan.schemas.orchestration.output_reference import OutputReference
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.schemas.orchestration.step_result import StepResult
from artisan.storage.cache import retained_identity
from artisan.storage.core.fixed_store_view import FixedStoreView
from artisan.utils.hashing import compute_content_digest

from .conftest import create_native_pipeline

pytestmark = pytest.mark.integration

type NewRun = Callable[[], PipelineManager]


def _start_run(root: Path) -> PipelineManager:
    return create_native_pipeline(
        name="content",
        delta_root=root / "delta",
        staging_root=root / "staging",
        working_root=root / "work",
    )


@pytest.fixture
def new_run(tmp_path: Path) -> NewRun:
    """Start another run on one store."""

    def start() -> PipelineManager:
        return _start_run(tmp_path)

    return start


def _generate(run: PipelineManager, count: int = 3, **options: Any) -> StepResult:
    result = run.run(DataGenerator, params={"count": count, "seed": 5}, **options)
    assert result.status == StepStatus.SUCCEEDED, result.error
    return result


def _transform(run: PipelineManager, source: StepResult, **options: Any) -> StepResult:
    result = run.run(
        DataTransformer,
        inputs={"dataset": source.output("datasets")},
        batch_strategy={"artifacts_per_unit": 1},
        **options,
    )
    assert result.status == StepStatus.SUCCEEDED, result.error
    return result


def _artifact_ids(
    run: PipelineManager,
    result: StepResult,
    *,
    view: FixedStoreView | None = None,
) -> list[str]:
    committer = pipeline_store(run)
    if view is None:
        (outputs,) = read_current_step_outputs(committer, result.step_run_id)
    else:
        (outputs,) = read_exact_step_outputs(
            committer, result.step_run_id, view=view
        ).outputs
    return [item.artifact.artifact_id for item in outputs.occurrences]


def _reuse(result: StepResult) -> dict[str, int]:
    counts = result.metadata.get("cache_reuse", {"whole_step": 1})
    return {reason: count for reason, count in counts.items() if count}


def test_changed_key_definition_keeps_reused_steps_readable_and_misses(
    new_run: NewRun, monkeypatch: pytest.MonkeyPatch
) -> None:
    with new_run() as run:
        _transform(run, _generate(run))
    with new_run() as run:
        whole = _transform(run, _generate(run, skip_cache=True))
        assert _reuse(whole) == {"whole_step": 1}
        partial = _transform(run, _generate(run, count=4))
        assert _reuse(partial) == {"reused": 3, "no_match": 1}
        expected = _artifact_ids(run, partial)

    digest = retained_identity._digest
    monkeypatch.setattr(
        retained_identity,
        "_digest",
        lambda *args: compute_content_digest(digest(*args).encode()),
    )
    with new_run() as run:
        assert _artifact_ids(run, partial) == expected
        assert len(_artifact_ids(run, whole)) == 3
        source = _generate(run, count=4)
        assert _reuse(source) == {"no_match": 1}
        assert _reuse(_transform(run, source)) == {"no_match": 4}
    with new_run() as run:
        again = _transform(run, _generate(run, count=4))
        assert _reuse(again) == {"whole_step": 1}


def _run(run: PipelineManager, operation: type, **options: Any) -> StepResult:
    result = run.run(operation, **options)
    assert result.status == StepStatus.SUCCEEDED, result.error
    return result


EACH = {"artifacts_per_unit": 1, "units_per_worker": 8}
ALL_IN_ONE = {"artifacts_per_unit": 16}


@pytest.mark.parametrize(
    "kind", ["creator", "composite", "merge", "filter", "declared"]
)
def test_relations_through_reused_units_are_those_of_a_run_without_reuse(
    new_run: NewRun, tmp_path: Path, kind: str
) -> None:
    measure = MeasureComposite if kind == "composite" else Measure

    def prime(run: PipelineManager) -> None:
        source = _run(run, Tables, params={"values": (1,)}, skip_cache=True).output(
            "data"
        )
        if kind == "merge":
            source = _run(run, Merge, inputs=[source]).output("merged")
        if kind == "filter":
            source = _run(run, Filter, inputs={"passthrough": source}).output(
                "passthrough"
            )
        _run(run, measure, inputs={"data": source}, batch_strategy=EACH)

    def script(run: PipelineManager, *values: int, skip: bool) -> dict[str, Any]:
        # Two steps with equal content, so only the producers tell their outputs apart.
        sources = [
            _run(run, Tables, params={"values": values}, skip_cache=True).output("data")
            for _ in range(2)
        ]
        steps = []
        if kind == "merge":
            for index, source in enumerate(sources):
                steps.append(_run(run, Merge, inputs=[source], skip_cache=skip))
                sources[index] = steps[-1].output("merged")
        if kind == "filter":
            inputs = [{"passthrough": source} for source in sources]
            sources = [
                _run(run, Filter, inputs=item).output("passthrough") for item in inputs
            ]
        for source in sources:
            steps.append(
                _run(
                    run,
                    measure,
                    inputs={"data": source},
                    batch_strategy=EACH,
                    skip_cache=skip,
                )
            )
        measured = [step.output("metrics") for step in steps[-2:]]
        if kind == "declared":
            # Each score also gets the other step's equal data as its parent.
            for index, source in enumerate(sources[::-1]):
                steps.append(
                    _run(
                        run,
                        DeclareLineage,
                        inputs={"parents": source, "children": measured[index]},
                        params={"pairing": "zip"},
                        skip_cache=skip,
                    )
                )
            measured = [step.output("children") for step in steps[-2:]]
        related = [
            _run(
                run,
                operation,
                inputs=inputs,
                batch_strategy=ALL_IN_ONE,
                skip_cache=True,
            )
            for operation, inputs in (
                (PairByLineage, {"data": sources, "metrics": measured[::-1]}),
                (CollectMeasures, {"data": sources}),
            )
        ]
        committer = pipeline_store(run)
        view = FixedStoreView(committer, committer.capture_snapshot())
        return {
            "steps": [_reuse(step) for step in steps],
            "relations": [suppliers(run, step, view=view) for step in related],
            "content": [_artifact_ids(run, step, view=view) for step in related],
        }

    with new_run() as run:
        prime(run)
    with new_run() as run:
        partial = script(run, 1, 2, skip=False)
    with new_run() as run:
        whole = script(run, 1, 2, skip=False)
    with _start_run(tmp_path / "expected") as run:
        expected = script(run, 1, 2, skip=True)
    assert all("disabled" in counts for counts in expected.pop("steps"))
    partial_steps = partial.pop("steps")
    assert {"reused": 1, "no_match": 1} in partial_steps
    assert {"reused": 2} in partial_steps
    if kind in {"merge", "declared"}:
        assert {"reused": 1} in partial_steps
    assert all(counts == {"whole_step": 1} for counts in whole.pop("steps"))
    pair_units, collect_units = expected["relations"]
    assert len(pair_units) == 1
    assert len(collect_units) == 1
    assert [len(members) for *_, members in collect_units[0]["associations"]] == [
        3 if kind == "declared" else 2
    ] * 4
    assert partial == expected
    assert whole == expected


class ChangedMeasure(Measure):
    """Stand for ``Measure`` after its code was changed."""


ONE_UNIT = {"artifacts_per_unit": 4}
WHOLE = {"whole_step": 1}


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        pytest.param({}, WHOLE, id="nothing"),
        pytest.param({"name": "other"}, WHOLE, id="step_name"),
        pytest.param({"params": {"power": 1}}, WHOLE, id="explicit_default"),
        pytest.param(
            {"batch_strategy": {**EACH, "units_per_worker": 1}}, WHOLE, id="packing"
        ),
        pytest.param({"before": 1}, {"reused": 5}, id="step_number"),
        pytest.param(
            {"tables": {"values": (1, 2, 1, 3, 4, 5)}},
            {"reused": 5, "no_match": 1},
            id="one_file_added",
        ),
        pytest.param(
            {"tables": {"values": (4, 3, 1, 2, 1)}}, {"reused": 5}, id="order_of_units"
        ),
        pytest.param({"params": {"power": 2}}, {"no_match": 5}, id="parameters"),
        pytest.param({"operation": ChangedMeasure}, {"no_match": 5}, id="code"),
        pytest.param({"batch_strategy": ONE_UNIT}, {"no_match": 2}, id="batch_size"),
        pytest.param(
            {"tables": {"names": tuple("vwxyz")}}, {"no_match": 5}, id="names"
        ),
        pytest.param(
            {"tables": {"values": (6, 7, 8, 9, 10)}}, {"no_match": 5}, id="content"
        ),
    ],
)
def test_only_a_change_that_can_alter_the_result_prevents_reuse(
    new_run: NewRun, change: dict[str, Any], expected: dict[str, int]
) -> None:
    def script(
        *,
        tables: dict[str, Any] | None = None,
        before: int = 0,
        operation: type = Measure,
        **options: Any,
    ) -> StepResult:
        with new_run() as run:
            for _ in range(before):
                _run(run, Tables, params={"values": (0,)})
            params = {"values": (1, 2, 1, 3, 4), **(tables or {})}
            source = _run(run, Tables, params=params, skip_cache=True)
            options = {"batch_strategy": EACH, **options}
            return _run(
                run, operation, inputs={"data": source.output("data")}, **options
            )

    script()
    assert _reuse(script(**change)) == expected


def test_declared_children_are_associated_with_their_parents(new_run: NewRun) -> None:
    with new_run() as run:
        parents, others = (
            _run(run, Tables, params={"values": values}).output("data")
            for values in ((1, 2), (3, 4))
        )
        measured = _run(run, Measure, inputs={"data": others})
        _run(
            run,
            DeclareLineage,
            inputs={"parents": parents, "children": measured.output("metrics")},
            params={"pairing": "zip"},
        )
        found = [
            _run(run, CollectMeasures, inputs={"data": source}, skip_cache=True)
            for source in (parents, others)
        ]
        assert _artifact_ids(run, found[0]) == _artifact_ids(run, found[1])


def test_a_reused_declaration_gives_children_to_every_step_with_the_parent(
    new_run: NewRun,
) -> None:
    def declare(run: PipelineManager, *parents: OutputReference) -> StepResult:
        other = _run(run, Tables, params={"values": (7, 8)})
        measured = _run(run, Measure, inputs={"data": other.output("data")})
        return _run(
            run,
            DeclareLineage,
            inputs={"parents": list(parents), "children": measured.output("metrics")},
            params={"pairing": "zip"},
        )

    def source(run: PipelineManager) -> OutputReference:
        made = _run(run, Tables, params={"values": (1,)}, skip_cache=True)
        return made.output("data")

    with new_run() as run:
        declare(run, *[source(run)] * 2)
    with new_run() as run:
        parents = source(run), source(run)
        declared = declare(run, *parents)
        assert _reuse(declared) == {"reused": 1}
        collected = [
            _run(run, CollectMeasures, inputs={"data": parent}) for parent in parents
        ]
        assert _artifact_ids(run, collected[0]) == _artifact_ids(run, collected[1])
        for parent in parents:
            inputs = {"data": parent, "metrics": declared.output("children")}
            assert len(_artifact_ids(run, _run(run, PairByLineage, inputs=inputs))) == 2


@pytest.mark.parametrize("values", [(2, 1, 1), (1, 2), (1, 2, 2)])
def test_order_and_repeats_within_a_unit_prevent_reuse(
    new_run: NewRun, values: tuple[int, ...]
) -> None:
    def script(values: tuple[int, ...]) -> StepResult:
        with new_run() as run:
            source = _run(run, Tables, params={"values": values}, skip_cache=True)
            inputs = {"data": source.output("data")}
            return _run(run, Measure, inputs=inputs, batch_strategy=ONE_UNIT)

    assert _reuse(script((1, 2, 1))) == {"no_match": 1}
    assert _reuse(script((1, 2, 1))) == WHOLE
    assert _reuse(script(values)) == {"no_match": 1}


def test_equal_inputs_with_other_associated_artifacts_are_not_reused(
    new_run: NewRun,
) -> None:
    def script(*powers: int) -> StepResult:
        with new_run() as run:
            inputs = {"data": _run(run, Tables).output("data")}
            for power in powers:
                _run(run, Measure, inputs=inputs, params={"power": power})
            return _run(
                run,
                CollectMeasures,
                inputs=inputs,
                batch_strategy=ONE_UNIT,
                name="collect",
            )

    assert _reuse(script(1)) == {"no_match": 1}
    assert _reuse(script(1)) == WHOLE
    assert _reuse(script(1, 2)) == {"no_match": 1}
    assert _reuse(script(2)) == {"no_match": 1}
    assert _reuse(script(1)) == WHOLE


def test_a_step_after_a_filter_is_reused_if_the_same_artifacts_pass(
    new_run: NewRun,
) -> None:
    def script(limit: int, passing: slice) -> tuple[StepResult, StepResult]:
        with new_run() as run:
            # The tables are neither sorted by ID nor distinct.
            made = _run(run, Tables, params={"values": (3, 1, 2, 1, 4)})
            source = made.output("data")
            _run(run, Measure, inputs={"data": source}, skip_cache=True)
            kept = _run(
                run,
                Filter,
                inputs={"passthrough": source},
                params={
                    "criteria": [{"metric": "value", "operator": "lt", "value": limit}]
                },
            )
            assert _artifact_ids(run, kept) == _artifact_ids(run, made)[passing]
            inputs = {"data": kept.output("passthrough")}
            after = _run(run, Measure, inputs=inputs, batch_strategy=ONE_UNIT)
            return kept, after

    _, first = script(4, slice(0, 4))
    assert _reuse(first) == {"no_match": 1}
    kept, again = script(4, slice(0, 4))
    assert _reuse(kept) == {"operation_not_cacheable": 1}
    assert _reuse(again) == WHOLE
    _, other = script(3, slice(1, 4))
    assert _reuse(other) == {"no_match": 1}
