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

from artisan.operations.curator import Merge
from artisan.operations.examples import DataGenerator, DataTransformer
from artisan.orchestration.engine.current_outputs import read_current_step_outputs
from artisan.orchestration.pipeline_manager import PipelineManager
from artisan.schemas.orchestration.step_lifecycle import StepStatus
from artisan.schemas.orchestration.step_result import StepResult
from artisan.storage.cache import retained_identity
from artisan.utils.hashing import compute_content_digest

from .conftest import create_native_pipeline

pytestmark = pytest.mark.integration

type NewRun = Callable[[], PipelineManager]


@pytest.fixture
def new_run(tmp_path: Path) -> NewRun:
    """Start another run on one store."""

    def start() -> PipelineManager:
        return create_native_pipeline(
            name="content",
            delta_root=tmp_path / "delta",
            staging_root=tmp_path / "staging",
            working_root=tmp_path / "work",
        )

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


def _artifact_ids(run: PipelineManager, result: StepResult) -> list[str]:
    (outputs,) = read_current_step_outputs(pipeline_store(run), result.step_run_id)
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


@pytest.mark.parametrize("kind", ["creator", "composite", "merge"])
def test_relations_through_reused_units_are_those_of_a_run_without_reuse(
    new_run: NewRun, kind: str
) -> None:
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
        measure = MeasureComposite if kind == "composite" else Measure
        for power in (1, 2):
            for source in sources:
                options = {} if kind == "composite" else {"params": {"power": power}}
                steps.append(
                    _run(
                        run,
                        measure,
                        inputs={"data": source},
                        batch_strategy=EACH,
                        skip_cache=skip,
                        **options,
                    )
                )
        measured = [step.output("metrics") for step in steps[-4:]]
        paired = _run(
            run,
            PairByLineage,
            inputs={"data": sources, "metrics": measured[1::-1]},
            batch_strategy=EACH,
            skip_cache=True,
        )
        collected = [
            _run(
                run,
                CollectMeasures,
                inputs={"data": source},
                batch_strategy=EACH,
                skip_cache=True,
            )
            for source in sources
        ]
        return {
            "steps": [_reuse(step) for step in steps],
            "relations": [suppliers(run, step) for step in (paired, *collected)],
            "content": [_artifact_ids(run, step) for step in (paired, *collected)],
        }

    with new_run() as run:
        script(run, 1, 2, 3, skip=False)
    with new_run() as run:
        partial = script(run, 1, 2, 3, 4, skip=False)
    with new_run() as run:
        whole = script(run, 1, 2, 3, 4, skip=False)
    with new_run() as run:
        expected = script(run, 1, 2, 3, 4, skip=True)
    assert all("disabled" in counts for counts in expected.pop("steps"))
    assert {"reused": 3, "no_match": 1} in partial.pop("steps")
    assert all(counts == {"whole_step": 1} for counts in whole.pop("steps"))
    assert partial == expected
    assert whole == expected
