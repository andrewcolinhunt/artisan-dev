"""A curator that reads a fixed view of the store runs as one unit."""

from __future__ import annotations

import math
from collections.abc import Callable, Iterator, Sized
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from enum import StrEnum
from pathlib import Path
from typing import Any, ClassVar

import polars as pl
import pytest
from fixtures.composition_operations import Measure, Transform, structure
from fixtures.pipeline_store import pipeline_store
from fixtures.retained_pipeline import NativePipelineRunner

from artisan.composites.base.compiler import compile_definition
from artisan.errors import StoreIntegrityError
from artisan.execution.admitted_worker import open_view
from artisan.execution.assignment_transport import (
    AdmittedAssignment,
    WorkerExecutionContext,
)
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.operations.curator import Filter, Merge
from artisan.orchestration.pipeline_manager import PipelineManager
from artisan.schemas import ExecuteInput, InputSpec, OutputSpec
from artisan.schemas.artifact.base import Artifact
from artisan.schemas.enums import CachePolicy, TablePath
from artisan.schemas.execution.admission import AdmissionRecord
from artisan.schemas.execution.curator_result import PassthroughResult
from artisan.schemas.orchestration.output_reference import OutputReference
from artisan.schemas.orchestration.step_lifecycle import StepDisposition, StepStatus
from artisan.schemas.orchestration.step_result import StepResult
from artisan.storage.core import committed_scan
from artisan.storage.core.artifact_store import ArtifactStore
from artisan.storage.core.fixed_store_view import FixedStoreView
from artisan.storage.core.provenance_store import ProvenanceStore
from artisan.storage.io.admission import read_admission_record
from artisan.storage.io.step_admission import read_step_admission

_LOOK: dict[str, Callable[[ArtifactStore, int], object]] = {}


class _Look(OperationDefinition):
    """Report what the test asks the store, and pass the inputs on."""

    name = "store_view_probe"

    class InputRole(StrEnum):
        items = "items"

    class OutputRole(StrEnum):
        items = "items"

    inputs: ClassVar = {"items": InputSpec(artifact_type="any")}
    outputs: ClassVar = {"items": OutputSpec(artifact_type="any", required=False)}
    hydrate_inputs: ClassVar[bool] = False
    independent_input_streams: ClassVar[bool] = True

    def execute_curator(
        self, inputs: Any, step_number: int, artifact_store: Any
    ) -> PassthroughResult:
        seen = _LOOK["now"](artifact_store, step_number)
        return PassthroughResult(
            passthrough={"items": inputs["items"]["artifact_id"].to_list()},
            metadata={"seen": seen},
        )


@pytest.fixture
def pipeline(tmp_path: Path) -> Iterator[PipelineManager]:
    with _open(tmp_path) as opened:
        yield opened


def _open(root: Path) -> PipelineManager:
    pipeline = PipelineManager.create(
        "store-view",
        str(root / "store"),
        str(root / "staging"),
        working_root=str(root / "work"),
    )
    pipeline.runner = NativePipelineRunner(pipeline_store(pipeline))
    return pipeline


def _source(pipeline: PipelineManager, *values: int) -> OutputReference:
    return pipeline.run(
        Transform,
        inputs={"structure": [structure(value) for value in values]},
        params={"add": 0},
        batch_strategy={"artifacts_per_unit": 6},
    ).output("structure")


def _look(
    monkeypatch: pytest.MonkeyPatch,
    pipeline: PipelineManager,
    source: OutputReference,
    question: Callable[[ArtifactStore, int], object],
    **options: Any,
) -> StepResult:
    monkeypatch.setitem(_LOOK, "now", question)
    return pipeline.run(_Look, inputs={"items": source}, **options)


def _unit(
    pipeline: PipelineManager, definition: type, step: StepResult, **params: object
) -> tuple[AdmissionRecord, WorkerExecutionContext]:
    """Return what the worker of a step's only unit was given."""
    store = pipeline_store(pipeline)
    state = pipeline._tracker.current_state(step.step_run_id)
    assert state.step_spec_id is not None
    admitted = read_step_admission(
        step.step_run_id, state.step_spec_id, delta_root=store.delta_root, fs=store.fs
    )
    (reference,) = admitted.assignments
    plan = compile_definition(definition, params=params, allow_curator=True)
    context = WorkerExecutionContext.from_dispatch(
        AdmittedAssignment(plan, reference), pipeline._dispatch.for_assignments()
    )
    return (
        read_admission_record(reference, delta_root=store.delta_root, fs=store.fs),
        context,
    )


def _index_height(store: ArtifactStore, _step_number: int) -> int:
    return store._fixed_view.scan(TablePath.ARTIFACT_INDEX).collect().height


def test_the_store_does_not_show_what_was_committed_later(
    pipeline: PipelineManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = _source(pipeline, 1, 2)
    step = _look(monkeypatch, pipeline, source, _index_height)
    assert step.status is StepStatus.SUCCEEDED, step.error
    assert step.metadata["seen"] == 2
    _source(pipeline, 3)
    store = open_view(*_unit(pipeline, _Look, step))
    assert store is not None
    assert _index_height(store, 0) == 2


def test_the_store_answers_for_the_run_of_the_step(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def names(store: ArtifactStore, _step_number: int) -> object:
        found = store.provenance.load_step_name_map()
        return {str(number): name for number, name in sorted(found.items())}

    with _open(tmp_path) as first:
        first.run(Merge, inputs=[_source(first, 1)])
    with _open(tmp_path) as second:
        step = _look(monkeypatch, second, _source(second, 1), names)
        assert step.status is StepStatus.SUCCEEDED, step.error
        assert step.metadata["seen"] == {"0": Transform.name, "1": _Look.name}


def _own(store: ArtifactStore) -> list[str]:
    assert isinstance(store._fixed_view, FixedStoreView)
    return sorted(store._fixed_view.unit_inputs or ())


def _by_type(store: ArtifactStore, ids: list[str]) -> list[Artifact]:
    kind = store.get_artifact_type(ids[0])
    assert kind is not None
    found = store.get_artifacts_by_type(artifact_type=kind, artifact_ids=ids)
    return list(found.values())


def _in_a_thread(store: ArtifactStore) -> object:
    with ThreadPoolExecutor(1) as pool:
        return pool.submit(store.provenance.load_backward_map).result()


_ABOUT_INPUTS: dict[str, Callable[[ArtifactStore], object]] = {
    "nothing": lambda store: None,
    "provenance": lambda store: store.provenance.load_type_map(_own(store)),
    "filesystem": lambda store: store.filesystem,
    "files_root": lambda store: store.files_root,
    "get_artifact": lambda store: store.get_artifact(_own(store)[0]),
    "get_artifacts_by_type": lambda store: _by_type(store, _own(store)),
    "artifact_exists": lambda store: store.artifact_exists(_own(store)[0]),
    "get_artifact_type": lambda store: store.get_artifact_type(_own(store)[0]),
    "load_type_map": lambda store: store.load_type_map(_own(store)),
    "load_metrics_df": lambda store: store.load_metrics_df(_own(store)),
    "load_original_names": lambda store: store.load_original_names(_own(store)),
}
_WIDER: dict[str, Callable[[ArtifactStore], object]] = {
    "base_path": lambda store: store.base_path,
    "capture_associated": lambda store: store.capture_associated(
        {_own(store)[0]: ("metric",)}
    ),
    "get_associated": lambda store: store.get_associated(set(_own(store)), "metric"),
}


_PROVENANCE: dict[str, Callable[[ProvenanceStore, list[str]], object]] = {
    "base_path": lambda store, _: store.base_path,
    "files_root": lambda store, _: store.files_root,
    "load_backward_map": lambda store, _: store.load_backward_map(),
    "load_forward_map": lambda store, _: store.load_forward_map(),
    "load_type_map": lambda store, _: store.load_type_map(),
    "load_step_map": lambda store, own: store.load_step_map(set(own)),
    "load_direct_edges_df": lambda store, own: store.load_direct_edges_df(own),
    "get_direct_ancestors": lambda store, own: store.get_direct_ancestors(own[0]),
    "get_direct_descendants": lambda store, own: store.get_direct_descendants(own[0]),
    "get_artifact_step_number": lambda store, own: store.get_artifact_step_number(
        own[0]
    ),
    "get_step_range": lambda store, own: store.get_step_range(own),
    "load_artifact_ids_by_type": lambda store, _: store.load_artifact_ids_by_type(
        "csv"
    ),
    "load_accepted_artifact_ids_by_step": lambda store, _: (
        store.load_accepted_artifact_ids_by_step("csv")
    ),
    "load_accepted_membership_df": lambda store, _: store.load_accepted_membership_df(),
    "load_accepted_lineage": lambda store, _: store.load_accepted_lineage(
        before_step=1
    ),
    "load_step_name_map": lambda store, _: store.load_step_name_map(),
    "load_edges_df": lambda store, _: store.load_edges_df(0, 1),
    "get_ancestor_ids": lambda store, own: store.get_ancestor_ids(own[0]),
    "trace_ancestors_df": lambda store, own: store.trace_ancestors_df(own),
    "trace_descendants_df": lambda store, own: store.trace_descendants_df(own),
    "get_descendant_ids": lambda store, own: store.get_descendant_ids(own[0]),
}


def test_every_store_query_is_sorted_by_what_its_answer_depends_on() -> None:
    offered = {name for name in vars(ArtifactStore) if not name.startswith("_")}
    assert offered - {"read_beyond_inputs"} == (
        _ABOUT_INPUTS.keys() - {"nothing"} | _WIDER.keys()
    )
    assert _PROVENANCE.keys() == {
        name for name in vars(ProvenanceStore) if not name.startswith("_")
    }


def test_a_store_has_no_public_attribute_that_is_not_counted(
    pipeline: PipelineManager,
) -> None:
    store = ArtifactStore(pipeline_store(pipeline).delta_root)
    for item in (store, store.provenance):
        assert [name for name in vars(item) if not name.startswith("_")] == []


@pytest.mark.parametrize("query", _PROVENANCE.values(), ids=_PROVENANCE.keys())
def test_provenance_queries_can_depend_on_more_than_the_inputs(
    pipeline: PipelineManager,
    monkeypatch: pytest.MonkeyPatch,
    query: Callable[[ProvenanceStore, list[str]], object],
) -> None:
    def ask(store: ArtifactStore, _step_number: int) -> bool:
        query(store.provenance, _own(store))
        return store.read_beyond_inputs

    step = _look(monkeypatch, pipeline, _source(pipeline, 1), ask)
    assert step.status is StepStatus.SUCCEEDED, step.error
    assert step.metadata["seen"] is True


@pytest.mark.parametrize(
    ("question", "reused"),
    [
        *(pytest.param(ask, True, id=name) for name, ask in _ABOUT_INPUTS.items()),
        *(pytest.param(ask, False, id=name) for name, ask in _WIDER.items()),
        pytest.param(
            lambda store: store.artifact_exists("0" * 32), False, id="other_artifact"
        ),
        pytest.param(
            lambda store: store.load_type_map([*_own(store), "0" * 32]),
            False,
            id="one_other_artifact",
        ),
        pytest.param(_in_a_thread, False, id="other_thread"),
    ],
)
def test_a_step_is_reused_only_if_it_asked_about_its_own_inputs(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    question: Callable[[ArtifactStore], object],
    reused: bool,
) -> None:
    def ask(store: ArtifactStore, _step_number: int) -> None:
        question(store)

    for policy in (CachePolicy.ALL_SUCCEEDED, CachePolicy.STEP_COMPLETED):
        dispositions = []
        for _ in range(2):
            with _open(tmp_path / policy.value) as pipeline:
                source = _source(pipeline, 1, 2)
                step = _look(monkeypatch, pipeline, source, ask, cache_policy=policy)
                assert step.status is StepStatus.SUCCEEDED, step.error
                dispositions.append(step.disposition)
        assert dispositions == [
            StepDisposition.EXECUTED,
            StepDisposition.CACHE_HIT if reused else StepDisposition.EXECUTED,
        ]
        if not reused:
            counts = step.metadata["cache_reuse"]
            assert (counts["searched_store"], counts["no_match"]) == (1, 0)


def test_an_input_does_not_say_which_step_made_it(
    pipeline: PipelineManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    def origins(store: ArtifactStore, _step_number: int) -> object:
        ids = _own(store)
        loaded = [store.get_artifact(ids[0]), *_by_type(store, ids)]
        return [getattr(item, "origin_step_number", "missing") for item in loaded]

    step = _look(monkeypatch, pipeline, _source(pipeline, 1), origins)
    assert step.metadata["seen"] == [None, None]


def test_ids_can_come_from_an_iterator(
    pipeline: PipelineManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    def ask(store: ArtifactStore, _step_number: int) -> list[int]:
        ids = _own(store)
        types = store.load_type_map(artifact_ids=iter(ids))
        return [len(store.load_original_names(iter(ids))), len(types)]

    step = _look(monkeypatch, pipeline, _source(pipeline, 1, 2), ask)
    assert step.status is StepStatus.SUCCEEDED, step.error
    assert step.metadata["seen"] == [2, 2]


def test_filter_rules_find_the_metrics_of_the_run(pipeline: PipelineManager) -> None:
    source = _source(pipeline, 1, 2, 3)
    pipeline.run(
        Measure,
        inputs={"structure": source},
        batch_strategy={"artifacts_per_unit": 6},
    )
    result = pipeline.run(
        Filter,
        inputs={"passthrough": pipeline.run(Merge, inputs=[source]).output("merged")},
        params={"criteria": [{"metric": "score", "operator": "gt", "value": 1}]},
    )
    assert result.status is StepStatus.SUCCEEDED, result.error
    assert result.metadata["diagnostics"]["total_input"] == 3
    assert result.metadata["diagnostics"]["total_passed"] == 2


def _damage_metrics(pipeline: PipelineManager, damage: str) -> None:
    """Change what the metrics table says, or lose a row, without a new commit."""
    table = Path(pipeline_store(pipeline).delta_root) / "artifacts/metrics"
    (path,) = table.rglob("*.parquet")
    rows = pl.read_parquet(path)
    if damage == "lost row":
        rows = rows.head(rows.height - 1)
    elif damage == "name":
        rows = rows.with_columns(original_name=pl.lit("other"))
    else:
        rows = rows.with_columns(content=pl.lit(b'{"score": -1}'))
    rows.write_parquet(path)


def _metric_ids(store: ArtifactStore) -> list[str]:
    return sorted(store.provenance.load_artifact_ids_by_type("metric"))


_CONTENT_READS: dict[str, Callable[[ArtifactStore], Sized]] = {
    "get_artifact": lambda store: [
        store.get_artifact(item) for item in _metric_ids(store)
    ],
    "get_artifacts_by_type": lambda store: store.get_artifacts_by_type(
        _metric_ids(store), "metric"
    ),
    "get_associated": lambda store: store.get_associated(set(_own(store)), "metric"),
    "load_metrics_df": lambda store: store.load_metrics_df(_metric_ids(store)),
    "load_original_names": lambda store: store.load_original_names(_metric_ids(store)),
}


@pytest.mark.parametrize("damage", ["content", "name", "lost row"])
@pytest.mark.parametrize("read", _CONTENT_READS.values(), ids=_CONTENT_READS.keys())
def test_a_curator_cannot_read_damaged_content(
    pipeline: PipelineManager,
    monkeypatch: pytest.MonkeyPatch,
    read: Callable[[ArtifactStore], Sized],
    damage: str,
) -> None:
    source = _source(pipeline, 1, 2)
    pipeline.run(
        Measure,
        inputs={"structure": source},
        batch_strategy={"artifacts_per_unit": 6},
    )

    def ask(store: ArtifactStore, _step_number: int) -> int:
        return len(read(store))

    intact = _look(monkeypatch, pipeline, source, ask)
    assert intact.status is StepStatus.SUCCEEDED, intact.error
    assert intact.metadata["seen"] == 2
    _damage_metrics(pipeline, damage)
    refused = _look(monkeypatch, pipeline, source, ask)
    assert refused.status is StepStatus.FAILED
    assert refused.error is not None
    assert "ArtifactIntegrityError" in refused.error


@pytest.mark.parametrize("damage", ["content", "lost row"])
def test_filter_refuses_damaged_metrics(pipeline: PipelineManager, damage: str) -> None:
    source = _source(pipeline, 1, 2)
    pipeline.run(
        Measure,
        inputs={"structure": source},
        batch_strategy={"artifacts_per_unit": 6},
    )
    _damage_metrics(pipeline, damage)
    result = pipeline.run(
        Filter,
        inputs={"passthrough": source},
        params={"criteria": [{"metric": "score", "operator": "gt", "value": 0}]},
    )
    assert result.status is StepStatus.FAILED
    assert result.error is not None
    assert "ArtifactIntegrityError" in result.error


class _MeasureHuge(Measure):
    name = "store_view_measure_huge"

    def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
        return {"values": [1.7e308 for _ in inputs.inputs["values"]]}


def test_filter_diagnostics_may_hold_an_infinite_mean(
    pipeline: PipelineManager,
) -> None:
    source = _source(pipeline, 1, 2)
    pipeline.run(
        _MeasureHuge,
        inputs={"structure": source},
        batch_strategy={"artifacts_per_unit": 6},
    )
    result = pipeline.run(
        Filter,
        inputs={"passthrough": source},
        params={"criteria": [{"metric": "score", "operator": "gt", "value": 1}]},
    )
    assert result.status is StepStatus.SUCCEEDED, result.error
    (criterion,) = result.metadata["diagnostics"]["criteria"]
    assert criterion["pass_count"] == 2
    assert criterion["stats"]["mean"] == math.inf


def test_a_missing_commit_fails_the_step(
    pipeline: PipelineManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    step = _look(monkeypatch, pipeline, _source(pipeline, 1), _index_height)
    record, context = _unit(pipeline, _Look, step)
    assert record.view is not None
    changed = record.view.model_copy(update={"digest": "0" * 32})
    with pytest.raises(StoreIntegrityError, match="missing from the store"):
        open_view(record.model_copy(update={"view": changed}), context)


def test_only_a_unit_with_a_view_reaches_the_store(
    pipeline: PipelineManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    made = pipeline.run(
        Transform, inputs={"structure": [structure(1)]}, params={"add": 0}
    )
    source = made.output("structure")
    viewed, viewing = _unit(
        pipeline, _Look, _look(monkeypatch, pipeline, source, _index_height)
    )
    assert viewing.store_root == Path(pipeline_store(pipeline).delta_root)
    merged, _ = _unit(pipeline, Merge, pipeline.run(Merge, inputs=[source]))
    assert merged.view is not None
    record, context = _unit(pipeline, Transform, made, add=0)
    assert record.view is None
    assert context.store_root is None
    assert open_view(record, context) is None
    with pytest.raises(StoreIntegrityError, match="admitted with a view"):
        open_view(record, viewing)
    with pytest.raises(StoreIntegrityError, match="admitted with a view"):
        open_view(viewed, replace(viewing, store_root=None))


def test_a_view_finds_the_rows_of_a_unit_without_a_table_scan(
    pipeline: PipelineManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    def outputs(store: ArtifactStore, step_number: int) -> int:
        lineage = store.provenance.load_accepted_lineage(before_step=step_number)
        return lineage.outputs.height

    step = _look(monkeypatch, pipeline, _source(pipeline, 1, 2), outputs)
    assert step.error is None
    monkeypatch.setattr(
        committed_scan, "_scan_all_keys", lambda *_: pytest.fail("scanned a table")
    )
    store = open_view(*_unit(pipeline, _Look, step))
    assert store is not None
    assert outputs(store, 1) == step.metadata["seen"] == 4
