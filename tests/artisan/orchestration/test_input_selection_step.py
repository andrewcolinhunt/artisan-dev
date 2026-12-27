"""A curator that only selects inputs runs as one unit on creator records."""

from __future__ import annotations

import re
from collections.abc import Callable, Iterator, Mapping
from enum import StrEnum
from pathlib import Path
from typing import Any, ClassVar

import pytest
from fixtures.composition_operations import (
    Measure,
    PredictMeasure,
    Transform,
    coordinate,
    structure,
)
from fixtures.pipeline_store import pipeline_store
from fixtures.retained_pipeline import NativePipelineRunner
from pydantic import BaseModel, Field

from artisan.composites.base.compiler import compile_definition
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.operations.base.passthrough import selects_inputs
from artisan.operations.curator import Filter, Merge
from artisan.orchestration.engine.current_outputs import read_current_step_outputs
from artisan.orchestration.engine.retained_inputs import _InputSources
from artisan.orchestration.pipeline_manager import PipelineManager
from artisan.schemas import CSVArtifact, InputSpec, OutputSpec
from artisan.schemas.execution.curator_result import PassthroughResult
from artisan.schemas.orchestration.output_reference import OutputReference
from artisan.schemas.orchestration.step_lifecycle import StepDisposition, StepStatus
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.provenance.projection import AcceptedOccurrence, AcceptedProducer
from artisan.storage.core.retained_reader import AcceptedArtifact, RetainedReader
from artisan.storage.io.admission import read_admission_record
from artisan.storage.io.delta_files import DeltaSnapshot

_ANSWER: dict[str, Callable[[Mapping[str, list[str]]], Any]] = {}


class _Select(OperationDefinition):
    """Return whatever the test asks for, given the input IDs by role."""

    name = "input_selection_probe"

    class OutputRole(StrEnum):
        first = "first"
        second = "second"

    inputs: ClassVar[dict[str, InputSpec]] = {}
    outputs: ClassVar = {
        role: OutputSpec(artifact_type="csv", required=False)
        for role in ("first", "second")
    }
    runtime_defined_inputs: ClassVar[bool] = True
    hydrate_inputs: ClassVar[bool] = False
    independent_input_streams: ClassVar[bool] = True

    @selects_inputs
    def execute_curator(
        self, inputs: Any, step_number: int, artifact_store: Any
    ) -> Any:
        assert artifact_store is None
        return _ANSWER["now"](
            {role: frame["artifact_id"].to_list() for role, frame in inputs.items()}
        )


@pytest.fixture
def pipeline(tmp_path: Path) -> Iterator[PipelineManager]:
    with _open(tmp_path) as opened:
        yield opened


def _open(root: Path) -> PipelineManager:
    pipeline = PipelineManager.create(
        "input-selection",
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


def _members(
    pipeline: PipelineManager, reference: OutputReference
) -> tuple[AcceptedArtifact, ...]:
    outputs = read_current_step_outputs(
        pipeline_store(pipeline), reference.source.step_run_id
    )
    return next(group for group in outputs if group.role == reference.role).occurrences


def _values(pipeline: PipelineManager, reference: OutputReference) -> list[int]:
    return [coordinate(item.artifact) for item in _members(pipeline, reference)]


def _select(
    monkeypatch: pytest.MonkeyPatch,
    pipeline: PipelineManager,
    inputs: Mapping[str, Any],
    answer: Callable[[Mapping[str, list[str]]], Any],
) -> StepResult:
    monkeypatch.setitem(_ANSWER, "now", answer)
    return pipeline.run(_Select, inputs=dict(inputs), skip_cache=True)


def _slots(
    pipeline: PipelineManager, reference: OutputReference
) -> list[tuple[str, int]]:
    return [
        (item.reference.address.role, item.reference.address.index)
        for item in _members(pipeline, reference)
    ]


def _original(
    pipeline: PipelineManager, reference: AcceptedProducer
) -> AcceptedProducer:
    return _InputSources(RetainedReader(pipeline_store(pipeline))).canonical(reference)


def test_merge_keeps_order_and_repeats(pipeline: PipelineManager) -> None:
    low, high = _source(pipeline, 3, 1, 2), _source(pipeline, 9, 7)
    merged = pipeline.run(Merge, inputs=[high, low, high])
    assert merged.status == StepStatus.SUCCEEDED
    assert (merged.total_count, merged.succeeded_count) == (1, 1)
    assert _values(pipeline, merged.output("merged")) == [9, 7, 3, 1, 2, 9, 7]
    named = pipeline.run(Merge, inputs={"b": low, "a": high})
    assert _values(pipeline, named.output("merged")) == [3, 1, 2, 9, 7]


def test_merge_is_one_unit_that_refers_to_its_inputs(pipeline: PipelineManager) -> None:
    source = _source(pipeline, 1, 2)
    merged = pipeline.run(Merge, inputs=[source])
    committer = pipeline_store(pipeline)
    (item, _) = _members(pipeline, merged.output("merged"))
    assert isinstance(item.reference, AcceptedOccurrence)
    with committer._read_snapshot() as read:
        plan = read.plan_for_delivery(item.reference.delivery_id)
    record = read_admission_record(
        plan.admission, delta_root=committer.delta_root, fs=committer.fs
    )
    assert record.inputs_by_reference
    assert record.recipe.definition.kind == "curator"
    assert not record.tables
    assert plan.table("artifacts/csvs") is None
    assert plan.table("artifacts/index") is None


@pytest.mark.parametrize(
    ("returned", "expected"),
    [
        ([0], [("a", 0)]),
        ([0, 0], [("a", 0), ("a", 2)]),
        ([0, 1, 0, 0, 0], [("a", 0), ("a", 1), ("a", 2), ("b", 0), ("b", 0)]),
        ([1, 0, 1], [("a", 1), ("a", 0), ("a", 1)]),
    ],
    ids=["once", "twice", "more_than_supplied", "out_of_order"],
)
def test_repeated_ids_take_input_entries_in_order(
    pipeline: PipelineManager,
    monkeypatch: pytest.MonkeyPatch,
    returned: list[int],
    expected: list[tuple[str, int]],
) -> None:
    one, two = structure(1), structure(2)
    x, y = (_source(pipeline, coordinate(artifact)) for artifact in (one, two))
    inputs = {"a": [x, y, x], "b": x}
    ids = [_members(pipeline, item)[0].artifact.artifact_id for item in (x, y)]
    result = _select(
        monkeypatch,
        pipeline,
        inputs,
        lambda _: PassthroughResult(
            passthrough={"first": [str(ids[index]) for index in returned]}
        ),
    )
    assert _slots(pipeline, result.output("first")) == expected


def test_each_output_role_counts_uses_on_its_own(
    pipeline: PipelineManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = _source(pipeline, 1)
    result = _select(
        monkeypatch,
        pipeline,
        {"a": source, "b": source},
        lambda ids: PassthroughResult(
            passthrough={"second": ids["a"] * 2, "first": ids["b"]}
        ),
    )
    assert _slots(pipeline, result.output("first")) == [("a", 0)]
    assert _slots(pipeline, result.output("second")) == [("a", 0), ("b", 0)]


@pytest.mark.parametrize(
    ("answer", "message"),
    [
        (
            lambda _: PassthroughResult(passthrough={"first": ["f" * 32]}),
            "is not an input of this step",
        ),
        (
            lambda ids: PassthroughResult(passthrough={"third": ids["a"]}),
            r"undeclared output roles: \['third'\]",
        ),
        (
            lambda ids: PassthroughResult(
                passthrough={"first": ids["a"]}, metadata={"note": 1}
            ),
            "cannot return metadata or lineage",
        ),
        (lambda ids: list(ids["a"]), "must return a PassthroughResult, not list"),
        (lambda _: PassthroughResult(success=False, error="no match"), "no match"),
        (lambda _: 1 / 0, "division by zero"),
    ],
    ids=["unknown_id", "role", "metadata", "type", "reported", "raised"],
)
def test_a_failure_in_the_curator_is_a_failed_unit(
    pipeline: PipelineManager,
    monkeypatch: pytest.MonkeyPatch,
    answer: Callable[[Mapping[str, list[str]]], Any],
    message: str,
) -> None:
    result = _select(monkeypatch, pipeline, {"a": _source(pipeline, 1)}, answer)
    assert result.status == StepStatus.FAILED
    assert (result.total_count, result.failed_count) == (1, 1)
    assert re.search(message, result.error or "")


def test_an_empty_stream_adds_nothing(pipeline: PipelineManager) -> None:
    source = _source(pipeline, 1, 2)
    merged = pipeline.run(Merge, inputs={"none": [], "some": source})
    assert _values(pipeline, merged.output("merged")) == [1, 2]
    skipped = pipeline.run(Merge, inputs={"none": []})
    assert skipped.status == StepStatus.SKIPPED


def test_registered_ids_and_artifacts_are_accepted_without_a_producer(
    pipeline: PipelineManager,
) -> None:
    source = _source(pipeline, 4, 5)
    first, second = (item.artifact for item in _members(pipeline, source))
    merged = pipeline.run(Merge, inputs={"a": [second.artifact_id, first]})
    assert _values(pipeline, merged.output("merged")) == [5, 4]

    missing = pipeline.run(Merge, inputs={"a": [structure(77)]})
    assert missing.status == StepStatus.FAILED
    missing = pipeline.run(Merge, inputs={"a": ["f" * 32]})
    assert missing.status == StepStatus.FAILED
    assert "not in this store" in (missing.error or "")


def test_merge_passes_on_the_outputs_of_every_kind_of_step(
    pipeline: PipelineManager,
) -> None:
    source = _source(pipeline, 1, 2, 3)
    pipeline.run(
        Measure, inputs={"structure": source}, batch_strategy={"artifacts_per_unit": 6}
    )
    composite = pipeline.run(PredictMeasure, inputs={"structure": [structure(8)]})

    def keep(reference: OutputReference, operator: str, value: int) -> OutputReference:
        criterion = {
            "metric": "score",
            "step_number": 1,
            "operator": operator,
            "value": value,
        }
        result = pipeline.run(
            Filter,
            inputs={"passthrough": reference},
            params={"criteria": [criterion]},
        )
        assert result.status == StepStatus.SUCCEEDED, result.error
        return result.output("passthrough")

    kept = keep(source, "eq", 2)
    merged = pipeline.run(
        Merge, inputs=[composite.output("structure"), kept, source]
    ).output("merged")
    predicted = _values(pipeline, composite.output("structure"))
    assert _values(pipeline, merged) == [*predicted, 2, 1, 2, 3]
    again = pipeline.run(Merge, inputs=[merged, merged]).output("merged")
    assert _values(pipeline, again) == [*predicted, 2, 1, 2, 3] * 2
    assert _values(pipeline, keep(again, "eq", 3)) == [3]


def test_lineage_leads_through_a_merge_to_the_producer(
    pipeline: PipelineManager,
) -> None:
    source = _source(pipeline, 1, 2)
    inner = pipeline.run(Merge, inputs=[source]).output("merged")
    outer = pipeline.run(Merge, inputs=[inner, source]).output("merged")
    producers = [item.reference for item in _members(pipeline, source)]
    passed = [item.reference for item in _members(pipeline, outer)]
    assert len(set(passed)) == 4
    assert [_original(pipeline, reference) for reference in passed] == producers * 2


def test_merge_of_unchanged_content_is_reused_across_runs(tmp_path: Path) -> None:
    orders = []
    for expected in (StepDisposition.EXECUTED, StepDisposition.CACHE_HIT):
        with _open(tmp_path) as pipeline:
            low, high = _source(pipeline, 1, 2), _source(pipeline, 3)
            merged = pipeline.run(Merge, inputs=[high, low, high])
            assert merged.disposition == expected
            orders.append(_values(pipeline, merged.output("merged")))
            swapped = pipeline.run(Merge, inputs=[low, high, high], skip_cache=False)
            assert _values(pipeline, swapped.output("merged")) == [1, 2, 3, 3]
    assert orders == [[3, 1, 2, 3]] * 2


def test_merge_reads_no_content(
    pipeline: PipelineManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = _source(pipeline, 1, 2)
    kept = pipeline.run(Filter, inputs={"passthrough": source}).output("passthrough")
    earlier = pipeline.run(Merge, inputs=[source]).output("merged")
    ids = [item.artifact.artifact_id for item in _members(pipeline, source)]
    read_rows = DeltaSnapshot.iter_located

    def refuse_content(
        self: DeltaSnapshot, columns: list[str] | None = None, **options: Any
    ) -> Any:
        stored = {field.name for field in self.delta.schema().fields}
        assert "content" not in (stored if columns is None else columns)
        return read_rows(self, columns, **options)

    def refuse(*_args: Any, **_options: Any) -> None:
        msg = "Merge loaded an artifact"
        raise AssertionError(msg)

    with monkeypatch.context() as patched:
        patched.setattr(DeltaSnapshot, "iter_located", refuse_content)
        patched.setattr(CSVArtifact, "from_row", refuse)
        merged = pipeline.run(
            Merge, inputs={"a": source, "b": kept, "c": earlier, "d": ids}
        )
        assert merged.status == StepStatus.SUCCEEDED, merged.error
    assert sorted(_values(pipeline, merged.output("merged"))) == [1] * 4 + [2] * 4


class _Secretive(_Select):
    name = "input_selection_secretive"

    class Params(BaseModel):
        api_key: str = Field(default="", description="A synthetic credential.")

    params: Params = Params()


def test_a_credential_parameter_is_refused_as_for_creators(
    pipeline: PipelineManager,
) -> None:
    source = _source(pipeline, 1)
    with pytest.raises(ValueError, match="Parameter `api_key` of .* has a name"):
        pipeline.run(
            _Secretive, inputs={"a": source}, params={"api_key": "synthetic-value"}
        )
    assert len(pipeline) == 1


def test_only_a_pipeline_step_compiles_a_curator() -> None:
    with pytest.raises(ValueError, match="Curators cannot run inside compositions"):
        compile_definition(Merge)
    with pytest.raises(ValueError, match="'filter' reads the store"):
        compile_definition(Filter, allow_curator=True)
    recipe = compile_definition(Merge, allow_curator=True).recipe
    assert recipe.definition.kind == "curator"
    assert recipe.runtime_defined_inputs


def test_an_overridden_method_loses_the_declaration(pipeline: PipelineManager) -> None:
    class Overridden(Merge):
        name = "input_selection_overridden"

        def execute_curator(self, inputs: Any, *args: Any, **options: Any) -> Any:
            return super().execute_curator(inputs, *args, **options)

    source = _source(pipeline, 1)
    result = pipeline.run(Overridden, inputs=[source])
    assert result.status == StepStatus.SUCCEEDED
    assert isinstance(pipeline.runner, NativePipelineRunner)
    assert pipeline.runner.curator_launches == 1
