"""A curator runs as one unit on the records of a creator."""

from __future__ import annotations

import json
import math
import re
import sys
from collections.abc import Callable, Iterator, Mapping
from enum import StrEnum
from functools import partial
from pathlib import Path
from typing import Any, ClassVar

import polars as pl
import pytest
from fixtures import retained_execution
from fixtures.commands import IdentityCommandEnvironment
from fixtures.composition_operations import (
    Measure,
    PredictMeasure,
    Transform,
    coordinate,
    structure,
)
from fixtures.pipeline_store import pipeline_store
from fixtures.reference_ops import AssociationConsumer, ReferenceConsumer
from fixtures.retained_pipeline import NativePipelineRunner
from pydantic import BaseModel, Field

from artisan.composites.base.compiler import compile_definition
from artisan.execution.executor import Executor
from artisan.execution.recording.delivery_diagnostics import DeliveryRecorder
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.operations.curator import Filter, Merge
from artisan.orchestration.engine.current_outputs import read_current_step_outputs
from artisan.orchestration.engine.retained_inputs import _InputSources
from artisan.orchestration.pipeline_manager import PipelineManager
from artisan.schemas import (
    ArtifactEmission,
    ArtifactStreamResult,
    CSVArtifact,
    ExecutionConfigArtifact,
    InputSpec,
    MetricArtifact,
    OutputSpec,
)
from artisan.schemas.execution.artifact_result import ArtifactResult
from artisan.schemas.execution.curator_result import PassthroughResult
from artisan.schemas.orchestration.output_reference import OutputReference
from artisan.schemas.orchestration.step_lifecycle import StepDisposition, StepStatus
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.provenance.projection import AcceptedOccurrence
from artisan.storage.core.artifact_store import ArtifactStore
from artisan.storage.core.retained_reader import AcceptedArtifact, RetainedReader
from artisan.storage.io import delta_files
from artisan.storage.io.admission import read_admission_record
from artisan.storage.io.delta_files import DeltaSnapshot
from artisan.utils.external_tools import run_command

_TABLES = ("index", "csvs")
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

    def execute_curator(
        self, inputs: Any, step_number: int, artifact_store: Any
    ) -> Any:
        return _ANSWER["now"](
            {role: frame["artifact_id"].to_list() for role, frame in inputs.items()}
        )


class _Stream(OperationDefinition):
    """Stream whatever the test asks for, given the input IDs by role."""

    name = "stream_probe"

    class InputRole(StrEnum):
        a = "a"
        b = "b"

    class OutputRole(StrEnum):
        csv = "csv"
        extra = "extra"

    inputs: ClassVar = {
        "a": InputSpec(artifact_type="any"),
        "b": InputSpec(artifact_type="any", required=False),
    }
    outputs: ClassVar = {
        "csv": OutputSpec(artifact_type="csv", derives_from={"inputs": ["a"]}),
        "extra": OutputSpec(
            artifact_type="any", required=False, derives_from={"inputs": ["a"]}
        ),
    }
    hydrate_inputs: ClassVar[bool] = False
    independent_input_streams: ClassVar[bool] = True

    def execute_curator(
        self, inputs: Any, step_number: int, artifact_store: Any
    ) -> ArtifactStreamResult:
        ids = {role: frame["artifact_id"].to_list() for role, frame in inputs.items()}
        answer = _ANSWER["now"](ids)
        if isinstance(answer, ArtifactStreamResult):
            return answer
        return ArtifactStreamResult(items=answer)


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


def _stream(
    monkeypatch: pytest.MonkeyPatch,
    pipeline: PipelineManager,
    inputs: Mapping[str, Any],
    answer: Callable[[Mapping[str, list[str]]], Any],
) -> StepResult:
    monkeypatch.setitem(_ANSWER, "now", answer)
    return pipeline.run(_Stream, inputs=dict(inputs))


def _draft(role: str, value: int, *parents: str) -> ArtifactEmission:
    draft = CSVArtifact.draft(f"coordinate\n{value}\n".encode(), "structure.csv")
    return ArtifactEmission(
        role=role, artifact=draft, sources={"a": list(parents)} if parents else {}
    )


def _seals(pipeline: PipelineManager) -> set[Path]:
    return set(Path(pipeline.config.staging_root).rglob("retained-result.json"))


def _slots(
    pipeline: PipelineManager, reference: OutputReference
) -> list[tuple[str, int]]:
    return [
        (item.reference.address.role, item.reference.address.index)
        for item in _members(pipeline, reference)
    ]


def _original(
    pipeline: PipelineManager, reference: AcceptedOccurrence
) -> AcceptedOccurrence:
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
        unit = read.accepted_unit(item.reference)
        committed = read.verified_plan(unit.receipt)
    record = read_admission_record(
        unit.admission, delta_root=committer.delta_root, fs=committer.fs
    )
    assert record.inputs_by_reference
    assert record.recipe.definition.kind == "curator"
    assert not record.tables
    assert committed.table("artifacts/csvs") is None
    assert committed.table("artifacts/index") is None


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
                passthrough={"first": ids["a"]}, metadata={"timings": {}}
            ),
            "reserved framework keys",
        ),
        (lambda ids: list(ids["a"]), "or an ArtifactStreamResult, not list"),
        (
            lambda _: PassthroughResult(success=False, error="no match"),
            r"^Call <root> \[execute\]: no match$",
        ),
        (
            lambda _: ArtifactResult(success=False, error="no match"),
            r"^Call <root> \[execute\]: no match$",
        ),
        (lambda _: 1 / 0, "division by zero"),
    ],
    ids=[
        "unknown_id",
        "role",
        "reserved",
        "type",
        "reported_selection",
        "reported_drafts",
        "raised",
    ],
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


@pytest.mark.parametrize("fails", [False, True])
def test_the_commands_and_phases_of_a_curator_are_recorded(
    pipeline: PipelineManager, monkeypatch: pytest.MonkeyPatch, fails: bool
) -> None:
    source = _source(pipeline, 1)
    recorder = DeliveryRecorder(sensitive_values=())
    monkeypatch.setattr(
        retained_execution, "Executor", partial(Executor, diagnostics=recorder)
    )

    def answer(ids: Mapping[str, list[str]]) -> PassthroughResult:
        run_command(IdentityCommandEnvironment(), [sys.executable, "-c", "pass"])
        if fails:
            msg = "the curator failed"
            raise ValueError(msg)
        return PassthroughResult(passthrough={"first": ids["a"]})

    _select(monkeypatch, pipeline, {"a": source}, answer)
    (invocation,) = recorder.invocations
    assert invocation.succeeded is not fails
    assert set(invocation.timings) == ({"setup"} if fails else {"setup", "execute"})
    (command,) = invocation.command_recording.commands
    assert command.outcome == "succeeded"


def test_metadata_keeps_numbers_that_are_infinite_or_missing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    metadata = {"mean": math.nan, "steps": [{"max": math.inf, "min": -math.inf}]}
    monkeypatch.setitem(
        _ANSWER,
        "now",
        lambda ids: PassthroughResult(
            passthrough={"first": ids["a"]}, metadata=metadata
        ),
    )
    for expected in (StepDisposition.EXECUTED, StepDisposition.CACHE_HIT):
        with _open(tmp_path) as pipeline:
            result = pipeline.run(_Select, inputs={"a": _source(pipeline, 1)})
            assert result.status == StepStatus.SUCCEEDED, result.error
            assert result.disposition == expected
            run_id = pipeline.config.pipeline_run_id
        with PipelineManager.resume(
            str(tmp_path / "store"), str(tmp_path / "staging"), pipeline_run_id=run_id
        ) as resumed:
            for kept in (result, resumed[1]):
                assert math.isnan(kept.metadata["mean"])
                assert kept.metadata["steps"] == metadata["steps"]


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
    assert _values(pipeline, keep(again, "eq", 3)) == [3, 3]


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


def test_merge_content_is_read_only_by_the_controller_in_batches(
    pipeline: PipelineManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = _source(pipeline, 1, 2)
    kept = pipeline.run(Filter, inputs={"passthrough": source}).output("passthrough")
    earlier = pipeline.run(Merge, inputs=[source]).output("merged")
    ids = [item.artifact.artifact_id for item in _members(pipeline, source)]
    read_rows, run_worker = DeltaSnapshot.iter_located, NativePipelineRunner._invoke
    events: list[str | int] = []

    def watch_worker(*args: Any, **options: Any) -> Any:
        result = run_worker(*args, **options)
        events.append("worker finished")
        return result

    def watch_content(
        self: DeltaSnapshot, columns: list[str] | None = None, **options: Any
    ) -> Any:
        stored = {field.name for field in self.delta.schema().fields}
        for located in read_rows(self, columns, **options):
            if "content" in (stored if columns is None else columns):
                events.append(located[2].height)
            yield located

    def refuse(*_args: Any, **_options: Any) -> None:
        msg = "Merge loaded an artifact"
        raise AssertionError(msg)

    with monkeypatch.context() as patched:
        patched.setattr(NativePipelineRunner, "_invoke", watch_worker)
        patched.setattr(DeltaSnapshot, "iter_located", watch_content)
        patched.setattr(delta_files, "BATCH_BYTES", 1)
        patched.setattr(CSVArtifact, "from_row", refuse)
        merged = pipeline.run(
            Merge, inputs={"a": source, "b": kept, "c": earlier, "d": ids}
        )
        assert merged.status == StepStatus.SUCCEEDED, merged.error
    assert events == ["worker finished", 1, 1]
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
    recipe = compile_definition(Merge, allow_curator=True).recipe
    assert recipe.definition.kind == "curator"
    assert recipe.runtime_defined_inputs


def test_a_stream_makes_new_artifacts_from_inputs_it_did_not_read(
    pipeline: PipelineManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = _source(pipeline, 1, 2)

    def answer(ids: Mapping[str, list[str]]) -> Iterator[ArtifactEmission]:
        first, second = ids["a"]
        yield _draft("csv", 30, second)
        yield _draft("extra", 10, first, second)
        yield _draft("csv", 20, first)
        yield _draft("csv", 30, first)

    result = _stream(monkeypatch, pipeline, {"a": source}, answer)
    assert result.status == StepStatus.SUCCEEDED, result.error
    assert (result.total_count, result.succeeded_count) == (1, 1)
    outputs = _members(pipeline, result.output("csv"))
    assert [coordinate(item.artifact) for item in outputs] == [30, 20, 30]
    assert _values(pipeline, result.output("extra")) == [10]
    assert {item.artifact.origin_step_number for item in outputs} == {1}
    sources = _InputSources(RetainedReader(pipeline_store(pipeline)))
    first, second = (item.reference for item in _members(pipeline, source))
    assert [
        [sources.canonical(parent) for parent in sources.parents(item.reference)]
        for item in (*outputs, *_members(pipeline, result.output("extra")))
    ] == [[second], [first], [first], [first, second]]


def test_reading_a_result_leaves_inputs_that_it_does_not_return(
    pipeline: PipelineManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = _source(pipeline, 1, 2, 3)

    result = _select(
        monkeypatch,
        pipeline,
        {"a": source},
        lambda ids: PassthroughResult(passthrough={"first": ids["a"][:1]}),
    )
    assert result.status == StepStatus.SUCCEEDED, result.error
    inputs = {
        item.artifact.artifact_id: coordinate(item.artifact)
        for item in _members(pipeline, source)
    }
    (output,) = _members(pipeline, result.output("first"))
    assert isinstance(output.reference, AcceptedOccurrence)
    committer = pipeline_store(pipeline)
    with committer._read_snapshot() as read:
        receipt = read.accepted_unit(output.reference).receipt
    hydrated: list[int] = []
    from_store = ArtifactStore.get_artifacts_by_type

    def record(self: ArtifactStore, ids: list[str], kind: str) -> Any:
        hydrated.extend(inputs[artifact_id] for artifact_id in ids)
        return from_store(self, ids, kind)

    monkeypatch.setattr(ArtifactStore, "get_artifacts_by_type", record)
    accepted = RetainedReader(committer).read(receipt)
    assert [coordinate(item.artifact) for item in accepted.output("first")] == [1]
    assert hydrated == [1]
    supplied = accepted.projection.boundary_addresses()
    assert sorted(coordinate(accepted.artifacts[item]) for item in supplied) == [
        1,
        2,
        3,
    ]
    assert sorted(hydrated) == [1, 2, 3]


def test_a_repeated_parent_id_names_its_first_input_entry(
    pipeline: PipelineManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    one, two = _source(pipeline, 1), _source(pipeline, 2)
    result = _stream(
        monkeypatch,
        pipeline,
        {"a": [two, one, one, two]},
        lambda ids: iter([_draft("csv", 3, ids["a"][2])]),
    )
    ((made),) = _members(pipeline, result.output("csv"))
    assert isinstance(made.reference, AcceptedOccurrence)
    parents = _InputSources(RetainedReader(pipeline_store(pipeline))).parents(
        made.reference
    )
    assert [(item.address.role, item.address.index) for item in parents] == [("a", 1)]


@pytest.mark.parametrize(
    ("problem", "message"),
    [
        (lambda _: 1 / 0, "division by zero"),
        (lambda ids: _draft("other", 2, ids["a"][0]), "Unexpected output roles"),
        (
            lambda ids: ArtifactEmission(
                role="csv",
                artifact=ExecutionConfigArtifact.draft({}, "config.json"),
                sources={"a": ids["a"]},
            ),
            "type mismatch",
        ),
        (lambda _: _draft("csv", 2, "f" * 32), "non-existent input"),
        (lambda _: _draft("csv", 2), "missing lineage"),
        (
            lambda ids: ArtifactEmission(
                role="csv", artifact=structure(2), sources={"a": ids["a"]}
            ),
            "must emit draft artifacts",
        ),
        (lambda _: structure(2), "must yield ArtifactEmission values"),
    ],
    ids=["raised", "role", "type", "parent", "root", "finalized", "value"],
)
def test_a_stream_that_fails_half_way_leaves_nothing_visible(
    pipeline: PipelineManager,
    monkeypatch: pytest.MonkeyPatch,
    problem: Callable[[Mapping[str, list[str]]], Any],
    message: str,
) -> None:
    source = _source(pipeline, 1)
    closed = []

    def answer(ids: Mapping[str, list[str]]) -> Iterator[ArtifactEmission]:
        try:
            yield _draft("csv", 50, ids["a"][0])
            yield problem(ids)
        finally:
            closed.append(True)

    before = _seals(pipeline)
    result = _stream(monkeypatch, pipeline, {"a": source}, answer)
    assert result.status == StepStatus.FAILED
    assert (result.total_count, result.failed_count) == (1, 1)
    assert message in (result.error or "")
    assert closed == [True]
    stored = pl.read_delta(f"{pipeline.config.delta_root}/artifacts/index")
    assert stored["artifact_id"].to_list() == [structure(1).artifact_id]
    assert _seals(pipeline) == before


def test_a_stream_must_fill_its_required_roles(
    pipeline: PipelineManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    result = _stream(
        monkeypatch,
        pipeline,
        {"a": _source(pipeline, 1)},
        lambda ids: iter([_draft("extra", 2, ids["a"][0])]),
    )
    assert result.status == StepStatus.FAILED
    assert "Missing required output role: csv" in (result.error or "")


@pytest.mark.parametrize("streamed", [False, True], ids=["selection", "stream"])
def test_metadata_is_stored_with_the_unit_and_returned_again(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, streamed: bool
) -> None:
    note = {"limits": [1, None], "source": {"name": "import"}, "at": Path("x")}
    expected = {**note, "at": "x"}

    def answer(ids: Mapping[str, list[str]]) -> Any:
        metadata = dict(note)
        if not streamed:
            return PassthroughResult(passthrough={"first": ids["a"]}, metadata=metadata)

        def items() -> Iterator[ArtifactEmission]:
            metadata["limits"] = "changed too late"
            yield _draft("csv", 2, ids["a"][0])

        return ArtifactStreamResult(items=items(), metadata=metadata)

    def noted(result: StepResult) -> dict[str, Any]:
        assert result.status == StepStatus.SUCCEEDED, result.error
        return {key: result.metadata.get(key) for key in expected}

    monkeypatch.setitem(_ANSWER, "now", answer)
    operation = _Stream if streamed else _Select
    dispositions = []
    for extra_steps in (0, 0, 1):
        with _open(tmp_path) as pipeline:
            for _ in range(extra_steps):
                _source(pipeline, 8)
            result = pipeline.run(operation, inputs={"a": _source(pipeline, 1)})
            assert noted(result) == expected
            dispositions.append(result.disposition)
            run_id = pipeline.config.pipeline_run_id
        reopened = PipelineManager.resume(
            str(tmp_path / "store"),
            str(tmp_path / "staging"),
            pipeline_run_id=run_id,
            working_root=str(tmp_path / "work"),
        )
        with reopened:
            assert noted(reopened[result.step_number]) == expected
    assert dispositions == [
        StepDisposition.EXECUTED,
        StepDisposition.CACHE_HIT,
        StepDisposition.CACHE_HIT,
    ]


def test_metadata_does_not_hold_the_credentials_of_the_worker(
    pipeline: PipelineManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("PROBE_API_KEY", "not-for-the-store")
    result = _select(
        monkeypatch,
        pipeline,
        {"a": _source(pipeline, 1)},
        lambda ids: PassthroughResult(
            passthrough={"first": ids["a"]}, metadata={"url": "x?k=not-for-the-store"}
        ),
    )
    assert result.metadata["url"] == "x?k=<redacted>"
    stored = Path(pipeline.config.delta_root).rglob("*")
    assert not any(
        b"not-for-the-store" in item.read_bytes() for item in stored if item.is_file()
    )


def test_a_streamed_config_refers_to_inputs_and_siblings(
    pipeline: PipelineManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = _source(pipeline, 1, 2)

    def answer(ids: Mapping[str, list[str]]) -> Iterator[ArtifactEmission]:
        referents = [ids["a"][1], structure(9).artifact_id]
        yield ArtifactEmission(
            role="extra",
            artifact=ExecutionConfigArtifact.draft(
                {str(at): {"$artifact": item} for at, item in enumerate(referents)},
                "config.json",
            ),
            sources={"a": ids["a"][:1]},
        )
        yield _draft("csv", 9, ids["a"][0])

    result = _stream(monkeypatch, pipeline, {"a": source}, answer)
    assert result.status == StepStatus.SUCCEEDED, result.error
    (config,) = _members(pipeline, result.output("extra"))
    sources = _InputSources(RetainedReader(pipeline_store(pipeline)))
    referents, parents = sources.references(config.reference)
    original = [item.reference for item in _members(pipeline, source)]
    made = [item.reference for item in _members(pipeline, result.output("csv"))]
    assert {sources.canonical_key(item) for item in referents} == {original[1], *made}
    assert [sources.canonical_key(item) for item in parents] == [original[0]]
    read = pipeline.run(ReferenceConsumer, inputs={"config": result.output("extra")})
    assert read.status == StepStatus.SUCCEEDED, read.error


def test_a_streamed_config_without_its_referent_fails(
    pipeline: PipelineManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = ExecutionConfigArtifact.draft(
        {"input": {"$artifact": "f" * 32}}, "config.json"
    )
    result = _stream(
        monkeypatch,
        pipeline,
        {"a": _source(pipeline, 1)},
        lambda ids: iter(
            [
                _draft("csv", 2, ids["a"][0]),
                ArtifactEmission(
                    role="extra", artifact=config, sources={"a": ids["a"]}
                ),
            ]
        ),
    )
    assert result.status == StepStatus.FAILED
    assert "referent is missing or ambiguous" in (result.error or "")


def test_a_draft_equal_to_an_input_keeps_the_stored_artifact(
    pipeline: PipelineManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = _source(pipeline, 1)
    tables = [f"{pipeline.config.delta_root}/artifacts/{name}" for name in _TABLES]
    before = [pl.read_delta(path) for path in tables]
    result = _stream(
        monkeypatch,
        pipeline,
        {"a": source},
        lambda ids: iter([_draft("csv", 1, ids["a"][0])]),
    )
    assert result.status == StepStatus.SUCCEEDED, result.error
    (item,) = _members(pipeline, result.output("csv"))
    assert item.artifact.artifact_id == structure(1).artifact_id
    for path, rows in zip(tables, before, strict=True):
        assert pl.read_delta(path).equals(rows)


def test_streamed_artifacts_reach_every_kind_of_consumer(
    pipeline: PipelineManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = _source(pipeline, 1, 2)
    made = _stream(
        monkeypatch,
        pipeline,
        {"a": source},
        lambda ids: (_draft("csv", at + 5, item) for at, item in enumerate(ids["a"])),
    ).output("csv")
    pipeline.run(
        Measure, inputs={"structure": made}, batch_strategy={"artifacts_per_unit": 6}
    )
    merged = pipeline.run(Merge, inputs=[made, source]).output("merged")
    assert _values(pipeline, merged) == [5, 6, 1, 2]
    criterion = {"metric": "score", "step_number": 2, "operator": "eq", "value": 6}
    kept = pipeline.run(
        Filter, inputs={"passthrough": made}, params={"criteria": [criterion]}
    )
    assert _values(pipeline, kept.output("passthrough")) == [6]


def test_streamed_metrics_are_associated_with_their_parents(
    pipeline: PipelineManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = _source(pipeline, 1, 2)

    def answer(ids: Mapping[str, list[str]]) -> Iterator[ArtifactEmission]:
        yield _draft("csv", 5, ids["a"][0])
        yield ArtifactEmission(
            role="extra",
            artifact=MetricArtifact.draft({"score": 5}, "metric.json"),
            sources={"a": ids["a"][1:]},
        )

    made = _stream(monkeypatch, pipeline, {"a": source}, answer)
    (metric,) = _members(pipeline, made.output("extra"))
    found = pipeline.run(
        AssociationConsumer,
        inputs={"dataset": source},
        batch_strategy={"artifacts_per_unit": 1, "units_per_worker": 2},
    )
    assert found.status == StepStatus.SUCCEEDED, found.error
    assert [
        json.loads(item.artifact.to_row()["content"])["ids"]
        for item in _members(pipeline, found.output("metrics"))
    ] == [[], [metric.artifact.artifact_id]]


def test_a_stream_is_reused_across_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls = []

    def answer(ids: Mapping[str, list[str]]) -> Iterator[ArtifactEmission]:
        calls.append(ids)
        yield _draft("csv", 7, ids["a"][0])

    for expected in (StepDisposition.EXECUTED, StepDisposition.CACHE_HIT):
        with _open(tmp_path) as pipeline:
            result = _stream(monkeypatch, pipeline, {"a": _source(pipeline, 1)}, answer)
            assert result.disposition == expected
            assert _values(pipeline, result.output("csv")) == [7]
    assert len(calls) == 1
