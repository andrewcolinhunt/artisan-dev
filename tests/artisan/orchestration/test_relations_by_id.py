"""A creator finds the relations of artifacts that a merge took by ID."""

from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path

import pytest
from deltalake import DeltaTable
from fixtures.pipeline_store import pipeline_store
from fixtures.reference_ops import (
    AssociationConsumer,
    ReferenceConsumer,
    ReferenceProducer,
)
from fixtures.retained_pipeline import NativePipelineRunner

from artisan.operations.curator import Merge
from artisan.operations.examples import DataGenerator, MetricCalculator
from artisan.orchestration.engine.current_outputs import read_current_step_outputs
from artisan.orchestration.pipeline_manager import PipelineManager
from artisan.schemas import Artifact, ExecutionConfigArtifact, MetricArtifact
from artisan.schemas.orchestration.output_reference import OutputReference
from artisan.schemas.orchestration.step_lifecycle import StepDisposition, StepStatus
from artisan.schemas.provenance.projection import AcceptedOccurrence
from artisan.storage.core.retained_reader import AcceptedArtifact
from artisan.storage.io.curator_projection import StoredRelations

# The test runner gives each worker a thread, and they cannot run side by side.
_ONE_WORKER = {"artifacts_per_unit": 1, "units_per_worker": 2}


@pytest.fixture
def pipeline(tmp_path: Path) -> Iterator[PipelineManager]:
    with _open(tmp_path) as opened:
        yield opened


def _open(root: Path) -> PipelineManager:
    pipeline = PipelineManager.create(
        "relations",
        str(root / "store"),
        str(root / "staging"),
        working_root=str(root / "work"),
    )
    pipeline.runner = NativePipelineRunner(pipeline_store(pipeline))
    return pipeline


def _members(
    pipeline: PipelineManager, reference: OutputReference
) -> tuple[AcceptedArtifact, ...]:
    outputs = read_current_step_outputs(
        pipeline_store(pipeline), reference.source.step_run_id
    )
    return next(group for group in outputs if group.role == reference.role).occurrences


def _content(pipeline: PipelineManager, reference: OutputReference) -> list[Artifact]:
    return [item.artifact for item in _members(pipeline, reference)]


def _referents(
    pipeline: PipelineManager, reference: OutputReference
) -> list[list[str]]:
    """Return the artifact IDs that each unit captured for its input config."""
    referents = []
    with pipeline_store(pipeline)._read_snapshot() as read:
        for item in _members(pipeline, reference):
            assert isinstance(item.reference, AcceptedOccurrence)
            plan = read.plan_for_delivery(item.reference.delivery_id)
            projection = read.projection(plan.receipt)
            ids = {value.address: value.artifact_id for value in projection.occurrences}
            (config,) = projection.input_roles()["config"]
            captured = projection.frozen_context.reference_capture(config)
            referents.append([ids[member] for member in captured.members])
    return referents


def _merge(
    pipeline: PipelineManager, source: OutputReference, given: str, merges: int
) -> OutputReference:
    selected: OutputReference | list[str | None] = source
    if given == "id":
        selected = [item.artifact_id for item in _content(pipeline, source)]
    for _ in range(merges):
        step = pipeline.run(Merge, inputs={"selected": selected})
        assert step.status == StepStatus.SUCCEEDED, step.error
        selected = step.output("merged")
    assert isinstance(selected, OutputReference)
    return selected


def _values(pipeline: PipelineManager, reference: OutputReference) -> list[object]:
    values = []
    for item in _content(pipeline, reference):
        assert isinstance(item, MetricArtifact)
        assert item.content is not None
        values.append(json.loads(item.content))
    return values


@pytest.mark.parametrize("merges", [1, 2])
@pytest.mark.parametrize("given", ["id", "output"])
@pytest.mark.parametrize("role", ["config", "outer"])
def test_references_resolve_through_merges(
    pipeline: PipelineManager, role: str, given: str, merges: int
) -> None:
    made = pipeline.run(DataGenerator, params={"count": 2, "seed": 3})
    datasets = made.output("datasets")
    configs = pipeline.run(
        ReferenceProducer, inputs={"dataset": datasets}, batch_strategy=_ONE_WORKER
    )
    referents = datasets if role == "config" else configs.output("config")

    step = pipeline.run(
        ReferenceConsumer,
        inputs={"config": _merge(pipeline, configs.output(role), given, merges)},
        batch_strategy=_ONE_WORKER,
    )

    assert step.status == StepStatus.SUCCEEDED, step.error
    assert _referents(pipeline, step.output("metrics")) == [
        [item.artifact_id] for item in _content(pipeline, referents)
    ]


@pytest.mark.parametrize("merges", [1, 2])
@pytest.mark.parametrize("given", ["id", "output"])
def test_associated_artifacts_are_found_through_merges(
    pipeline: PipelineManager, given: str, merges: int
) -> None:
    made = pipeline.run(DataGenerator, params={"count": 2, "seed": 3})
    datasets = made.output("datasets")
    scored = pipeline.run(
        MetricCalculator, inputs={"dataset": datasets}, batch_strategy=_ONE_WORKER
    )
    expected = [
        {"ids": [metric.artifact_id]}
        for metric in _content(pipeline, scored.output("metrics"))
    ]
    selected = _merge(pipeline, datasets, given, merges)

    step = pipeline.run(
        AssociationConsumer,
        inputs={"dataset": selected},
        batch_strategy=_ONE_WORKER,
    )

    assert step.status == StepStatus.SUCCEEDED, step.error
    assert _values(pipeline, step.output("metrics")) == expected


def test_a_step_with_references_by_id_is_reused_in_the_next_run(tmp_path: Path) -> None:
    dispositions = []
    for _ in range(2):
        with _open(tmp_path) as pipeline:
            made = pipeline.run(DataGenerator, params={"count": 1, "seed": 3})
            configs = pipeline.run(
                ReferenceProducer, inputs={"dataset": made.output("datasets")}
            )
            merged = _merge(pipeline, configs.output("config"), "id", 1)
            step = pipeline.run(ReferenceConsumer, inputs={"config": merged})
            assert step.status == StepStatus.SUCCEEDED, step.error
            dispositions.append(step.disposition)
    assert dispositions == [StepDisposition.EXECUTED, StepDisposition.CACHE_HIT]


def test_a_lost_referent_fails_the_consumer(pipeline: PipelineManager) -> None:
    made = pipeline.run(DataGenerator, params={"count": 1, "seed": 3})
    configs = pipeline.run(
        ReferenceProducer, inputs={"dataset": made.output("datasets")}
    )
    merged = _merge(pipeline, configs.output("config"), "id", 1)
    DeltaTable(f"{pipeline.config.delta_root}/artifacts/csvs").delete()

    step = pipeline.run(ReferenceConsumer, inputs={"config": merged})

    assert step.status == StepStatus.FAILED
    assert "Artifacts are not in this store" in (step.error or "")


def test_a_referent_that_no_result_recorded_is_refused(
    pipeline: PipelineManager,
) -> None:
    pipeline.run(DataGenerator, params={"count": 1, "seed": 3})
    config = ExecutionConfigArtifact.draft(
        {"input": {"$artifact": "f" * 32}}, "config.json", 0
    ).finalize()
    assert config.artifact_id is not None

    relations = StoredRelations(pipeline_store(pipeline))

    with pytest.raises(ValueError, match="referent is missing or ambiguous"):
        relations.references(config.artifact_id, [config])
