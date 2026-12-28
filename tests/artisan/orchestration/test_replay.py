"""Replay of a curator step checks its request, then runs the unit again."""

from __future__ import annotations

import importlib
import json
from collections.abc import Mapping
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import ClassVar

import polars as pl
import pytest
from fixtures.pipeline_store import pipeline_store
from fixtures.retained_pipeline import NativePipelineRunner

from artisan.errors import ArtisanError
from artisan.execution.recording.commands import CommandRecorder
from artisan.operations.base import OperationDefinition
from artisan.operations.examples import DataGenerator, MetricCalculator
from artisan.orchestration import PipelineManager, StepStatus
from artisan.orchestration.engine.current_outputs import read_current_step_outputs
from artisan.schemas import ArtifactResult, InputSpec, MetricArtifact, OutputSpec
from artisan.schemas.specs.input_models import CuratorInput
from artisan.storage import ArtifactStore
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.step_result_plan import read_step_result_plan

replay = importlib.import_module("artisan.orchestration.replay")


class CountMetrics(OperationDefinition):
    """Count the metrics given with the input and those the store has for it."""

    name = "count_metrics"

    class InputRole(StrEnum):
        source = "source"

    class OutputRole(StrEnum):
        counts = "counts"

    inputs: ClassVar = {
        "source": InputSpec(artifact_type="csv", with_associated=("metric",))
    }
    outputs: ClassVar = {
        "counts": OutputSpec(
            artifact_type="metric", derives_from={"inputs": ["source"]}
        )
    }
    hydrate_inputs: ClassVar[bool] = False

    def execute_curator(
        self,
        inputs: Mapping[str, pl.DataFrame],
        step_number: int,
        artifact_store: ArtifactStore,
    ) -> ArtifactResult:
        assert isinstance(inputs, CuratorInput)
        source = inputs["source"]["artifact_id"][0]
        stored = artifact_store.get_associated({source}, "metric")
        counts = {
            "given": len(inputs.associated_artifacts(source, "metric")),
            "stored": len(stored.get(source, [])),
        }
        result = ArtifactResult()
        result.add_artifact(
            "counts",
            MetricArtifact.draft(counts, "counts.json", step_number),
            sources={"source": [source]},
        )
        return result


@dataclass
class Case:
    committer: RetainedCommitter
    pipeline_run_id: str
    step_run_id: str
    execution_id: str


@pytest.fixture
def case(tmp_path: Path) -> Case:
    with PipelineManager.create(
        "replay-preflight",
        str(tmp_path / "replay-store"),
        str(tmp_path / "source-staging"),
        working_root=str(tmp_path / "source-work"),
    ) as manager:
        committer = pipeline_store(manager)
        runner = NativePipelineRunner(committer)
        data = manager.run(DataGenerator, params={"count": 1}, step_runner=runner)
        source = data.output("datasets")
        manager.run(MetricCalculator, inputs={"dataset": source}, step_runner=runner)
        result = manager.run(
            CountMetrics, inputs={"source": source}, step_runner=runner
        )
        assert result.status == StepStatus.SUCCEEDED, result.error
        assert result.step_run_id is not None
        plan = read_step_result_plan(
            committer.delta_root, result.step_run_id, committer.fs
        )
        assert plan is not None
    return Case(
        committer,
        manager.config.pipeline_run_id,
        result.step_run_id,
        plan.selected_receipts[0].delivery.delivery_id,
    )


def _counts(case: Case, step_run_id: str) -> dict[str, int]:
    (role,) = read_current_step_outputs(case.committer, step_run_id)
    artifact_id = role.occurrences[0].artifact.artifact_id
    metric = ArtifactStore(case.committer.delta_root).get_artifact(artifact_id)
    assert isinstance(metric, MetricArtifact)
    assert metric.content is not None
    counts: dict[str, int] = json.loads(metric.content)
    return counts


def test_replay_keeps_the_given_artifacts_but_reads_the_current_store(
    case: Case, tmp_path: Path
) -> None:
    result = replay.replay_execution(
        case.execution_id,
        delta_root=case.committer.delta_root,
        operation=CountMetrics,
        step_runner=NativePipelineRunner(case.committer),
        working_root=tmp_path / "replay-work",
    )
    assert result.step_result.status == StepStatus.SUCCEEDED, result.step_result.error
    assert result.execution_run_id != case.execution_id
    assert _counts(case, case.step_run_id) == {"given": 1, "stored": 1}
    assert _counts(case, result.step_run_id) == {"given": 1, "stored": 2}


@pytest.mark.parametrize("identifier", ["unknown", "step", "pipeline"])
def test_only_an_execution_can_be_replayed(case: Case, identifier: str) -> None:
    identity = {
        "unknown": "missing-execution",
        "step": case.step_run_id,
        "pipeline": case.pipeline_run_id,
    }[identifier]
    with pytest.raises(ArtisanError) as caught:
        replay.replay_execution(
            identity,
            delta_root=case.committer.delta_root,
            operation=CountMetrics,
            step_runner=NativePipelineRunner(case.committer),
        )
    assert caught.value.code == "replay_execution_not_found"


def test_omitted_remote_runner_never_silently_selects_local(case: Case) -> None:
    with pytest.raises(ArtisanError, match="configured provider") as caught:
        replay.replay_execution(
            case.execution_id,
            delta_root=case.committer.delta_root,
            operation=CountMetrics,
        )
    assert caught.value.code == "replay_dependency_unavailable"


@pytest.mark.parametrize("which", ["working", "staging"])
def test_replay_roots_cannot_overlap_managed_store(case: Case, which: str) -> None:
    arguments = (
        {"working_root": Path(case.committer.files_root)}
        if which == "working"
        else {"staging_root": case.committer.delta_root}
    )
    with pytest.raises(ValueError, match="separate"):
        replay.replay_execution(
            case.execution_id,
            delta_root=case.committer.delta_root,
            operation=CountMetrics,
            step_runner=NativePipelineRunner(case.committer),
            **arguments,
        )


def test_live_root_is_required_before_opening_store(tmp_path: Path) -> None:
    path = tmp_path / "absent-store"
    with pytest.raises(ArtisanError, match="already imported"):
        replay.replay_execution(
            "unknown", delta_root=str(path), operation="untrusted.ops.Root"
        )
    assert not path.exists()


def test_the_root_must_be_the_recorded_operation(case: Case) -> None:
    with pytest.raises(ArtisanError, match="differs from the captured root"):
        replay.replay_execution(
            case.execution_id,
            delta_root=case.committer.delta_root,
            operation=DataGenerator,
            definitions=(CountMetrics,),
            step_runner=NativePipelineRunner(case.committer),
        )


def test_structured_and_scalar_replacement_values_are_redacted() -> None:
    recorder = CommandRecorder()
    values = {"key": "fresh-object-secret", "codes": [784219, False]}
    recorder.add_sensitive_data(values)
    assert recorder.sanitize_data(values) == {
        "key": "<redacted>",
        "codes": ["<redacted>", "<redacted>"],
    }
