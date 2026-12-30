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
from fixtures.replay_operations import Increment, TwoIncrements
from fixtures.retained_execution import NativeSoftware
from fixtures.retained_pipeline import NativePipelineRunner

from artisan.composites.base.called_operations import CalledOperation
from artisan.composites.base.compiled import CompiledPlan
from artisan.composites.base.composite_definition import CompositeDefinition
from artisan.composites.examples import GenerateAndScore, TransformAndScore
from artisan.errors import ArtisanError
from artisan.execution.callback_router import CallbackRouter, bind_callback_router
from artisan.execution.environments.observed_worker import observe_current_worker
from artisan.execution.recording.commands import CommandRecorder
from artisan.operations.base import OperationDefinition
from artisan.operations.examples import (
    ConfiguredGenerator,
    DataGenerator,
    DataTransformer,
    MetricCalculator,
)
from artisan.orchestration import PipelineManager, StepStatus
from artisan.orchestration.engine.current_outputs import read_current_step_outputs
from artisan.schemas import ArtifactResult, InputSpec, MetricArtifact, OutputSpec
from artisan.schemas.execution.called_operations import InProcessCalledOperation
from artisan.schemas.execution.worker_transport import TRANSPORT_PACKAGES
from artisan.schemas.operation_config.runner_resources import RunnerResources
from artisan.schemas.specs.input_models import (
    CuratorInput,
    ExecuteInput,
    PostprocessInput,
)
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
        runner = NativePipelineRunner()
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
        step_runner=NativePipelineRunner(),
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
            step_runner=NativePipelineRunner(),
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
            step_runner=NativePipelineRunner(),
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
            step_runner=NativePipelineRunner(),
        )


def test_structured_and_scalar_replacement_values_are_redacted() -> None:
    recorder = CommandRecorder()
    values = {"key": "fresh-object-secret", "codes": [784219, False]}
    recorder.add_sensitive_data(values)
    assert recorder.sanitize_data(values) == {
        "key": "<redacted>",
        "codes": ["<redacted>", "<redacted>"],
    }


@dataclass(frozen=True)
class _CallbackNativeSoftware(NativeSoftware):
    supports_configured_calls: bool = True


class _CallbackNativeRunner(NativePipelineRunner):
    def __init__(self, callback_work_root: Path) -> None:
        super().__init__()
        self._callback_work_root = callback_work_root

    def resolve(
        self,
        plan: CompiledPlan,
        runner_resources: RunnerResources,
        *,
        application_modules: tuple[str, ...] = (),
    ) -> _CallbackNativeSoftware:
        super().resolve(plan, runner_resources, application_modules=application_modules)
        return _CallbackNativeSoftware()

    def _run_plan(  # type: ignore[override]
        self,
        plan: CompiledPlan,
        captured: object,
        delivery: object,
        executor: object,
        artifact_store: ArtifactStore | None,
    ) -> object:
        if not plan.called_operations:
            return NativePipelineRunner._run_plan(
                plan,
                captured,
                delivery,
                executor,
                artifact_store,  # type: ignore[arg-type]
            )
        router = CallbackRouter(
            prepared={
                item.contract.key: InProcessCalledOperation(contract=item.contract)
                for item in plan.called_operations
            },
            in_process_targets={
                item.contract.key: item for item in plan.called_operations
            },
            worker_target=observe_current_worker(TRANSPORT_PACKAGES),
            pixi=Path("/bin/true"),
            system_env=Path("/usr/bin/env"),
            runtime_env={},
            working_root=self._callback_work_root,
            step_number=captured.record.step_number,  # type: ignore[attr-defined]
        )
        with bind_callback_router(router):
            return NativePipelineRunner._run_plan(
                plan,
                captured,
                delivery,
                executor,
                artifact_store,  # type: ignore[arg-type]
            )


class _CompositeCallbackHost(OperationDefinition):
    """Creator that executes a configured composite callback."""

    name = "replay_composite_callback_host"

    outputs: ClassVar = {
        "metrics": OutputSpec(artifact_type="metric", derives_from={"inputs": []})
    }

    def execute_function(self, inputs: ExecuteInput) -> dict[str, list[MetricArtifact]]:
        from artisan.execution import run_operation

        assert inputs.execute_dir is not None
        seed = MetricArtifact.draft({"value": 4}, "seed.json").finalize()
        result = run_operation(
            TwoIncrements,
            selection_key="inc",
            inputs={"source": [seed]},
            work_dir=Path(inputs.execute_dir),
        )
        return {"metrics": list(result.artifacts["metrics"])}

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        return ArtifactResult(
            artifacts={"metrics": inputs.memory_outputs["metrics"]},
            lineage={"metrics": []},
        )


def _step_execution_id(committer: RetainedCommitter, step_run_id: str) -> str:
    plan = read_step_result_plan(committer.delta_root, step_run_id, committer.fs)
    assert plan is not None
    return plan.selected_receipts[0].delivery.delivery_id


def test_replay_with_omitted_operation_resolves_creator_via_registry_and_import(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runner = NativePipelineRunner()
    with PipelineManager.create(
        "replay-creator-default",
        str(tmp_path / "store"),
        str(tmp_path / "staging"),
        working_root=str(tmp_path / "work"),
    ) as manager:
        committer = pipeline_store(manager)
        data = manager.run(
            DataGenerator, params={"count": 1, "seed": 5}, step_runner=runner
        )
        scored = manager.run(
            MetricCalculator,
            inputs={"dataset": data.output("datasets")},
            step_runner=runner,
        )
        assert scored.status == StepStatus.SUCCEEDED, scored.error
        assert scored.step_run_id is not None
        execution_id = _step_execution_id(committer, scored.step_run_id)

    # Resolve via active OperationDefinition registry.
    from_registry = replay.replay_execution(
        execution_id,
        delta_root=committer.delta_root,
        step_runner=NativePipelineRunner(),
        working_root=tmp_path / "replay-registry",
    )
    assert from_registry.step_result.status == StepStatus.SUCCEEDED
    assert from_registry.execution_run_id != execution_id

    # Fall back to dynamic import when absent from the active registry.
    monkeypatch.delitem(OperationDefinition._registry, MetricCalculator.name)
    from_import = replay.replay_execution(
        execution_id,
        delta_root=committer.delta_root,
        step_runner=NativePipelineRunner(),
        working_root=tmp_path / "replay-import",
    )
    assert from_import.step_result.status == StepStatus.SUCCEEDED
    assert from_import.execution_run_id not in {
        execution_id,
        from_registry.execution_run_id,
    }


def test_replay_with_omitted_operation_resolves_nested_composite(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runner = NativePipelineRunner()
    with PipelineManager.create(
        "replay-composite-default",
        str(tmp_path / "store"),
        str(tmp_path / "staging"),
        working_root=str(tmp_path / "work"),
    ) as manager:
        committer = pipeline_store(manager)
        step = manager.run(
            GenerateAndScore, params={"count": 1, "seed": 11}, step_runner=runner
        )
        assert step.status == StepStatus.SUCCEEDED, step.error
        assert step.step_run_id is not None
        execution_id = _step_execution_id(committer, step.step_run_id)

    # Remove root and nested definitions from active registries to exercise dynamic import.
    for comp in (GenerateAndScore, TransformAndScore):
        monkeypatch.delitem(CompositeDefinition._registry, comp.name, raising=False)
    for op in (DataGenerator, DataTransformer, MetricCalculator):
        monkeypatch.delitem(OperationDefinition._registry, op.name, raising=False)

    replayed = replay.replay_execution(
        execution_id,
        delta_root=committer.delta_root,
        step_runner=NativePipelineRunner(),
        working_root=tmp_path / "replay-composite",
    )
    assert replayed.step_result.status == StepStatus.SUCCEEDED, (
        replayed.step_result.error
    )
    assert replayed.execution_run_id != execution_id


def test_replay_with_omitted_operation_resolves_called_operations(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runner = _CallbackNativeRunner(tmp_path / "cb-work")
    with PipelineManager.create(
        "replay-callbacks-default",
        str(tmp_path / "store"),
        str(tmp_path / "staging"),
        working_root=str(tmp_path / "work"),
    ) as manager:
        committer = pipeline_store(manager)
        creator_cb = manager.run(
            ConfiguredGenerator,
            params={"seeds": (3,)},
            called_operations={
                "generator": CalledOperation(DataGenerator, {"count": 1})
            },
            step_runner=runner,
        )
        assert creator_cb.status == StepStatus.SUCCEEDED, creator_cb.error
        assert creator_cb.step_run_id is not None
        creator_cb_id = _step_execution_id(committer, creator_cb.step_run_id)

        comp_cb = manager.run(
            _CompositeCallbackHost,
            called_operations={"inc": CalledOperation(TwoIncrements)},
            step_runner=runner,
        )
        assert comp_cb.status == StepStatus.SUCCEEDED, comp_cb.error
        assert comp_cb.step_run_id is not None
        comp_cb_id = _step_execution_id(committer, comp_cb.step_run_id)

    replayed_creator = replay.replay_execution(
        creator_cb_id,
        delta_root=committer.delta_root,
        step_runner=_CallbackNativeRunner(tmp_path / "cb-replay-creator"),
        working_root=tmp_path / "replay-creator-cb",
    )
    assert replayed_creator.step_result.status == StepStatus.SUCCEEDED
    assert replayed_creator.execution_run_id != creator_cb_id

    monkeypatch.delitem(
        CompositeDefinition._registry, TwoIncrements.name, raising=False
    )
    monkeypatch.delitem(OperationDefinition._registry, Increment.name, raising=False)
    replayed_comp = replay.replay_execution(
        comp_cb_id,
        delta_root=committer.delta_root,
        step_runner=_CallbackNativeRunner(tmp_path / "cb-replay-comp"),
        working_root=tmp_path / "replay-comp-cb",
    )
    assert replayed_comp.step_result.status == StepStatus.SUCCEEDED
    assert replayed_comp.execution_run_id != comp_cb_id


def test_invalid_definitions_rejected_before_opening_store(tmp_path: Path) -> None:
    path = tmp_path / "absent-store"
    with pytest.raises(ArtisanError, match="already imported"):
        replay.replay_execution(
            "unknown",
            delta_root=str(path),
            operation=None,
            definitions=("untrusted.ops.Child",),  # type: ignore[arg-type]
        )
    assert not path.exists()


def test_replay_with_omitted_operation_preserves_code_change_check(
    case: Case, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(CountMetrics, "version", "99")
    with pytest.raises(ArtisanError, match="changed") as caught:
        replay.replay_execution(
            case.execution_id,
            delta_root=case.committer.delta_root,
            step_runner=NativePipelineRunner(),
            working_root=tmp_path / "replay-blocked",
        )
    assert caught.value.code == "replay_code_changed"

    allowed = replay.replay_execution(
        case.execution_id,
        delta_root=case.committer.delta_root,
        step_runner=NativePipelineRunner(),
        allow_code_change=True,
        working_root=tmp_path / "replay-allowed",
    )
    assert allowed.step_result.status == StepStatus.SUCCEEDED
