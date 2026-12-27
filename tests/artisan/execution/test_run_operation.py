"""Direct calls preserve operation contracts without an executor lifetime."""

from __future__ import annotations

import os
import shutil
import sys
import tempfile
import time
from concurrent.futures import CancelledError, ThreadPoolExecutor
from contextvars import copy_context
from enum import StrEnum
from pathlib import Path
from threading import Event, get_ident
from typing import Any, ClassVar

import pytest
from fixtures.commands import IdentityCommandEnvironment
from fixtures.composition_operations import (
    Measure,
    PredictMeasure,
    SummarizeMetrics,
    Transform,
    coordinate,
    structure,
)

from artisan.composites import CompositeContext
from artisan.composites.base.compiler import Definition
from artisan.execution import invocation, local_execution, run_operation
from artisan.execution.invocation import ExecuteFailure
from artisan.execution.recording.commands import capture_commands
from artisan.operations.base import OperationDefinition, PerArtifact
from artisan.schemas import ArtifactResult, Environment, InputSpec, OutputSpec
from artisan.schemas.artifact.execution_config import ExecutionConfigArtifact
from artisan.schemas.artifact.file_ref import FileRefArtifact
from artisan.schemas.artifact.metric import MetricArtifact
from artisan.schemas.execution.batch_strategy import BatchStrategy
from artisan.schemas.operation_config.tool_spec import ToolSpec
from artisan.schemas.specs.input_models import (
    ExecuteInput,
    PostprocessInput,
    PreprocessInput,
)
from artisan.utils import command_supervisor
from artisan.utils.configuration_secrets import COMMAND_ATTACHMENT_ENV
from artisan.utils.external_tools import ExternalToolError, run_command
from artisan.utils.hashing import compute_content_digest


class _FilelessTransform(Transform):
    name = "direct_fileless_transform"
    batch_strategy: BatchStrategy = BatchStrategy(artifacts_per_unit=2)
    processes: ClassVar[list[int]] = []

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        assert inputs.preprocess_dir is None
        return super().preprocess(inputs)

    def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
        assert inputs.execute_dir is None
        assert inputs.files_dir is None
        assert inputs.log_path is None
        self.processes.append(os.getpid())
        return super().execute_function(inputs)

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        assert inputs.postprocess_dir is None
        assert inputs.file_outputs == []
        return super().postprocess(inputs)


class _FilelessComposite(PredictMeasure):
    name = "direct_fileless_composite"
    inputs: ClassVar = Transform.inputs

    def compose(self, ctx: CompositeContext) -> None:
        transformed = ctx.call(
            _FilelessTransform, inputs={"structure": ctx.input("structure")}
        )
        measured = ctx.call(
            Measure, inputs={"structure": transformed.output("structure")}
        )
        ctx.output("structure", transformed.output("structure"))
        ctx.output("metrics", measured.output("metrics"))


class _Generate(OperationDefinition):
    name = "direct_generate"

    class OutputRole(StrEnum):
        metrics = "metrics"

    outputs: ClassVar = {
        "metrics": OutputSpec(artifact_type="metric", derives_from={"inputs": []})
    }

    def execute_function(self, inputs: ExecuteInput) -> dict[str, list[int]]:
        return {"values": [7]}

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        result = ArtifactResult()
        result.add_artifact(
            "metrics",
            MetricArtifact.draft(
                {"value": inputs.memory_outputs["values"][0]}, "value.json"
            ),
            sources={},
        )
        return result


class _WriteFile(_Generate):
    name = "direct_write_file"

    class OutputRole(StrEnum):
        files = "files"

    outputs: ClassVar = {
        "files": OutputSpec(artifact_type="file_ref", derives_from={"inputs": []})
    }

    def execute_function(self, inputs: ExecuteInput) -> dict[str, list[str]]:
        assert inputs.files_dir is not None
        path = Path(inputs.files_dir) / "result.txt"
        path.write_text("result")
        return {"paths": [str(path)]}

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        path = Path(inputs.memory_outputs["paths"][0])
        content = path.read_bytes()
        artifact = FileRefArtifact.draft(
            str(path), compute_content_digest(content), len(content)
        )
        return ArtifactResult(artifacts={"files": [artifact]}, lineage={"files": []})


class _Associated(Measure):
    name = "direct_associated"
    inputs: ClassVar = {
        "structure": InputSpec(
            artifact_type="csv", materialize=False, with_associated=["metric"]
        )
    }
    phases: ClassVar[list[str]] = []

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        self.phases.append("preprocess")
        values = [
            sum(
                item.values["score"]
                for item in inputs.associated_artifacts(
                    inputs.ref("structure", index=index), "metric"
                )
            )
            for index in range(len(inputs.input_artifacts["structure"]))
        ]
        return {"values": PerArtifact(values)}


class _Config(Transform):
    name = "direct_config"

    class OutputRole(StrEnum):
        config = "config"

    outputs: ClassVar = {
        "config": OutputSpec(
            artifact_type="config", derives_from={"inputs": ["structure"]}
        )
    }

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        result = ArtifactResult()
        for index, artifact in enumerate(inputs.input_artifacts["structure"]):
            result.add_artifact(
                "config",
                ExecutionConfigArtifact.draft(
                    {"structure": {"$artifact": artifact.artifact_id}}, "config.json"
                ),
                sources={"structure": [inputs.ref("structure", index=index)]},
            )
        return result


class _ConfigOnly(_FilelessComposite):
    name = "direct_config_only"
    OutputRole: ClassVar = _Config.OutputRole
    outputs: ClassVar = {"config": OutputSpec(artifact_type="config")}

    def compose(self, ctx: CompositeContext) -> None:
        transformed = ctx.call(Transform, inputs={"structure": ctx.input("structure")})
        config = ctx.call(
            _Config, inputs={"structure": transformed.output("structure")}
        )
        ctx.output("config", config.output("config"))


class _ReadConfig(Measure):
    name = "direct_read_config"

    class InputRole(StrEnum):
        config = "config"

    inputs: ClassVar = {
        "config": InputSpec(
            artifact_type="config", materialize=False, resolve_references=True
        )
    }
    outputs: ClassVar = {
        "metrics": OutputSpec(
            artifact_type="metric", derives_from={"inputs": ["config"]}
        )
    }

    def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
        return {
            "values": PerArtifact(
                [
                    coordinate(
                        next(
                            iter(
                                inputs.referenced_artifacts(
                                    inputs.ref("config", index=index)
                                ).values()
                            )
                        )
                    )
                    for index in range(len(inputs.input_artifacts["config"]))
                ]
            )
        }

    def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
        result = ArtifactResult()
        for index, value in enumerate(inputs.memory_outputs["values"]):
            result.add_artifact(
                "metrics",
                MetricArtifact.draft({"score": value}, "metric.json"),
                sources={"config": [inputs.ref("config", index=index)]},
            )
        return result


def _forbid_setup(*args: Any, **kwargs: Any) -> None:
    pytest.fail("Fileless native call allocated files or a command owner")


@pytest.mark.parametrize("definition", [_FilelessTransform, _FilelessComposite])
def test_run_operation_fileless_native_and_composite_have_no_runtime_setup(
    monkeypatch: pytest.MonkeyPatch,
    definition: Definition,
) -> None:
    monkeypatch.setattr(tempfile, "mkdtemp", _forbid_setup)
    monkeypatch.setattr(invocation, "create_sandbox", _forbid_setup)
    monkeypatch.setattr(command_supervisor.CommandSupervisor, "start", _forbid_setup)
    _FilelessTransform.processes.clear()
    source = structure(3)
    result = run_operation(definition, inputs={"structure": [source, source]})
    assert [coordinate(item) for item in result.artifacts["structure"]] == [4, 4]
    assert _FilelessTransform.processes == [os.getpid(), os.getpid()]
    assert [item.source_input_index for item in result.lineage["structure"]] == [0, 1]
    assert all(
        item.is_finalized for values in result.artifacts.values() for item in values
    )
    assert not command_supervisor.has_command_scope()


def test_run_operation_batches_per_artifact_and_keeps_whole_streams() -> None:
    Transform.phase_sizes.clear()
    result = run_operation(
        _FilelessTransform, inputs={"structure": [structure(i) for i in range(3)]}
    )
    assert [coordinate(item) for item in result.artifacts["structure"]] == [1, 2, 3]
    assert Transform.phase_sizes == [
        ("preprocess", 2),
        ("execute", 1),
        ("execute", 1),
        ("postprocess", 2),
        ("preprocess", 1),
        ("execute", 1),
        ("postprocess", 1),
    ]
    summary = run_operation(
        SummarizeMetrics,
        inputs={
            "final": result.artifacts["structure"][:1],
            "history": [
                MetricArtifact.draft({"score": i}, "metric.json").finalize()
                for i in range(3)
            ],
        },
    )
    assert summary.artifacts["metrics"][0].values == {
        "selected": 1,
        "history": [0, 1, 2],
    }


def test_run_operation_generator_and_empty_streams() -> None:
    generated = run_operation(_Generate)
    assert generated.artifacts["metrics"][0].values == {"value": 7}
    assert generated.lineage == {"metrics": []}
    Transform.phase_sizes.clear()
    empty = run_operation(_FilelessTransform, inputs={"structure": []})
    assert empty.artifacts == {"structure": []}
    assert empty.lineage == {"structure": []}
    assert Transform.phase_sizes == []


def test_run_operation_does_not_enter_storage_or_software_preparation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def forbidden(*args: Any, **kwargs: Any) -> None:
        pytest.fail("Direct execution entered persistence, preparation, or history")

    for target in (
        "artisan.storage.core.artifact_store.ArtifactStore.__init__",
        "artisan.storage.cache.retained_lookup.admitted_cache_keys",
        "artisan.storage.cache.retained_lookup.lookup_units",
        "artisan.orchestration.runners.local.LocalRunner.prepare",
        "artisan.execution.executor_runtime.ExecutorRuntime.__init__",
        "artisan.execution.local_execution.observe_current_worker",
    ):
        monkeypatch.setattr(target, forbidden)
    for _ in range(2):
        assert run_operation(_Generate).artifacts["metrics"][0].values == {"value": 7}


def test_run_operation_declared_materialization_requires_directory_before_phases() -> (
    None
):
    class Materialized(Transform):
        name = "direct_materialized"
        inputs: ClassVar = {"structure": InputSpec(artifact_type="csv")}

    Transform.phase_sizes.clear()
    with pytest.raises(ValueError, match="directory|work_dir|path"):
        run_operation(Materialized, inputs={"structure": [structure(1)]})
    assert Transform.phase_sizes == []


def test_run_operation_files_belong_to_caller_after_success_and_failure(
    tmp_path: Path,
) -> None:
    class FailsAfterWriting(_WriteFile):
        name = "direct_failed_file"

        def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
            message = "postprocess failed"
            raise ValueError(message)

    root = tmp_path / "parent"
    first = run_operation(_WriteFile, work_dir=root).artifacts["files"][0]
    second = run_operation(_WriteFile, work_dir=root).artifacts["files"][0]
    with pytest.raises(ValueError, match="postprocess failed"):
        run_operation(FailsAfterWriting, work_dir=root)
    assert first.path != second.path
    assert len(list(root.rglob("result.txt"))) == 3
    assert Path(first.path).read_text() == "result"
    assert Path(second.path).read_text() == "result"
    shutil.rmtree(root)
    assert not Path(first.path).exists()


def test_run_operation_associations_bind_original_positions_without_history() -> None:
    source = structure(1)
    seven = MetricArtifact.draft({"score": 7}, "score.json").finalize()
    eleven = MetricArtifact.draft({"score": 11}, "score.json").finalize()
    _Associated.phases.clear()
    result = run_operation(
        _Associated,
        inputs={"structure": [source, source, source]},
        associations={
            ("structure", 0, "metric"): [seven],
            ("structure", 1, "metric"): [eleven],
            ("structure", 2, "metric"): [],
        },
    )
    assert [item.values["score"] for item in result.artifacts["metrics"]] == [7, 11, 0]
    assert [item.source_input_index for item in result.lineage["metrics"]] == [0, 1, 2]
    with pytest.raises(ValueError, match="captur|context|association|Association"):
        run_operation(_Associated, inputs={"structure": [source]})
    assert len(_Associated.phases) == 3


@pytest.mark.parametrize(
    "case", ["missing", "wrong_type", "wrong_position", "undeclared"]
)
def test_run_operation_invalid_associations_fail_before_phases(case: str) -> None:
    source = structure(1)
    valid = MetricArtifact.draft({"score": 2}, "score.json").finalize()
    contexts = {
        "missing": {},
        "wrong_type": {("structure", 0, "metric"): [source]},
        "wrong_position": {("structure", 1, "metric"): [valid]},
        "undeclared": {("structure", 0, "csv"): [source]},
    }
    _Associated.phases.clear()
    with pytest.raises(ValueError):
        run_operation(
            _Associated, inputs={"structure": [source]}, associations=contexts[case]
        )
    assert _Associated.phases == []


def test_run_operation_unexported_support_supplies_next_call(tmp_path: Path) -> None:
    result = run_operation(_ConfigOnly, inputs={"structure": [structure(4)]})
    assert set(result.artifacts) == {"config"}
    config = result.artifacts["config"][0]
    referents = result.referenced_artifacts("config", index=0)
    assert [coordinate(item) for item in referents.values()] == [5]
    with pytest.raises(ValueError, match="reference|referent|captur|context"):
        run_operation(_ReadConfig, inputs={"config": [config]}, work_dir=tmp_path)
    following = run_operation(
        _ReadConfig,
        inputs={"config": [config]},
        config_references={("config", 0): referents},
        work_dir=tmp_path,
    )
    assert following.artifacts["metrics"][0].values == {"score": 5}


@pytest.mark.parametrize("complete", [False, True])
def test_run_operation_nested_configs_use_each_explicit_reference_group(
    tmp_path: Path,
    complete: bool,
) -> None:
    phases = []

    class ReadNestedConfig(_ReadConfig):
        name = "direct_read_nested_config"

        def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
            phases.append("preprocess")
            values = []
            for index in range(len(inputs.input_artifacts["config"])):
                captured = inputs.referenced_artifacts(
                    inputs.ref("config", index=index)
                )
                nested = next(
                    item
                    for item in captured.values()
                    if isinstance(item, ExecutionConfigArtifact)
                )
                assert Path(nested.materialized_path).read_bytes() == nested.content
                (reference,) = nested.get_artifact_references()
                values.append(coordinate(captured[reference]))
            return {"values": PerArtifact(values)}

    leaf = structure(7)
    nested = ExecutionConfigArtifact.draft(
        {"source": {"$artifact": leaf.artifact_id}}, "nested"
    ).finalize()
    content = {"nested": {"$artifact": nested.artifact_id}}
    captured = {nested.artifact_id: nested}
    if complete:
        content["source"] = {"$artifact": leaf.artifact_id}
        captured[leaf.artifact_id] = leaf
    config = ExecutionConfigArtifact.draft(content, "parent").finalize()
    kwargs = {
        "inputs": {"config": [config, config]},
        "config_references": {("config", index): captured for index in range(2)},
        "work_dir": tmp_path / "calls",
    }
    if not complete:
        with pytest.raises(ValueError, match="referent is missing or ambiguous"):
            run_operation(ReadNestedConfig, **kwargs)
        assert phases == []
        assert not list((tmp_path / "calls").rglob("*.json"))
        return
    result = run_operation(ReadNestedConfig, **kwargs)
    assert [item.values for item in result.artifacts["metrics"]] == [
        {"score": 7},
        {"score": 7},
    ]
    assert [edge.source_input_index for edge in result.lineage["metrics"]] == [0, 1]
    assert nested.values == {"source": {"$artifact": leaf.artifact_id}}


def test_run_operation_nested_fileless_calls_have_distinct_occurrences(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    caller = (os.getpid(), get_ident())
    invocations = []

    class Grandchild(_FilelessTransform):
        name = "direct_nested_grandchild"

        def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
            assert (os.getpid(), get_ident()) == caller
            invocations.append(inputs.ref("structure", index=0).invocation_id)
            return super().preprocess(inputs)

    class Child(Grandchild):
        name = "direct_nested_child"

        def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
            super().preprocess(inputs)
            result = run_operation(Grandchild, inputs=inputs.input_artifacts)
            return {
                "values": PerArtifact([coordinate(result.artifacts["structure"][0])])
            }

    class Parent(Grandchild):
        name = "direct_nested_parent"

        def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
            super().preprocess(inputs)
            child = run_operation(Child, inputs=inputs.input_artifacts)
            assert child.lineage["structure"][0].source_input_index == 0
            return {
                "values": PerArtifact([coordinate(child.artifacts["structure"][0])])
            }

    monkeypatch.setattr(command_supervisor.CommandSupervisor, "start", _forbid_setup)
    monkeypatch.setattr(invocation.InvocationPaths, "create", _forbid_setup)
    source = structure(1)
    result = run_operation(Parent, inputs={"structure": [source]})
    assert coordinate(result.artifacts["structure"][0]) == 4
    assert len(set(invocations)) == len(invocations) == 3
    assert result.lineage["structure"][0].source_artifact_id == source.artifact_id


@pytest.mark.parametrize("fails", [False, True])
def test_run_operation_nested_input_paths_are_local(
    tmp_path: Path, fails: bool
) -> None:
    source = structure(3)
    metric = MetricArtifact.draft({"score": 7}, "score.json").finalize()
    config = ExecutionConfigArtifact.draft(
        {
            "source": {"$artifact": source.artifact_id},
            "score": {"$artifact": metric.artifact_id},
        },
        "config.json",
    ).finalize()
    paths = []

    class Child(_ReadConfig):
        name = "direct_child_paths"

        class InputRole(StrEnum):
            config = "config"
            structure = "structure"

        inputs: ClassVar = {
            "config": InputSpec(
                artifact_type="config",
                materialize=False,
                resolve_references=True,
                with_associated=["metric"],
            ),
            "structure": InputSpec(artifact_type="csv"),
        }

        def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
            ref = inputs.ref("config", index=0)
            schema = inputs.input_artifacts["config"][0]
            data = inputs.input_artifacts["structure"][0]
            captured = inputs.referenced_artifacts(ref)
            (associated,) = inputs.associated_artifacts(ref, "metric")
            assert data is captured[source.artifact_id]
            assert associated is captured[metric.artifact_id]
            assert data.metadata is source.metadata
            handles = (data, associated)
            local_paths = tuple(item.materialized_path for item in handles)
            assert all(
                path is not None and Path(path).is_file() for path in local_paths
            )
            paths.append(local_paths)
            if type(self) is Parent:
                kwargs = {
                    "inputs": inputs.input_artifacts,
                    "associations": {("config", 0, "metric"): [associated]},
                    "config_references": {("config", 0): captured},
                    "work_dir": tmp_path,
                }
                if fails:
                    with pytest.raises(ExecuteFailure, match="child failed"):
                        run_operation(Child, **kwargs)
                else:
                    result = run_operation(Child, **kwargs)
                    (edge,) = result.lineage["metrics"]
                    assert (edge.source_artifact_id, edge.source_input_index) == (
                        schema.artifact_id,
                        0,
                    )
                assert tuple(item.materialized_path for item in handles) == local_paths
            return {"values": PerArtifact([coordinate(data)])}

        def execute_function(self, inputs: ExecuteInput) -> dict[str, Any]:
            if type(self) is Child and fails:
                msg = "child failed after materialization"
                raise ValueError(msg)
            return super().execute_function(inputs)

    class Parent(Child):
        name = "direct_parent_paths"

    result = run_operation(
        Parent,
        inputs={"config": [config], "structure": [source]},
        associations={("config", 0, "metric"): [metric]},
        config_references={
            ("config", 0): {source.artifact_id: source, metric.artifact_id: metric}
        },
        work_dir=tmp_path,
    )
    assert result.artifacts["metrics"][0].values == {"score": 3}
    assert len(paths) == 2
    assert set(paths[0]).isdisjoint(paths[1])
    assert all(item.materialized_path is None for item in (config, source, metric))


def test_run_operation_nested_file_output_survives_parent(tmp_path: Path) -> None:
    class Parent(_WriteFile):
        name = "direct_parent_file"

        def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
            return run_operation(_WriteFile, work_dir=tmp_path)

        def execute_function(self, inputs: ExecuteInput) -> None:
            pass

    result = run_operation(Parent)
    (output,) = result.artifacts["files"]
    assert Path(output.path).read_text() == "result"


def test_run_operation_overlapping_calls_fail_at_child_depth() -> None:
    entered, release = Event(), Event()
    contexts = []

    class Waiting(_Generate):
        name = "direct_waiting"

        def execute_function(self, inputs: ExecuteInput) -> dict[str, list[int]]:
            contexts.append(copy_context())
            entered.set()
            assert release.wait(10)
            return super().execute_function(inputs)

    class Parent(_Generate):
        name = "direct_waiting_parent"

        def execute_function(self, inputs: ExecuteInput) -> dict[str, list[int]]:
            assert run_operation(Waiting).success
            return super().execute_function(inputs)

    with ThreadPoolExecutor(max_workers=1) as pool:
        pending = pool.submit(run_operation, Parent)
        try:
            assert entered.wait(10)
            with pytest.raises(RuntimeError, match="overlap"):
                run_operation(_Generate)
            with pytest.raises(RuntimeError, match="overlap"):
                contexts[0].run(run_operation, _Generate)
        finally:
            release.set()
        assert pending.result(timeout=10).artifacts["metrics"][0].values == {"value": 7}
    assert contexts[0].run(run_operation, _Generate).success


def test_run_operation_managed_parent_remains_usable_after_child_calls() -> None:
    class Child(_Generate):
        name = "direct_managed_child"

        def execute_function(self, inputs: ExecuteInput) -> dict[str, list[int]]:
            run_command(IdentityCommandEnvironment(), [sys.executable, "-c", "pass"])
            return super().execute_function(inputs)

    class Failure(Child):
        name = "direct_managed_child_failure"

        def execute_function(self, inputs: ExecuteInput) -> dict[str, list[int]]:
            run_command(
                IdentityCommandEnvironment(),
                [sys.executable, "-c", "raise SystemExit(5)"],
            )
            pytest.fail("Command unexpectedly succeeded")

    class Parent(_Generate):
        name = "direct_managed_parent"

        def execute_function(self, inputs: ExecuteInput) -> dict[str, list[int]]:
            scope = command_supervisor._current
            assert scope is not None
            assert run_operation(Child).success
            command_supervisor.check_command_scope(expected=scope)
            with pytest.raises(ExecuteFailure, match="exit code 5"):
                run_operation(Failure)
            command_supervisor.check_command_scope(expected=scope)
            result = run_command(
                IdentityCommandEnvironment(), [sys.executable, "-c", "print('alive')"]
            )
            assert result.stdout.strip() == "alive"
            return super().execute_function(inputs)

    with (
        command_supervisor.managed_invocation() as owner,
        capture_commands() as recorder,
    ):
        assert run_operation(Parent).success
        command_supervisor.check_command_scope(expected=owner)
    commands = recorder.snapshot().commands
    assert [(command.invocation, command.outcome) for command in commands] == [
        (0, "succeeded"),
        (1, "succeeded"),
        (2, "failed"),
    ]
    assert commands[0].requested_argv[-1] == "print('alive')"


def test_run_operation_native_authored_command_manages_its_own_process() -> None:
    class NativeCommand(_Generate):
        name = "direct_native_command"

        def execute_function(self, inputs: ExecuteInput) -> dict[str, list[int]]:
            assert command_supervisor._current is None
            result = run_command(
                IdentityCommandEnvironment(), [sys.executable, "-c", "print(11)"]
            )
            assert command_supervisor._current is None
            return {"values": [int(result.stdout)]}

    result = run_operation(NativeCommand)
    assert result.artifacts["metrics"][0].values == {"value": 11}
    assert not command_supervisor.has_command_scope()


def test_nested_phase_commands_have_separate_diagnostic_invocations() -> None:
    def command(label: str) -> None:
        run_command(
            IdentityCommandEnvironment(), [sys.executable, "-c", f"print({label!r})"]
        )

    class Child(_Generate):
        name = "direct_child_phase_commands"

        def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
            command("child preprocess")
            return super().preprocess(inputs)

        def execute_function(self, inputs: ExecuteInput) -> dict[str, list[int]]:
            command("child execute")
            return super().execute_function(inputs)

        def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
            command("child postprocess")
            return super().postprocess(inputs)

    class Parent(_Generate):
        name = "direct_parent_phase_commands"

        def execute_function(self, inputs: ExecuteInput) -> dict[str, list[int]]:
            command("parent before")
            run_operation(Child)
            command("parent after")
            return super().execute_function(inputs)

    with command_supervisor.managed_invocation(), capture_commands() as recorder:
        assert run_operation(Parent).success
    commands = {
        record.requested_argv[-1]: record for record in recorder.snapshot().commands
    }
    before = commands["print('parent before')"]
    after = commands["print('parent after')"]
    assert before.invocation == after.invocation
    assert (before.sequence, after.sequence) == (0, 1)
    assert len({record.invocation for record in commands.values()}) == 4


@pytest.mark.parametrize("managed", [False, True])
@pytest.mark.parametrize("joined_thread", [False, True])
def test_run_operation_caught_child_cleanup_failure_prevents_success(
    monkeypatch: pytest.MonkeyPatch, managed: bool, joined_thread: bool
) -> None:
    from contextlib import nullcontext

    error_type = command_supervisor.CommandOwnershipError
    unknown = "cleanup could not be confirmed"
    if managed:
        request = command_supervisor._Connection.request
        injected = False

        def unconfirmed_close(
            connection: command_supervisor._Connection, kind: str, **kwargs: Any
        ) -> dict[str, Any]:
            nonlocal injected
            response = request(connection, kind, **kwargs)
            if kind == "close" and not injected:
                assert response["state"] == "closed"
                injected = True
                return response | {"state": "unknown"}
            return response

        monkeypatch.setattr(
            command_supervisor._Connection, "request", unconfirmed_close
        )
    else:
        finish = command_supervisor.CommandSupervisor.finish

        def unconfirmed_finish(
            owner: command_supervisor.CommandSupervisor, deadline: float
        ) -> command_supervisor.OwnershipOutcome:
            assert finish(owner, deadline).state == "closed"
            return command_supervisor.OwnershipOutcome("unknown")

        monkeypatch.setattr(
            command_supervisor.CommandSupervisor, "finish", unconfirmed_finish
        )

    class Child(_Generate):
        name = "direct_unconfirmed_cleanup_child"

        def execute_function(self, inputs: ExecuteInput) -> dict[str, list[int]]:
            command = [sys.executable, "-c", "raise SystemExit(5)"]
            if joined_thread:
                with ThreadPoolExecutor(max_workers=1) as pool:
                    pool.submit(
                        run_command, IdentityCommandEnvironment(), command
                    ).result()
            else:
                run_command(IdentityCommandEnvironment(), command)
            pytest.fail("Command unexpectedly succeeded")

    class Parent(_Generate):
        name = "direct_unconfirmed_cleanup_parent"

        def execute_function(self, inputs: ExecuteInput) -> dict[str, list[int]]:
            with pytest.raises(ExecuteFailure, match="exit code 5") as raised:
                run_operation(Child)
            original = raised.value.__cause__
            assert isinstance(original, ExternalToolError)
            assert any(unknown in note for note in original.__notes__)
            with pytest.raises(error_type, match=unknown):
                run_operation(_Generate)
            with pytest.raises(error_type, match=unknown):
                run_command(
                    IdentityCommandEnvironment(), [sys.executable, "-c", "pass"]
                )
            return super().execute_function(inputs)

    scope = command_supervisor.managed_invocation() if managed else nullcontext()
    with pytest.raises(error_type, match=unknown), scope:
        run_operation(Parent)
    assert run_operation(_Generate).success


def test_run_operation_lazy_owner_uncertainty_blocks_later_children() -> None:
    error_type = command_supervisor.CommandOwnershipError
    rejected = False

    class UncertainGate:
        def check(self) -> None:
            pass

        def activate(self) -> command_supervisor.Attachment:
            msg = "Could not confirm command owner activation"
            raise error_type(msg)

    class Child(_Generate):
        name = "direct_lazy_owner_child"

        def execute_function(self, inputs: ExecuteInput) -> dict[str, list[int]]:
            run_command(IdentityCommandEnvironment(), [sys.executable, "-c", "pass"])
            return super().execute_function(inputs)

    with (
        pytest.raises(error_type, match="cleanup could not be confirmed"),
        command_supervisor.attached_worker_unit(UncertainGate()),
        command_supervisor.managed_invocation(),
    ):
        with pytest.raises(error_type, match="confirm command owner activation"):
            run_operation(Child)
        with pytest.raises(error_type, match="cleanup could not be confirmed"):
            run_operation(_Generate)
        rejected = True
    assert rejected


def test_run_operation_cancellation_propagates_and_releases_guard() -> None:
    class Cancelled(_Generate):
        name = "direct_cancelled"

        def execute_function(self, inputs: ExecuteInput) -> dict[str, list[int]]:
            message = "cancelled"
            raise CancelledError(message)

    class Parent(_Generate):
        name = "direct_cancelled_parent"

        def execute_function(self, inputs: ExecuteInput) -> dict[str, list[int]]:
            run_operation(Cancelled)
            pytest.fail("Nested cancellation was swallowed")

    with pytest.raises(CancelledError, match="cancelled"):
        run_operation(Parent)
    assert run_operation(_Generate).success


def test_run_operation_owner_cancellation_stops_nested_command(tmp_path: Path) -> None:
    ready = tmp_path / "running"

    class Child(_Generate):
        name = "direct_cancellable_child"

        def execute_function(self, inputs: ExecuteInput) -> dict[str, list[int]]:
            run_command(
                IdentityCommandEnvironment(),
                [
                    sys.executable,
                    "-c",
                    "import os,sys,time; from pathlib import Path; "
                    "Path(sys.argv[1]).write_text(str(os.getpid())); time.sleep(30)",
                    str(ready),
                ],
            )
            pytest.fail("The cancelled command ran to completion")

    class Parent(_Generate):
        name = "direct_cancellable_parent"

        def execute_function(self, inputs: ExecuteInput) -> dict[str, list[int]]:
            run_operation(Child)
            pytest.fail("The cancelled child returned success")

    def cancel(owner: command_supervisor.CommandSupervisor) -> None:
        deadline = time.monotonic() + 10
        while not ready.exists() and time.monotonic() < deadline:
            time.sleep(0.01)
        assert ready.exists()
        owner.request_close(time.monotonic() + 5)

    with (
        ThreadPoolExecutor(max_workers=1) as pool,
        pytest.raises((ExecuteFailure, command_supervisor.CommandOwnershipError)),
        command_supervisor.managed_invocation() as invocation,
    ):
        assert invocation.owner is not None
        pending = pool.submit(cancel, invocation.owner)
        try:
            run_operation(Parent)
        finally:
            pending.result()
    with pytest.raises(ProcessLookupError):
        os.kill(int(ready.read_text()), 0)
    assert run_operation(_Generate).success


def test_run_operation_uncertain_cleanup_prevents_finalization(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def uncertain(*args: Any, **kwargs: Any) -> bool:
        message = "cleanup uncertain"
        raise command_supervisor.CommandOwnershipError(message)

    monkeypatch.setattr(invocation, "close_command_scope", uncertain)
    monkeypatch.setattr(invocation, "finalize_artifacts", _forbid_setup)
    with pytest.raises(
        command_supervisor.CommandOwnershipError, match="cleanup uncertain"
    ):
        run_operation(_Generate)


def test_run_operation_invalid_inherited_ownership_fails_before_phases(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    for key in COMMAND_ATTACHMENT_ENV:
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv(COMMAND_ATTACHMENT_ENV[0], "invalid-attachment")
    Transform.phase_sizes.clear()
    with pytest.raises(command_supervisor.CommandOwnershipError):
        run_operation(Transform, inputs={"structure": [structure(1)]})
    assert Transform.phase_sizes == []


def test_run_operation_empty_command_needs_no_software_or_directory(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class EmptyCommand(OperationDefinition):
        name = "direct_empty_command"
        InputRole: ClassVar = Transform.InputRole
        OutputRole: ClassVar = Measure.OutputRole
        inputs: ClassVar = {"structure": InputSpec(artifact_type="csv")}
        outputs: ClassVar = Measure.outputs
        tool: ToolSpec = ToolSpec(executable="python")

        def preprocess(self, inputs: PreprocessInput) -> dict[str, Any]:
            pytest.fail("Empty command reached preprocessing")

        def execute_command(self, inputs: dict[str, Any]) -> list[str]:
            pytest.fail("Empty command reached execution")

        def postprocess(self, inputs: PostprocessInput) -> ArtifactResult:
            pytest.fail("Empty command reached postprocessing")

    monkeypatch.setattr(local_execution, "observe_current_worker", _forbid_setup)
    monkeypatch.setattr(tempfile, "mkdtemp", _forbid_setup)
    monkeypatch.setattr(command_supervisor.CommandSupervisor, "start", _forbid_setup)
    result = run_operation(EmptyCommand, inputs={"structure": []})
    assert result.artifacts == {"metrics": []}
    assert result.lineage == {"metrics": []}


def test_run_operation_native_environment_declaration_is_not_silently_ignored(
    tmp_path: Path,
) -> None:
    class NativeEnvironment(Transform):
        name = "direct_native_environment"
        environment: Environment = Environment.from_pixi(tmp_path / "pixi.toml")

    Transform.phase_sizes.clear()
    with pytest.raises(ValueError, match="Native operations cannot declare"):
        run_operation(NativeEnvironment, inputs={"structure": [structure(1)]})
    assert Transform.phase_sizes == []
