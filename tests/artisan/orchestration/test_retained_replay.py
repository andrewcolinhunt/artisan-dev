"""Frozen whole-recipe replay uses new diagnostic ownership and authorized code."""

from __future__ import annotations

import importlib
import json
from pathlib import Path
from types import ModuleType

import polars as pl
import pytest
from fixtures.replay_operations import Increment, TwoIncrements
from fixtures.retained_acceptance import commit_receipt, open_committer

from artisan.composites.base.compiled import CompiledPlan
from artisan.composites.base.compiler import compile_definition
from artisan.errors import ArtisanError, StoreIntegrityError
from artisan.execution.composition import execute_compiled_plan
from artisan.execution.compute.local import LocalExecuteRouter
from artisan.execution.executor import Executor
from artisan.execution.lineage.graph import OccurrenceGraph
from artisan.execution.recording.retained_replay import (
    capture_replay_configuration,
    publish_replay_configuration,
    publish_replay_diagnostic,
    read_replay_configuration,
    read_replay_diagnostic,
)
from artisan.orchestration.engine.publication_runs import export_retained_runs
from artisan.orchestration.engine.retained_step_tracker import RetainedStepTracker
from artisan.orchestration.retained_replay import Definition, prepare_retained_replay
from artisan.schemas.artifact.metric import MetricArtifact
from artisan.schemas.enums import GroupByStrategy
from artisan.schemas.execution.assignment import (
    AssignmentAttempt,
    AssignmentIdentity,
    DeliveryIdentity,
    StagedDelivery,
    SuccessfulDelivery,
)
from artisan.schemas.execution.storage_config import StorageConfig
from artisan.schemas.orchestration.step_lifecycle import StepDisposition, StepStatus
from artisan.schemas.orchestration.step_result import StepResult
from artisan.schemas.orchestration.step_start_record import StepStartRecord
from artisan.storage._retained_publication import V2PublicationManifest
from artisan.storage.core.retained_reader import RetainedReader
from artisan.storage.io.admission import stage_unit_inputs
from artisan.storage.io.retained_commit import RetainedCommitter
from artisan.storage.io.retained_seal import stage_retained_result
from artisan.utils.command_supervisor import close_command_scope

type AcceptedFixture = tuple[RetainedReader, StagedDelivery]


@pytest.fixture
def accepted(tmp_path: Path) -> AcceptedFixture:
    return _accept_plan(tmp_path, compile_definition(TwoIncrements))


def _record_step(
    committer: RetainedCommitter,
    plan: CompiledPlan,
    *,
    step_run_id: str,
    step_number: int,
    software_digest: str,
    pipeline_run_id: str = "synthetic-pipeline",
    replay_of: str | None = None,
) -> RetainedStepTracker:
    tracker = RetainedStepTracker(committer, pipeline_run_id)
    tracker.create_attempt(
        StepStartRecord(
            step_run_id=step_run_id,
            step_number=step_number,
            step_name=plan.recipe.definition.name,
            operation_class=(
                f"{plan.recipe.definition.module}.{plan.recipe.definition.qualname}"
            ),
            params_json=plan.recipe.params_json,
            input_refs_json="{}",
            compute_backend="local",
            compute_options_json="{}",
            output_roles_json=json.dumps([o.role for o in plan.recipe.outputs]),
            output_types_json=json.dumps(
                {o.role: o.artifact_type for o in plan.recipe.outputs}
            ),
            replay_of_execution_run_id=replay_of,
        )
    )
    tracker.start_running(
        step_run_id,
        recipe=plan.recipe,
        software_digest=software_digest,
        total_units=1,
    )
    return tracker


def _accept_plan(tmp_path: Path, plan: CompiledPlan) -> AcceptedFixture:
    storage = StorageConfig()
    committer = open_committer(
        str(tmp_path / "store"), storage.filesystem(), storage, initialize=True
    )
    identity = AssignmentIdentity(step_run_id="a" * 32, unit_index=0)
    artifact = MetricArtifact.draft({"value": 3}, "source.json").finalize()
    graph = OccurrenceGraph(boundary_invocation=identity.assignment_id)
    graph.add_input("source", artifact)
    boundary = graph.project({}, {})
    attempt = AssignmentAttempt(
        assignment=identity,
        attempt=0,
        generation=0,
        recipe_digest=plan.recipe.digest,
        software_digest="b" * 64,
        input_context_digest=boundary.input_context_digest,
    )
    artifacts = {boundary.boundary_inputs[0].occurrences[0]: artifact}
    tracker = _record_step(
        committer,
        plan,
        step_run_id=identity.step_run_id,
        step_number=1,
        software_digest="b" * 64,
    )
    stage_unit_inputs(
        attempt,
        plan.recipe,
        boundary,
        artifacts,
        pipeline_run_id="synthetic-pipeline",
        step_number=1,
        admissions_root=str(tmp_path / "staging" / "admissions"),
        files_root=committer.files_root,
        fs=committer.fs,
    )
    with Executor() as executor:
        result = execute_compiled_plan(
            plan,
            {"source": [artifact]},
            executor,
            invocation_id=identity.assignment_id,
            execute_adapter=lambda *_: LocalExecuteRouter(),
            input_attribution=boundary.input_attribution,
        )
        assert close_command_scope()
        receipt = stage_retained_result(
            str(tmp_path / "staging"),
            SuccessfulDelivery(
                delivery=DeliveryIdentity.new(attempt),
                computation_complete=True,
                cleanup_complete=True,
                read_beyond_inputs=False,
            ),
            result.projection,
            result.retained_artifacts,
            pipeline_run_id="synthetic-pipeline",
            step_number=1,
            fs=committer.fs,
        )
    commit_receipt(committer, receipt)
    tracker.publish_terminal(
        identity.step_run_id,
        result=StepResult(
            step_name=plan.recipe.definition.name,
            step_number=1,
            status=StepStatus.SUCCEEDED,
            disposition=StepDisposition.EXECUTED,
            total_count=1,
            succeeded_count=1,
            failed_count=0,
            output_roles=frozenset(o.role for o in plan.recipe.outputs),
            output_types={o.role: o.artifact_type for o in plan.recipe.outputs},
            step_run_id=identity.step_run_id,
        ),
    )
    return RetainedReader(committer), receipt


def _registered(*definitions: Definition) -> dict[tuple[str, str], Definition]:
    return {
        (definition.__module__, definition.__qualname__): definition
        for definition in definitions
    }


def test_frozen_replay_runs_complete_recipe_with_new_diagnostic_owner(
    accepted: AcceptedFixture,
) -> None:
    reader, receipt = accepted
    configuration = capture_replay_configuration(receipt.delivery.delivery_id, {})
    publish_replay_configuration(
        configuration, delta_root=reader.committer.delta_root, fs=reader.committer.fs
    )
    replay = prepare_retained_replay(
        reader.committer,
        receipt.delivery.delivery_id,
        registered_definitions=_registered(TwoIncrements, Increment),
        runtime_replacements={},
    )
    assert replay.identity != receipt.delivery.attempt.assignment
    assert replay.source_unit_id == receipt.delivery.delivery_id
    assert replay.plan.recipe.digest == receipt.delivery.attempt.recipe_digest
    diagnostic = replay.validate_selection(reader.committer, "b" * 64)
    assert diagnostic.source_unit_id == receipt.delivery.delivery_id
    roles = replay.boundary.input_roles()
    assert replay.artifacts is not None
    inputs = {
        role: [replay.artifacts[address] for address in addresses]
        for role, addresses in roles.items()
    }
    with Executor() as executor:
        result = execute_compiled_plan(
            replay.plan,
            inputs,
            executor,
            invocation_id=replay.identity.assignment_id,
            execute_adapter=lambda *_: LocalExecuteRouter(),
            frozen_context=replay.boundary.frozen_context,
            input_attribution=replay.boundary.input_attribution,
            expected_input_context_digest=replay.boundary.input_context_digest,
        )
    assert result.result.artifacts["metrics"][0].values == {"value": 5}


def test_replay_requires_exact_runtime_capture_and_never_persists_values(
    accepted: AcceptedFixture,
) -> None:
    reader, receipt = accepted
    configuration = capture_replay_configuration(
        receipt.delivery.delivery_id, {"TOKEN": "synthetic-private"}
    )
    publish_replay_configuration(
        configuration, delta_root=reader.committer.delta_root, fs=reader.committer.fs
    )
    assert "synthetic-private" not in configuration.model_dump_json()
    assert (
        read_replay_configuration(
            receipt.delivery.delivery_id,
            delta_root=reader.committer.delta_root,
            fs=reader.committer.fs,
        )
        == configuration
    )
    with pytest.raises(ArtisanError, match="replacement"):
        prepare_retained_replay(
            reader.committer,
            receipt.delivery.delivery_id,
            registered_definitions=_registered(TwoIncrements, Increment),
            runtime_replacements={},
        )
    replay = prepare_retained_replay(
        reader.committer,
        receipt.delivery.delivery_id,
        registered_definitions=_registered(TwoIncrements, Increment),
        runtime_replacements={"TOKEN": "replacement"},
    )
    assert replay.runtime_env == {"TOKEN": "replacement"}


def test_runtime_capture_is_bound_to_the_exact_unit(
    accepted: AcceptedFixture,
) -> None:
    reader, receipt = accepted
    unit_id = receipt.delivery.delivery_id
    configuration = capture_replay_configuration(unit_id, {})
    publish_replay_configuration(
        configuration, delta_root=reader.committer.delta_root, fs=reader.committer.fs
    )
    corrupted = configuration.model_copy(update={"unit_id": "0" * 32})
    path = (
        f"{reader.committer.delta_root}/_artisan/diagnostics/replay/"
        f"{unit_id}/configuration.json"
    )
    reader.committer.fs.pipe_file(path, corrupted.model_dump_json().encode())
    with pytest.raises(StoreIntegrityError, match="another unit"):
        read_replay_configuration(
            unit_id,
            delta_root=reader.committer.delta_root,
            fs=reader.committer.fs,
        )
    with pytest.raises(StoreIntegrityError, match="another unit"):
        prepare_retained_replay(
            reader.committer,
            unit_id,
            registered_definitions=_registered(TwoIncrements, Increment),
            runtime_replacements={},
        )


def test_missing_configuration_is_unavailable_not_empty(
    accepted: AcceptedFixture,
) -> None:
    reader, receipt = accepted
    configuration = read_replay_configuration(
        receipt.delivery.delivery_id,
        delta_root=reader.committer.delta_root,
        fs=reader.committer.fs,
    )
    assert configuration.status == "unavailable"
    with pytest.raises(ArtisanError, match="unavailable"):
        prepare_retained_replay(
            reader.committer,
            receipt.delivery.delivery_id,
            registered_definitions=_registered(TwoIncrements, Increment),
            runtime_replacements={},
        )


@pytest.mark.parametrize("definitions", [(), (TwoIncrements,)])
def test_root_and_nested_definitions_resolve_from_active_registry_without_import(
    accepted: AcceptedFixture,
    monkeypatch: pytest.MonkeyPatch,
    definitions: tuple[Definition, ...],
) -> None:
    reader, receipt = accepted
    publish_replay_configuration(
        capture_replay_configuration(receipt.delivery.delivery_id, {}),
        delta_root=reader.committer.delta_root,
        fs=reader.committer.fs,
    )
    imported = []
    original = importlib.import_module

    def record(name: str, package: str | None = None) -> ModuleType:
        imported.append(name)
        return original(name, package)

    monkeypatch.setattr(importlib, "import_module", record)
    prepared = prepare_retained_replay(
        reader.committer,
        receipt.delivery.delivery_id,
        registered_definitions=_registered(*definitions),
        runtime_replacements={},
    )
    assert prepared.plan.definition is TwoIncrements
    assert all(call.plan.definition is Increment for call in prepared.plan.calls)
    assert "fixtures.replay_operations" not in imported


def test_root_and_nested_definitions_fall_back_to_dynamic_import_and_reject_unresolvable(
    accepted: AcceptedFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from artisan.composites.base.composite_definition import CompositeDefinition
    from artisan.operations.base.operation_definition import OperationDefinition

    reader, receipt = accepted
    publish_replay_configuration(
        capture_replay_configuration(receipt.delivery.delivery_id, {}),
        delta_root=reader.committer.delta_root,
        fs=reader.committer.fs,
    )
    monkeypatch.delitem(CompositeDefinition._registry, TwoIncrements.name)
    monkeypatch.delitem(OperationDefinition._registry, Increment.name)

    prepared = prepare_retained_replay(
        reader.committer,
        receipt.delivery.delivery_id,
        registered_definitions={},
        runtime_replacements={},
    )
    assert prepared.plan.definition is TwoIncrements
    assert all(call.plan.definition is Increment for call in prepared.plan.calls)

    from artisan.registry import resolve

    def fail_resolve(target: str) -> Definition:
        msg = f"Cannot import {target}"
        raise ModuleNotFoundError(msg)

    monkeypatch.setattr(resolve, "resolve_definition", fail_resolve)
    with pytest.raises(ArtisanError, match="could not be resolved") as caught:
        prepare_retained_replay(
            reader.committer,
            receipt.delivery.delivery_id,
            registered_definitions={},
            runtime_replacements={},
        )
    assert caught.value.code == "replay_dependency_unavailable"
    assert caught.value.envelope.hint is not None
    assert TwoIncrements.__module__.split(".")[0] in caught.value.envelope.hint
    assert "--worker-manifest" in caught.value.envelope.hint
    assert "--allow-code-change" in caught.value.envelope.hint

    # Safe diagnostic metadata enriches the hint while corrupt diagnostics never mask the error
    from datetime import UTC, datetime

    from artisan.execution.recording.delivery_diagnostics import (
        publish_delivery_diagnostics,
    )
    from artisan.schemas.execution.command_record import (
        CommandEnvironment,
        CommandRecord,
        CommandRecording,
    )
    from artisan.schemas.execution.delivery_diagnostics import (
        DeliveryDiagnostics,
        ExecutionResourcesObservation,
        InvocationDiagnostic,
    )

    diag = DeliveryDiagnostics(
        delivery=receipt.delivery,
        timestamp_start=datetime(2027, 1, 1, tzinfo=UTC),
        outcome="success",
        cleanup="closed",
        duration_seconds=0.5,
        invocations=(
            InvocationDiagnostic(
                invocation_id="inv-hint",
                call_path=(),
                operation_name=TwoIncrements.name,
                operation_version=TwoIncrements.version,
                succeeded=True,
                cleanup="closed",
                duration_seconds=0.5,
                timings={},
                command_recording=CommandRecording(
                    status="complete",
                    commands=[
                        CommandRecord(
                            invocation=0,
                            sequence=0,
                            location="local",
                            requested_argv=["tool"],
                            argv=["/usr/bin/tool"],
                            cwd="/work",
                            tool=None,
                            environment=CommandEnvironment(
                                type="pixi",
                                identity={
                                    "pixi_environment": "gpu-env",
                                    "manifest_path": "/repo/pixi.toml",
                                },
                                variable_names=["SECRET_TOKEN"],
                            ),
                            outcome="succeeded",
                            returncode=0,
                            redacted_fields=[],
                            required_environment=[],
                            launch_seconds=0.01,
                        )
                    ],
                    missing_invocations=[],
                    omitted_commands=0,
                    omitted_missing_invocations=0,
                    unavailable_reason=None,
                ),
                tool_output=None,
                phase=None,
                error=None,
            ),
        ),
        omitted_invocations=0,
        phase=None,
        call_path=(),
        error=None,
        execution_resources=ExecutionResourcesObservation(
            provider="modal",
            milli_cpu=1000,
            memory_mb=2048,
            gpu_count=1,
            gpu_type="A10G",
            timeout_seconds=300,
            image_id="im-xyz789",
        ),
    )
    publish_delivery_diagnostics(
        diag,
        delta_root=reader.committer.delta_root,
        fs=reader.committer.fs,
    )
    with pytest.raises(ArtisanError, match="could not be resolved") as enriched:
        prepare_retained_replay(
            reader.committer,
            receipt.delivery.delivery_id,
            registered_definitions={},
            runtime_replacements={},
        )
    hint = enriched.value.envelope.hint or ""
    assert "pixi_environment=gpu-env" in hint
    assert "manifest_path=/repo/pixi.toml" in hint
    assert "gpu_type=A10G" in hint
    assert "image_id=im-xyz789" in hint
    assert "SECRET_TOKEN" not in hint

    # Corrupt diagnostics reader must never mask the import error
    import artisan.orchestration.retained_replay as rr_mod

    monkeypatch.setattr(
        rr_mod,
        "read_unit_diagnostics",
        lambda *_a, **_kw: (_ for _ in ()).throw(RuntimeError("corrupt diag")),
    )
    with pytest.raises(ArtisanError, match="could not be resolved") as tolerant:
        prepare_retained_replay(
            reader.committer,
            receipt.delivery.delivery_id,
            registered_definitions={},
            runtime_replacements={},
        )
    assert tolerant.value.code == "replay_dependency_unavailable"
    assert tolerant.value.envelope.hint is not None


def test_caller_override_takes_precedence_over_active_registry(
    accepted: AcceptedFixture,
) -> None:
    reader, receipt = accepted
    publish_replay_configuration(
        capture_replay_configuration(receipt.delivery.delivery_id, {}),
        delta_root=reader.committer.delta_root,
        fs=reader.committer.fs,
    )

    class _OverrideIncrement(Increment):
        name = "retained_replay_increment_override"
        version = "9.9.9"

    with pytest.raises(
        ArtisanError, match="differs from resolved definition"
    ) as caught:
        prepare_retained_replay(
            reader.committer,
            receipt.delivery.delivery_id,
            registered_definitions={
                (Increment.__module__, Increment.__qualname__): _OverrideIncrement
            },
            runtime_replacements={},
        )
    assert caught.value.code == "replay_dependency_unavailable"


def test_changed_software_requires_explicit_diagnostic_selection(
    accepted: AcceptedFixture,
) -> None:
    reader, receipt = accepted
    publish_replay_configuration(
        capture_replay_configuration(receipt.delivery.delivery_id, {}),
        delta_root=reader.committer.delta_root,
        fs=reader.committer.fs,
    )
    options = {
        "registered_definitions": _registered(TwoIncrements, Increment),
        "runtime_replacements": {},
    }
    strict = prepare_retained_replay(
        reader.committer, receipt.delivery.delivery_id, **options
    )
    with pytest.raises(ArtisanError, match="changed") as code_changed:
        strict.validate_selection(reader.committer, "c" * 64)
    assert code_changed.value.envelope.hint is not None
    assert "--allow-code-change" in code_changed.value.envelope.hint
    changed = prepare_retained_replay(
        reader.committer,
        receipt.delivery.delivery_id,
        allow_code_change=True,
        **options,
    )
    diagnostic = changed.validate_selection(reader.committer, "c" * 64)
    assert diagnostic.source_software_digest == "b" * 64
    assert diagnostic.selected_software_digest == "c" * 64


def test_strict_parameter_types_restore_in_json_mode() -> None:
    from artisan.orchestration.retained_replay import _registered_plan

    original = compile_definition(Increment, params=Increment.Params(increments=(2, 3)))
    restored = _registered_plan(original.recipe, _registered(Increment))
    assert restored.recipe == original.recipe
    assert restored.instantiate().params.increments == (2, 3)


def test_changed_nested_code_requires_explicit_selection(
    accepted: AcceptedFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    reader, receipt = accepted
    monkeypatch.setattr(Increment, "version", "2.0.0")
    configuration = capture_replay_configuration(receipt.delivery.delivery_id, {})
    publish_replay_configuration(
        configuration, delta_root=reader.committer.delta_root, fs=reader.committer.fs
    )
    options = {
        "registered_definitions": _registered(TwoIncrements, Increment),
        "runtime_replacements": {},
    }
    with pytest.raises(ArtisanError, match="changed"):
        prepare_retained_replay(
            reader.committer, receipt.delivery.delivery_id, **options
        )
    replay = prepare_retained_replay(
        reader.committer,
        receipt.delivery.delivery_id,
        allow_code_change=True,
        **options,
    )
    assert replay.plan.recipe.digest != receipt.delivery.attempt.recipe_digest
    diagnostic = replay.validate_selection(reader.committer, "c" * 64)
    assert diagnostic.selected_recipe_digest == replay.plan.recipe.digest
    assert diagnostic.source_recipe_digest == receipt.delivery.attempt.recipe_digest


def test_replay_restores_root_batch_and_grouping_without_replacing_nested_defaults(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    plan = compile_definition(
        TwoIncrements,
        group_by=GroupByStrategy.ZIP,
        batch_strategy={"artifacts_per_unit": 4, "max_artifacts_per_unit": None},
    )
    reader, receipt = _accept_plan(tmp_path, plan)
    configuration = capture_replay_configuration(receipt.delivery.delivery_id, {})
    publish_replay_configuration(
        configuration, delta_root=reader.committer.delta_root, fs=reader.committer.fs
    )
    options = {
        "registered_definitions": _registered(TwoIncrements, Increment),
        "runtime_replacements": {},
    }
    replay = prepare_retained_replay(
        reader.committer, receipt.delivery.delivery_id, **options
    )
    assert replay.plan.recipe == plan.recipe
    assert replay.plan.recipe.policy.artifacts_per_unit == 4
    assert replay.plan.calls[0].plan.recipe.policy.artifacts_per_unit == 1
    defaults = Increment.model_fields["batch_strategy"].default
    monkeypatch.setattr(defaults, "artifacts_per_unit", 2)
    with pytest.raises(ArtisanError, match="changed"):
        prepare_retained_replay(
            reader.committer, receipt.delivery.delivery_id, **options
        )
    changed = prepare_retained_replay(
        reader.committer,
        receipt.delivery.delivery_id,
        allow_code_change=True,
        **options,
    )
    assert changed.plan.recipe.policy.artifacts_per_unit == 4
    assert changed.plan.calls[0].plan.recipe.policy.artifacts_per_unit == 2


@pytest.mark.parametrize(
    "changed_field", ["per_artifact_dispatch", "run_function_as_command"]
)
def test_changed_root_execution_requires_explicit_replay_selection(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    changed_field: str,
) -> None:
    plan = compile_definition(Increment, batch_strategy={"artifacts_per_unit": 3})
    reader, receipt = _accept_plan(tmp_path, plan)
    monkeypatch.setattr(
        Increment, changed_field, changed_field == "run_function_as_command"
    )
    options = {
        "registered_definitions": _registered(Increment),
        "runtime_replacements": {},
    }
    configuration = capture_replay_configuration(receipt.delivery.delivery_id, {})
    publish_replay_configuration(
        configuration, delta_root=reader.committer.delta_root, fs=reader.committer.fs
    )
    with pytest.raises(ArtisanError, match="changed"):
        prepare_retained_replay(
            reader.committer, receipt.delivery.delivery_id, **options
        )
    replay = prepare_retained_replay(
        reader.committer,
        receipt.delivery.delivery_id,
        allow_code_change=True,
        **options,
    )
    if changed_field == "per_artifact_dispatch":
        assert not replay.plan.recipe.policy.per_artifact_dispatch
    else:
        assert replay.plan.recipe.execution.mode == "python_adapter"
    assert replay.plan.recipe.policy.artifacts_per_unit == 3
    replay.plan.instantiate()


def test_diagnostic_publication_preserves_diagnostic_owner_and_cache_exclusion(
    accepted: AcceptedFixture, tmp_path: Path
) -> None:
    reader, source = accepted
    committer = reader.committer
    publish_replay_configuration(
        capture_replay_configuration(source.delivery.delivery_id, {}),
        delta_root=committer.delta_root,
        fs=committer.fs,
    )
    replay = prepare_retained_replay(
        reader.committer,
        source.delivery.delivery_id,
        registered_definitions=_registered(TwoIncrements, Increment),
        runtime_replacements={},
    )
    diagnostic = replay.validate_selection(committer, "b" * 64)
    attempt = AssignmentAttempt(
        assignment=replay.identity,
        attempt=0,
        generation=0,
        recipe_digest=replay.plan.recipe.digest,
        software_digest="b" * 64,
        input_context_digest=replay.boundary.input_context_digest,
        replay_of_execution_run_id=replay.source_unit_id,
    )
    tracker = _record_step(
        committer,
        replay.plan,
        step_run_id=replay.identity.step_run_id,
        step_number=2,
        software_digest="b" * 64,
        pipeline_run_id="diagnostic-run",
        replay_of=replay.source_unit_id,
    )
    assert replay.artifacts is not None
    stage_unit_inputs(
        attempt,
        replay.plan.recipe,
        replay.boundary,
        replay.artifacts,
        pipeline_run_id="diagnostic-run",
        step_number=2,
        admissions_root=str(tmp_path / "diagnostic" / "admissions"),
        files_root=committer.files_root,
        fs=committer.fs,
    )
    inputs = {
        role: [replay.artifacts[address] for address in addresses]
        for role, addresses in replay.boundary.input_roles().items()
    }
    with Executor() as executor:
        result = execute_compiled_plan(
            replay.plan,
            inputs,
            executor,
            invocation_id=replay.identity.assignment_id,
            execute_adapter=lambda *_: LocalExecuteRouter(),
            input_attribution=replay.boundary.input_attribution,
            frozen_context=replay.boundary.frozen_context,
        )
        assert close_command_scope()
        receipt = stage_retained_result(
            str(tmp_path / "diagnostic"),
            SuccessfulDelivery(
                delivery=DeliveryIdentity.new(attempt),
                computation_complete=True,
                cleanup_complete=True,
                read_beyond_inputs=False,
            ),
            result.projection,
            result.retained_artifacts,
            pipeline_run_id="diagnostic-run",
            step_number=2,
            fs=committer.fs,
        )
    commit_receipt(committer, receipt)
    tracker.publish_terminal(
        replay.identity.step_run_id,
        result=StepResult(
            step_name=replay.plan.recipe.definition.name,
            step_number=2,
            status=StepStatus.SUCCEEDED,
            disposition=StepDisposition.EXECUTED,
            total_count=1,
            succeeded_count=1,
            failed_count=0,
            output_roles=frozenset(o.role for o in replay.plan.recipe.outputs),
            output_types={o.role: o.artifact_type for o in replay.plan.recipe.outputs},
            step_run_id=replay.identity.step_run_id,
        ),
    )
    publish_replay_diagnostic(
        receipt, diagnostic, delta_root=committer.delta_root, fs=committer.fs
    )
    assert (
        read_replay_diagnostic(
            receipt.delivery.delivery_id,
            delta_root=committer.delta_root,
            fs=committer.fs,
        )
        == diagnostic
    )
    inspection = export_retained_runs(reader, tmp_path / "inspection", redact=[])
    manifest = inspection.metadata()
    assert isinstance(manifest, V2PublicationManifest)
    units = pl.read_parquet(inspection.directory / manifest.units.filename)
    ordinary = units.filter(pl.col("replay_of_unit_id").is_null())
    assert ordinary["unit_id"].to_list() == [source.delivery.delivery_id]
    assert units.height == 2
    replayed_row = units.filter(pl.col("unit_id") == receipt.delivery.delivery_id).row(
        0, named=True
    )
    assert replayed_row["replay_of_unit_id"] == source.delivery.delivery_id


def test_replay_rebinds_semantic_references_separately_from_empty_association_capture() -> (
    None
):
    from artisan.orchestration.retained_replay import _rebind_inputs
    from artisan.schemas.artifact.execution_config import ExecutionConfigArtifact
    from artisan.schemas.provenance.occurrence import OccurrenceAddress
    from artisan.schemas.provenance.projection import (
        BoundaryInputAttribution,
        BoundaryProjection,
        FrozenAssociation,
        FrozenBoundaryContext,
        FrozenReferences,
        ProjectedOccurrence,
        RoleOccurrences,
    )

    structure = MetricArtifact.draft({"value": 3}, "source.json").finalize()
    configuration = ExecutionConfigArtifact.draft(
        {"input": {"$artifact": structure.artifact_id}}, "config.json"
    ).finalize()
    source = OccurrenceAddress(invocation_id="original", role="config", index=0)
    member = OccurrenceAddress(
        invocation_id="original/context", role="retained", index=0
    )
    artifacts = {source: configuration, member: structure}
    boundary = BoundaryProjection(
        boundary_inputs=(RoleOccurrences(role="config", occurrences=(source,)),),
        input_attribution=tuple(
            BoundaryInputAttribution(boundary=address, producer=None)
            for address in artifacts
        ),
        occurrences=tuple(
            ProjectedOccurrence(
                address=address,
                artifact_id=artifact.artifact_id,
                artifact_type=artifact.artifact_type,
            )
            for address, artifact in artifacts.items()
        ),
        exports=(),
        frozen_context=FrozenBoundaryContext(
            associations=(
                FrozenAssociation(primary=source, artifact_type="metric", members=()),
            ),
            references=(
                FrozenReferences(
                    source=source, members=(member,), direct_parents=(member,)
                ),
            ),
        ),
    )
    rebound, recovered = _rebind_inputs(boundary, artifacts, "diagnostic")
    assert recovered is not None
    new_source = rebound.input_roles()["config"][0]
    reference = rebound.frozen_context.reference_capture(new_source)
    assert new_source.invocation_id == "diagnostic"
    assert reference.members == reference.direct_parents
    assert recovered[reference.members[0]] is structure
    assert reference.members[0] != member
    assert rebound.frozen_context.associated(new_source, "metric") == ()
    assert rebound.input_context_digest != boundary.input_context_digest
