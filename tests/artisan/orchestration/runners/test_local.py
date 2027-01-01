"""Local preparation is explicit; dispatch retains exact pack ownership."""

from __future__ import annotations

from functools import partial
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from fixtures.composition_operations import Transform

from artisan.composites.base.compiler import compile_definition
from artisan.composites.examples import GenerateAndScore
from artisan.execution.admitted_worker import execute_staged_assignment
from artisan.execution.assignment_transport import (
    AdmittedAssignment,
    AssignmentDispatch,
    WorkerExecutionContext,
)
from artisan.execution.environments.requirements import ToolEnvironmentSelection
from artisan.execution.local_packing import LocalPackStartupError
from artisan.operations.curator.merge import Merge
from artisan.operations.examples import DataGenerator
from artisan.orchestration.engine.pipeline_submission import freeze_submission
from artisan.orchestration.runners.assignment import AssignmentLaunchError
from artisan.orchestration.runners.local import LocalRunner
from artisan.schemas.execution.admission import AdmissionReference
from artisan.schemas.execution.assignment import AssignmentAttempt, AssignmentIdentity
from artisan.schemas.operation_config.environment import Environment
from artisan.schemas.operation_config.runner_resources import RunnerResources
from artisan.schemas.orchestration.step_lifecycle import (
    CancellationAcknowledgement,
    CancellationStatus,
)
from artisan.utils.command_supervisor import OwnershipOutcome

MODULE = "artisan.orchestration.runners.local"


class ResourceTransform(Transform):
    name = "local_prepare_resource_transform"
    runner_resources: RunnerResources = RunnerResources(cpus=4, memory_gb=16)


class ResourceComposite(GenerateAndScore):
    name = "local_prepare_resource_composite"
    runner_resources: RunnerResources = RunnerResources(cpus=4, memory_gb=16)


class ResourceMerge(Merge):
    name = "local_prepare_resource_merge"
    runner_resources: RunnerResources = RunnerResources(cpus=4, memory_gb=16)


def _runner(tmp_path: Path, **kwargs: object) -> LocalRunner:
    return LocalRunner(
        Environment.from_pixi(tmp_path / "pixi.toml", name="worker"),
        tmp_path / "cache",
        **kwargs,
    )


def _resources(**kwargs: object) -> RunnerResources:
    return RunnerResources(cpus=1, memory_gb=4, gpus=0, **kwargs)


@pytest.mark.parametrize(
    "definition", [ResourceTransform, ResourceComposite, ResourceMerge]
)
@pytest.mark.parametrize("override", [None, RunnerResources(memory_gb=32)])
def test_prepare_uses_the_same_resource_defaults_and_patch_as_submission(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    definition: type[ResourceTransform] | type[ResourceComposite] | type[ResourceMerge],
    override: RunnerResources | None,
) -> None:
    runner = LocalRunner(cache_root=tmp_path)
    resolve = Mock()
    monkeypatch.setattr(LocalRunner, "_resolve_prepared", resolve)
    expected = freeze_submission(definition, runner_resources=override).resources
    runner.prepare(definition, runner_resources=override)
    selected = resolve.call_args.args[1]
    assert selected == expected
    assert selected.cpus == 4
    selected.memory_gb = 99
    assert definition().runner_resources.memory_gb == 16
    if override is not None:
        assert override.memory_gb == 32


def test_constructor_is_declaration_only_and_resource_rejection_precedes_lookup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for function in (
        "prepare_native_environment",
        "lookup_native_environment",
        "prepare_worker_qualification",
    ):
        monkeypatch.setattr(
            f"{MODULE}.{function}",
            lambda *_args, **_kwargs: pytest.fail(
                "Declaration or unsupported request accessed software"
            ),
        )
    runner = _runner(tmp_path)
    assert not runner.cache_root.exists()
    plan = compile_definition(Transform)
    monkeypatch.setenv("CUDA_VISIBLE_DEVICES", "")
    with pytest.raises(ValueError, match="GPUs are hidden"):
        runner.resolve(plan, RunnerResources(cpus=1, memory_gb=4, gpus=1))
    with pytest.raises(ValueError, match="provider-specific"):
        runner.resolve(plan, _resources(extra={"partition": "gpu"}))


@pytest.mark.parametrize("observed", [False, True])
def test_resolve_binds_requested_gpu_before_worker_or_tool_launch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, observed: bool
) -> None:
    runner = LocalRunner(cache_root=tmp_path) if observed else _runner(tmp_path)
    allocation, worker = object(), object()
    capture, bind = Mock(return_value=allocation), Mock()
    monkeypatch.setattr(f"{MODULE}.capture_native_gpu", capture)
    monkeypatch.setattr(f"{MODULE}.bind_local_software", bind)
    monkeypatch.setattr(f"{MODULE}.lookup_native_environment", lambda *a, **kw: worker)
    monkeypatch.setattr(
        f"{MODULE}.lookup_worker_qualification", lambda *a, **kw: worker
    )
    monkeypatch.setattr(f"{MODULE}.qualify_observed_worker", lambda *a, **kw: worker)
    for name in ("controller_worker_sources", "observed_controller_sources"):
        monkeypatch.setattr(f"{MODULE}.{name}", lambda *a, **kw: ((), {}))
    runner.resolve(compile_definition(Transform), RunnerResources(gpus=2))
    capture.assert_called_once_with(2)
    assert bind.call_args.kwargs["native_gpu"] is allocation


def test_prepare_removes_unused_environments_after_everything_is_resolved(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runner = LocalRunner(cache_root=tmp_path)
    events: list[object] = []
    monkeypatch.setattr(
        LocalRunner, "_resolve_prepared", lambda *_, **__: events.append("resolve")
    )
    monkeypatch.setattr(f"{MODULE}.remove_unused_environments", events.append)
    runner.prepare(Transform)
    runner.prepare(Merge)
    assert events == ["resolve", runner.cache_root] * 2


def test_prepare_deduplicates_tool_sources_and_qualifies_worker_explicitly(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runner = _runner(tmp_path)
    tool = Environment.from_pixi(tmp_path / "pixi.toml", name="tool")
    selections = tuple(
        ToolEnvironmentSelection((name,), "command", declaration)
        for name, declaration in [
            ("first", tool),
            ("second", tool),
            ("inherited", None),
            ("worker", runner.environment),
        ]
    )
    prepared = []
    worker = object()
    qualified_worker = object()
    tool_target = object()

    def fake_prepare_native(declaration: Environment, **kwargs: object) -> object:
        prepared.append(declaration)
        return worker if declaration == runner.environment else tool_target

    monkeypatch.setattr(f"{MODULE}.select_tool_environments", lambda _: selections)
    monkeypatch.setattr(f"{MODULE}.prepare_native_environment", fake_prepare_native)
    monkeypatch.setattr(
        f"{MODULE}.lookup_native_environment",
        lambda *_a, **_kw: pytest.fail("prepare() should reuse prepared targets"),
    )
    monkeypatch.setattr(
        f"{MODULE}.controller_worker_sources", lambda *_, **kw: (("application",), {})
    )
    monkeypatch.setattr(
        f"{MODULE}.observed_controller_sources", lambda *_, **kw: (("application",), {})
    )
    qualification = Mock(return_value=qualified_worker)
    monkeypatch.setattr(f"{MODULE}.prepare_worker_qualification", qualification)
    resolved = Mock()
    monkeypatch.setattr(LocalRunner, "_resolve_prepared", resolved)
    runner.prepare(Transform, params={"add": 9})
    assert prepared == [runner.environment, tool]
    qualification.assert_called_once()
    resolved.assert_called_once()
    assert resolved.call_args.kwargs["prepared_worker"] is qualified_worker
    assert resolved.call_args.kwargs["prepared_tools"] == {
        tool: tool_target,
        runner.environment: worker,
    }
    assert not runner.cache_root.exists()


def test_container_builder_requirements_reject_before_any_preparation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runner = _runner(tmp_path, tool_backend="docker")
    monkeypatch.setattr(
        f"{MODULE}.select_tool_environments",
        lambda _: (ToolEnvironmentSelection((), "command", runner.environment),),
    )
    monkeypatch.setattr(
        f"{MODULE}.prepare_native_environment",
        lambda *_args, **_kwargs: pytest.fail(
            "Invalid builder request installed a worker"
        ),
    )
    with pytest.raises(ValueError, match="explicit local Docker"):
        runner.prepare(Transform)


def test_resolve_uses_only_existing_target_and_selected_qualification(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runner = _runner(tmp_path)
    raw, qualified, bound = object(), object(), object()
    for function in (
        "prepare_native_environment",
        "prepare_worker_qualification",
        "prepare_oci_environment",
        "prepare_sif_environment",
    ):
        monkeypatch.setattr(
            f"{MODULE}.{function}",
            lambda *_args, **_kwargs: pytest.fail("Resolve provisioned software"),
        )
    lookup = Mock(return_value=raw)
    qualification = Mock(return_value=qualified)
    binding = Mock(return_value=bound)
    monkeypatch.setattr(f"{MODULE}.lookup_native_environment", lookup)
    monkeypatch.setattr(
        f"{MODULE}.controller_worker_sources", lambda *_, **kw: (("application",), {})
    )
    monkeypatch.setattr(
        f"{MODULE}.observed_controller_sources", lambda *_, **kw: (("application",), {})
    )
    monkeypatch.setattr(f"{MODULE}.lookup_worker_qualification", qualification)
    monkeypatch.setattr(f"{MODULE}.bind_local_software", binding)
    plan = compile_definition(Transform)
    assert runner.resolve(plan, _resources()) is bound
    lookup.assert_called_once_with(runner.environment, cache_root=runner.cache_root)
    qualification.assert_called_once_with(raw, ("application",))
    assert binding.call_args.args == (plan, qualified)


def test_default_constructor_observes_nothing_and_resolve_never_provisions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for function in (
        "prepare_native_environment",
        "lookup_native_environment",
        "prepare_worker_qualification",
        "lookup_worker_qualification",
    ):
        monkeypatch.setattr(
            f"{MODULE}.{function}",
            lambda *args, **kwargs: pytest.fail(
                "Observed worker accessed prepared worker software"
            ),
        )
    sources = Mock(return_value=(("application",), {}))
    worker = object()
    qualify = Mock(return_value=worker)
    bound = object()
    binding = Mock(return_value=bound)
    monkeypatch.setattr(f"{MODULE}.observed_controller_sources", sources)
    monkeypatch.setattr(f"{MODULE}.qualify_observed_worker", qualify)
    monkeypatch.setattr(f"{MODULE}.bind_local_software", binding)
    runner = LocalRunner(cache_root=tmp_path / "cache")
    sources.assert_not_called()
    qualify.assert_not_called()
    assert runner.environment is None
    plan = compile_definition(Transform)
    assert runner.resolve(plan, _resources()) is bound
    qualify.assert_called_once_with(("application",))
    assert binding.call_args.args == (plan, worker)
    assert not runner.cache_root.exists()


def _admissions() -> tuple[AdmittedAssignment, ...]:
    plan = compile_definition(Transform)
    return tuple(
        AdmittedAssignment(
            plan,
            AdmissionReference(
                attempt=AssignmentAttempt(
                    assignment=AssignmentIdentity(
                        step_run_id="a" * 32, unit_index=index
                    ),
                    attempt=0,
                    generation=0,
                    recipe_digest=plan.recipe.digest,
                    software_digest="c" * 64,
                    input_context_digest="b" * 32,
                ),
                record_digest="d" * 32,
            ),
        )
        for index in range(2)
    )


@pytest.mark.parametrize(
    "outcome", [None, "closed", "unknown", "done-error", "cancel-error"]
)
def test_launch_submits_one_exact_pack_and_retains_startup_evidence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, outcome: str | None
) -> None:
    runner = _runner(tmp_path)
    software = SimpleNamespace(
        worker=object(),
        compatibility=SimpleNamespace(packages=(SimpleNamespace(name="application"),)),
        software_digest="c" * 64,
        application_modules=(),
    )
    monkeypatch.setattr(f"{MODULE}.PreparedLocalBindings", SimpleNamespace)
    verified = Mock()
    monkeypatch.setattr(f"{MODULE}.verify_assignment", verified)
    monkeypatch.setattr(
        f"{MODULE}.controller_worker_sources", lambda *_, **kw: (("application",), {})
    )
    monkeypatch.setattr(
        f"{MODULE}.observed_controller_sources", lambda *_, **kw: (("application",), {})
    )
    monkeypatch.setattr(
        f"{MODULE}.verify_runtime_compatibility", lambda *_args, **_kwargs: None
    )
    handle = Mock()
    handle.done.return_value = True
    handle.cancel.return_value = CancellationAcknowledgement(
        CancellationStatus.CONFIRMED
    )
    launch = Mock(return_value=(handle, handle))
    owner = Mock()
    if outcome is not None:
        if outcome == "done-error":
            handle.done.side_effect = RuntimeError("Owner polling failed")
        elif outcome == "cancel-error":
            handle.cancel.side_effect = RuntimeError("Cancellation reporting failed")
        transport_state = "unknown" if outcome == "unknown" else "closed"
        launch.side_effect = LocalPackStartupError(
            (handle,), (OwnershipOutcome(transport_state),), (owner,)
        )
    monkeypatch.setattr(f"{MODULE}.launch_local_assignments", launch)
    assignments = _admissions()
    dispatch = AssignmentDispatch(
        tmp_path / "store" / "_artisan" / "admissions",
        tmp_path / "files",
        tmp_path / "staging",
        tmp_path / "workers",
        {"SELECTED": "literal value"},
    )
    if outcome is None:
        assert runner.launch(assignments, software=software, dispatch=dispatch) == (
            handle,
            handle,
        )
    else:
        with pytest.raises(AssignmentLaunchError) as raised:
            runner.launch(assignments, software=software, dispatch=dispatch)
        assert raised.value.handles == (handle,)
        assert raised.value.worker_owners == (owner,)
        assert raised.value.cancellation.status == (
            CancellationStatus.CONFIRMED
            if outcome == "closed"
            else CancellationStatus.UNKNOWN
        )
    assert verified.call_count == 2
    launch.assert_called_once()
    assert launch.call_args.kwargs["units_per_worker"] == 2
    requests = launch.call_args.args[0]
    assert tuple(request.assignment for request in requests) == assignments
    assert all(
        request.worker_call.func is execute_staged_assignment
        and request.worker_call.args
        == (
            request.assignment,
            software,
            WorkerExecutionContext.from_dispatch(request.assignment, dispatch),
        )
        and request.runtime_env is dispatch.runtime_env
        and request.preserve_working == dispatch.preserve_working
        for request in requests
    )


@pytest.mark.parametrize("mismatched", [False, True])
def test_launch_uses_resolved_application_selection_without_reopening_sources(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, mismatched: bool
) -> None:
    modules = ("selected_application",)
    software = SimpleNamespace(compatibility=object(), application_modules=modules)
    monkeypatch.setattr(f"{MODULE}.PreparedLocalBindings", SimpleNamespace)
    monkeypatch.setattr(f"{MODULE}.verify_runtime_compatibility", lambda *_: None)
    monkeypatch.setattr(f"{MODULE}.verify_assignment", lambda *_: None)
    monkeypatch.setattr(
        "artisan.execution.application_bootstrap.observed_editable_sources",
        lambda *_args: pytest.fail("Launch reopened controller sources"),
    )
    runner = _runner(tmp_path)
    handle = Mock()
    dispatch = AssignmentDispatch(
        tmp_path / "store" / "_artisan" / "admissions",
        tmp_path / "files",
        tmp_path / "staging",
        tmp_path / "workers",
        application_modules=() if mismatched else modules,
    )
    launch = Mock(return_value=(handle,))
    monkeypatch.setattr(f"{MODULE}.launch_local_assignments", launch)
    execute = partial(
        runner.launch, _admissions(), software=software, dispatch=dispatch
    )
    if mismatched:
        with pytest.raises(ValueError, match="qualified software selection"):
            execute()
        launch.assert_not_called()
    else:
        assert execute() == (handle,)
        launch.assert_called_once()


def test_resolver_uses_trusted_provider_roots(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    class SDK:
        pass

    class Provider(LocalRunner):
        def worker_code_roots(self) -> tuple[type, ...]:
            return (SDK,)

    runner = Provider(cache_root=tmp_path)
    worker = object()
    selected = Mock(return_value=((), {}))
    monkeypatch.setattr(f"{MODULE}.observed_controller_sources", selected)
    monkeypatch.setattr(f"{MODULE}.qualify_observed_worker", lambda *a, **kw: worker)
    monkeypatch.setattr(f"{MODULE}.bind_local_software", lambda *a, **kw: worker)
    plan = compile_definition(Transform)
    assert runner.resolve(plan, _resources()) is worker
    selected.assert_called_once_with(
        plan, (Provider, SDK), application_modules=(), allow_unpackaged=True
    )
    assert LocalRunner(cache_root=tmp_path).worker_code_roots() == (LocalRunner,)


@pytest.mark.parametrize("definition", [DataGenerator, Merge])
def test_explicit_preparation_bootstraps_applications_before_definition_inspection(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, definition: type
) -> None:
    import sys

    name = "explicit_prepare_application"
    (tmp_path / f"{name}.py").write_text("INITIALIZED = True\n")
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.delitem(sys.modules, name, raising=False)
    observed: list[str] = []
    runner = LocalRunner(cache_root=tmp_path / "cache")

    def inspect(*args: object, **kwargs: object) -> object:
        assert sys.modules[name].INITIALIZED
        observed.append("definition")
        return compile_definition(*args, **kwargs)

    def resolve(*args: object, **kwargs: object) -> None:
        assert kwargs["application_modules"] == (name,)
        assert observed == ["definition"]
        observed.append("resolved")

    monkeypatch.setattr(f"{MODULE}.capture_native_gpu", lambda *_: None)
    monkeypatch.setattr(f"{MODULE}.select_tool_environments", lambda *_: ())
    monkeypatch.setattr(
        f"{MODULE}.compile_definition",
        inspect,
    )
    monkeypatch.setattr(LocalRunner, "_resolve_prepared", resolve)
    try:
        runner.prepare(definition, application_modules=(name,))
        assert observed == ["definition", "resolved"]
    finally:
        sys.modules.pop(name, None)


def test_prepare_fails_fast_on_main_operation_before_provisioning(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sys

    from artisan.operations.base import OperationDefinition

    class MainDefinedOp(OperationDefinition):
        name = "test_main_defined_op_fail_fast"

        def execute_function(self, inputs: object) -> None:
            del inputs

    main_mod = sys.modules["__main__"]
    MainDefinedOp.__module__ = "__main__"
    MainDefinedOp.__qualname__ = "MainDefinedOp"
    main_mod.MainDefinedOp = MainDefinedOp
    monkeypatch.setattr(
        f"{MODULE}.prepare_native_environment",
        lambda *_args, **_kwargs: pytest.fail(
            "Invalid __main__ operation provisioned Pixi environment"
        ),
    )
    runner = _runner(tmp_path)
    try:
        with pytest.raises(ValueError, match="__main__"):
            runner.prepare(MainDefinedOp)
        assert not runner.cache_root.exists()
    finally:
        delattr(main_mod, "MainDefinedOp")
        OperationDefinition._registry.pop(MainDefinedOp.name, None)


def test_prepare_allows_non_composite_with_required_params_without_params(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from pydantic import BaseModel, ValidationError

    from artisan.composites import CompositeContext, CompositeDefinition
    from artisan.operations.base import OperationDefinition
    from artisan.schemas.operation_config.tool_spec import ToolSpec

    tool_env = Environment.from_pixi(tmp_path / "pixi.toml", name="tool")

    class RequiredParamsCommandOp(OperationDefinition):
        name = "local_prepare_required_params_op"
        tool: ToolSpec | None = ToolSpec(executable="python")
        environment: Environment | None = tool_env
        runner_resources: RunnerResources = RunnerResources(cpus=2, memory_gb=8)

        class Params(BaseModel):
            target_id: str

        params: Params

        def execute_command(self, inputs: dict[str, object]) -> list[str]:
            del inputs
            return ["python", "-V"]

    class RequiredParamsDynamicEnvOp(RequiredParamsCommandOp):
        name = "local_prepare_dynamic_env_op"

        @property
        def environment(self) -> Environment | None:  # type: ignore[override]
            return tool_env

    class RequiredParamsComposite(CompositeDefinition):
        name = "local_prepare_required_params_composite"

        class Params(BaseModel):
            target_id: str

        params: Params

        def compose(self, ctx: CompositeContext) -> None:
            del ctx

    runner = _runner(tmp_path)
    prepared: list[Environment] = []
    worker = object()
    monkeypatch.setattr(
        f"{MODULE}.prepare_native_environment",
        lambda declaration, **kwargs: prepared.append(declaration) or worker,
    )
    monkeypatch.setattr(
        f"{MODULE}.lookup_native_environment",
        lambda *_, **__: pytest.fail("unparameterized prepare should not re-lookup"),
    )
    monkeypatch.setattr(
        f"{MODULE}.observed_definition_sources", lambda *_, **kw: (("application",), {})
    )
    monkeypatch.setattr(
        f"{MODULE}.controller_definition_sources",
        lambda *_, **kw: (("application",), {}),
    )
    qualification = Mock(return_value=worker)
    monkeypatch.setattr(f"{MODULE}.prepare_worker_qualification", qualification)
    monkeypatch.setattr(
        f"{MODULE}.lookup_worker_qualification",
        lambda *_, **__: pytest.fail(
            "unparameterized prepare should reuse qualification"
        ),
    )
    monkeypatch.setattr(f"{MODULE}.remove_unused_environments", lambda *_: None)

    try:
        # Non-composite operation with required Params prepares cleanly without dummy params.
        runner.prepare(RequiredParamsCommandOp)
        assert prepared == [runner.environment, tool_env]
        assert qualification.call_count == 1

        # Composites with required Params still fail validation when params are omitted.
        with pytest.raises(ValidationError):
            runner.prepare(RequiredParamsComposite)

        # Operations with dynamic environment properties still require params.
        with pytest.raises(ValidationError):
            runner.prepare(RequiredParamsDynamicEnvOp)

        # Invalid explicit params still fail validation.
        with pytest.raises(ValidationError):
            runner.prepare(RequiredParamsCommandOp, params={"unknown": 1})
    finally:
        for cls in (RequiredParamsCommandOp, RequiredParamsDynamicEnvOp):
            OperationDefinition._registry.pop(cls.name, None)


def test_prepare_emits_info_progress_messages(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    import logging

    monkeypatch.setattr(logging.getLogger("artisan"), "propagate", True)
    runner = _runner(tmp_path)
    tool = Environment.from_pixi(tmp_path / "pixi.toml", name="tool")
    worker = object()
    monkeypatch.setattr(
        f"{MODULE}.select_tool_environments",
        lambda _: (ToolEnvironmentSelection((), "command", tool),),
    )
    monkeypatch.setattr(f"{MODULE}.prepare_native_environment", lambda *_, **__: worker)
    monkeypatch.setattr(
        f"{MODULE}.observed_controller_sources", lambda *_, **kw: (("application",), {})
    )
    monkeypatch.setattr(
        f"{MODULE}.controller_worker_sources", lambda *_, **kw: (("application",), {})
    )
    monkeypatch.setattr(
        f"{MODULE}.prepare_worker_qualification", lambda *_, **__: worker
    )
    monkeypatch.setattr(LocalRunner, "_resolve_prepared", lambda *_, **__: None)
    monkeypatch.setattr(f"{MODULE}.remove_unused_environments", lambda *_: None)

    with caplog.at_level(logging.INFO, logger=MODULE):
        runner.prepare(Transform)

    assert "Preparing local software for" in caplog.text
    assert "Qualifying worker environment 'worker'" in caplog.text
    assert "Preparing tool environment 'tool'" in caplog.text


def test_prepare_forwards_pre_resolved_targets_and_callees_without_lookup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runner = _runner(tmp_path)
    tool_env = Environment.from_pixi(tmp_path / "pixi.toml", name="tool")
    base_worker = object()
    qualified_worker = object()
    qualified_callee = object()
    tool_target = object()

    captured_callee = SimpleNamespace(
        contract=SimpleNamespace(key="isolated_callee"),
        compiled_plan=None,
    )
    classified_item = SimpleNamespace(
        route="isolated",
        captured=captured_callee,
        callee_resources=_resources(),
        tool_environments=(tool_env,),
    )
    monkeypatch.setattr(
        f"{MODULE}.classify_called_operations", lambda *_a, **_kw: (classified_item,)
    )
    monkeypatch.setattr(f"{MODULE}.callee_definitions", lambda _c: (Transform,))
    monkeypatch.setattr(
        f"{MODULE}.select_tool_environments",
        lambda _p: (ToolEnvironmentSelection((), "command", tool_env),),
    )
    monkeypatch.setattr(
        f"{MODULE}.prepare_native_environment",
        lambda decl, **_kw: base_worker if decl == runner.environment else tool_target,
    )
    monkeypatch.setattr(
        f"{MODULE}.lookup_native_environment",
        lambda *_a, **_kw: pytest.fail(
            "prepare() should never call lookup_native_environment"
        ),
    )
    monkeypatch.setattr(
        f"{MODULE}.lookup_worker_qualification",
        lambda *_a, **_kw: pytest.fail(
            "prepare() should never call lookup_worker_qualification"
        ),
    )
    monkeypatch.setattr(
        f"{MODULE}.observed_controller_sources",
        lambda *_a, **_kw: (("application",), {}),
    )
    monkeypatch.setattr(
        f"{MODULE}.observed_definition_sources",
        lambda *_a, **_kw: (("application",), {}),
    )
    monkeypatch.setattr(
        f"{MODULE}.controller_worker_sources", lambda *_a, **_kw: (("application",), {})
    )
    monkeypatch.setattr(
        f"{MODULE}.controller_definition_sources", lambda *_a, **_kw: (("callee",), {})
    )
    monkeypatch.setattr(
        f"{MODULE}.prepare_worker_qualification",
        lambda _w, names, **_kw: qualified_callee
        if names == ("callee",)
        else qualified_worker,
    )
    bind = Mock()
    monkeypatch.setattr(f"{MODULE}.bind_local_software", bind)
    monkeypatch.setattr(f"{MODULE}.remove_unused_environments", lambda *_: None)

    runner.prepare(Transform)
    bind.assert_called_once()
    assert bind.call_args.args[1] is qualified_worker
    assert bind.call_args.kwargs["pre_resolved"] == {tool_env: tool_target}
    assert bind.call_args.kwargs["pre_resolved_callees"] == {
        "isolated_callee": qualified_callee
    }


def test_bare_local_runner_prepare_allows_unpackaged_op_with_prepared_tool(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import importlib
    import sys

    from artisan.operations.base import OperationDefinition

    tool_env = Environment.from_pixi(tmp_path / "pixi.toml", name="tool")
    loose_dir = tmp_path / "loose_tool_caller"
    loose_dir.mkdir()
    (loose_dir / "loose_tool_op.py").write_text(
        "from artisan.operations.base import OperationDefinition\n"
        "from artisan.schemas.operation_config.tool_spec import ToolSpec\n"
        "class LooseToolCallerOp(OperationDefinition):\n"
        "    name = 'loose_tool_caller_op'\n"
        "    tool: ToolSpec | None = ToolSpec(executable='python')\n"
        "    def execute_command(self, inputs):\n"
        "        return ['python', '-V']\n",
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(loose_dir))
    mod = importlib.import_module("loose_tool_op")
    try:
        mod.LooseToolCallerOp.model_fields["environment"].default = tool_env
        mod.LooseToolCallerOp.model_rebuild(force=True)

        # Bare LocalRunner() allows unpackaged op and prepares only the tool environment.
        prepared_decls: list[Environment] = []
        tool_target = object()
        monkeypatch.setattr(
            f"{MODULE}.prepare_native_environment",
            lambda decl, **_kw: prepared_decls.append(decl) or tool_target,
        )
        monkeypatch.setattr(f"{MODULE}.remove_unused_environments", lambda *_: None)
        monkeypatch.setattr(LocalRunner, "_resolve_prepared", Mock())

        bare = LocalRunner(cache_root=tmp_path / "cache")
        bare.prepare(mod.LooseToolCallerOp)
        assert prepared_decls == [tool_env]

        # Prepared LocalRunner(environment=...) rejects the unpackaged op before provisioning.
        prepared_decls.clear()
        prepared = _runner(tmp_path)
        with pytest.raises(ValueError, match="no unique qualified distribution owner"):
            prepared.prepare(mod.LooseToolCallerOp)
        assert prepared_decls == []
    finally:
        sys.modules.pop("loose_tool_op", None)
        OperationDefinition._registry.pop("loose_tool_caller_op", None)
