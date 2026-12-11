"""Runner construction/lookup remain separate from explicit provisioning."""

from __future__ import annotations

import subprocess
import sys
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import ClassVar
from unittest.mock import Mock

import pytest

from artisan.composites.examples import GenerateAndScore
from artisan.execution import CalledOperation
from artisan.modal import ModalRunner, resolution, runner
from artisan.modal.bindings import PreparedModalImage, RemoteModalCalledOperation
from artisan.modal.image_store import publish_image
from artisan.modal.resolution import (
    requirements,
)
from artisan.modal.software import ModalSoftware
from artisan.modal.unit_owner import ModalGroupOwner, ModalUnitOwner
from artisan.operations.examples.data_generator import DataGenerator
from artisan.operations.examples.data_transformer import DataTransformer
from artisan.operations.examples.streaming_echo import StreamingEcho
from artisan.orchestration.engine.pipeline_submission import freeze_submission
from artisan.orchestration.runner_api import (
    AssignmentDispatch,
    AssignmentLaunchError,
    CancellationStatus,
    Environment,
    ExternalCalledOperation,
    InProcessCalledOperation,
    OwnershipState,
    PreparedLocalBindings,
    RunnerResources,
    compile_definition,
)
from artisan.orchestration.runners.assignment import AssignmentRunner
from artisan.orchestration.runners.curator import CuratorRunner


class ResourceGenerator(DataGenerator):
    name = "modal_prepare_resource_generator"
    runner_resources: RunnerResources = RunnerResources(cpus=4, memory_gb=16, gpus=1)


class ResourceComposite(GenerateAndScore):
    name = "modal_prepare_resource_composite"
    runner_resources: RunnerResources = RunnerResources(cpus=4, memory_gb=16, gpus=1)


def test_modal_runner_implements_assignment_runner_only(tmp_path: Path) -> None:
    selected = ModalRunner(Environment.from_pixi(tmp_path / "pixi.toml"), "sample")
    assert isinstance(selected, AssignmentRunner)
    assert not isinstance(selected, CuratorRunner)
    for removed in ("prepare_curator", "resolve_curator", "launch_curator"):
        assert not hasattr(selected, removed)


@pytest.mark.parametrize("definition", [ResourceGenerator, ResourceComposite])
@pytest.mark.parametrize("override", [None, RunnerResources(memory_gb=32)])
def test_prepare_uses_the_same_resource_defaults_and_patch_as_submission(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    definition: type[ResourceGenerator] | type[ResourceComposite],
    override: RunnerResources | None,
) -> None:
    prepare = Mock()
    monkeypatch.setattr(ModalRunner, "_prepare", prepare)
    selected = ModalRunner(Environment.from_pixi(tmp_path / "pixi.toml"), "sample")
    selected.prepare(definition, runner_resources=override)
    resources = prepare.call_args.args[1]
    assert (
        resources == freeze_submission(definition, runner_resources=override).resources
    )
    assert (resources.cpus, resources.gpus) == (4, 1)
    resources.memory_gb = 99
    assert definition().runner_resources.memory_gb == 16
    if override is not None:
        assert override.memory_gb == 32


def test_import_and_constructor_do_not_import_optional_dependencies(
    tmp_path: Path,
) -> None:
    program = """
import importlib.abc
import sys
from pathlib import Path
class BlockOptionalDependencies(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname.partition(".")[0] == "modal":
            raise AssertionError(f"{fullname} imported before explicit provider use")
sys.meta_path.insert(0, BlockOptionalDependencies())
from artisan.modal import ModalRunner
from artisan.orchestration.runner_api import Environment
runner = ModalRunner(Environment.from_pixi(Path(sys.argv[1]), name="worker"), "sample")
"""
    manifest = tmp_path / "pixi.toml"
    result = subprocess.run(
        [sys.executable, "-c", program, str(manifest)],
        check=False,
        capture_output=True,
        text=True,
    )
    assert result.returncode == 0, result.stderr


def _worker_only_image(image: PreparedModalImage) -> PreparedModalImage:
    import hashlib

    worker_env = image.startup.layout.worker
    layout = image.startup.layout.model_copy(update={"environments": (worker_env,)})
    startup = image.startup.model_copy(
        update={
            "layout": layout,
            "targets": (image.startup.worker,),
            "activation_sha256": hashlib.sha256(layout.activation_config()).hexdigest(),
        }
    )
    return image.model_copy(update={"image_id": "im-workeronly", "startup": startup})


def test_resolve_only_reads_prepared_requirements(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    image, worker, _ = prepared
    worker_image = _worker_only_image(image)
    publish_image(worker_image, cache_root=tmp_path)
    names = tuple(
        package.name for package in worker_image.startup.worker.compatibility.packages
    )
    monkeypatch.setattr(ModalRunner, "_providers", lambda _self: (ModalRunner,))
    monkeypatch.setattr(runner, "requirements", lambda *_args: (names, ()))
    monkeypatch.setattr(
        runner,
        "controller_compatibility",
        lambda *_args: worker_image.startup.worker.compatibility,
    )
    provision = Mock(side_effect=AssertionError("lookup provisioned"))
    monkeypatch.setattr(runner, "prepare_image", provision)
    selected = ModalRunner(worker, "sample", cache_root=tmp_path)
    resources = RunnerResources(cpus=1, memory_gb=1, gpus=0, time_limit="00:01:00")
    first = selected.resolve(compile_definition(DataTransformer), resources)
    changed = selected.resolve(
        compile_definition(DataTransformer, params={"scale_factor": 7.0}), resources
    )
    assert isinstance(first, ModalSoftware)
    assert isinstance(changed, ModalSoftware)
    assert first.image == changed.image == worker_image
    assert first.software_digest == changed.software_digest
    callbacks = {"reward": CalledOperation(DataGenerator, {"count": 2})}
    plan = compile_definition(DataTransformer, called_operations=callbacks)
    callback_software = selected.resolve(plan, resources)
    assert isinstance(callback_software, ModalSoftware)
    assert callback_software.supports_configured_calls
    assert callback_software.software_digest != first.software_digest
    (bound,) = callback_software.local.called_operations
    assert isinstance(bound, InProcessCalledOperation)
    assert bound.contract == plan.recipe.called_operations[0]
    assert callback_software.remote_callees == ()
    prepare = Mock()
    monkeypatch.setattr(ModalRunner, "_prepare", prepare)
    selected.prepare(DataTransformer, called_operations=callbacks)
    assert prepare.call_args.args[0].recipe == plan.recipe
    provision.assert_not_called()


def test_requirements_never_include_foreign_callback_environments(
    prepared: tuple[PreparedModalImage, Environment, Environment],
) -> None:
    _, worker, tool = prepared
    base_plan = compile_definition(
        DataTransformer, called_operations={"tool": CalledOperation(StreamingEcho)}
    )
    names, inherited_tools = requirements(
        base_plan, (ModalRunner,), (), worker_environment=worker
    )
    assert "dexterity-artisan" in names
    assert inherited_tools == ()

    with_custom = replace(
        base_plan,
        called_operations=(replace(base_plan.called_operations[0], environment=tool),),
    )
    _, collected = requirements(
        with_custom, (ModalRunner,), (), worker_environment=worker
    )
    assert collected == ()

    enclosing_command = compile_definition(
        StreamingEcho, called_operations={"tool": CalledOperation(StreamingEcho)}
    )
    enclosing_custom = replace(
        enclosing_command,
        called_operations=(
            replace(enclosing_command.called_operations[0], environment=tool),
        ),
    )
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(
            resolution,
            "select_tool_environments",
            lambda _plan: (
                SimpleNamespace(call_path=(), declaration=tool),
                SimpleNamespace(call_path=("other",), declaration=worker),
            ),
        )
        _, deduplicated = requirements(
            enclosing_custom, (ModalRunner,), (), worker_environment=worker
        )
    assert deduplicated == (tool,)


def test_resolve_and_bind_in_process_and_remote_callbacks(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    image, worker, tool = prepared
    worker_image = _worker_only_image(image)
    publish_image(worker_image, cache_root=tmp_path)
    publish_image(image, cache_root=tmp_path)
    monkeypatch.setattr(ModalRunner, "_providers", lambda _self: (ModalRunner,))
    monkeypatch.setattr(
        runner,
        "controller_compatibility",
        lambda *_args: worker_image.startup.worker.compatibility,
    )
    monkeypatch.setattr(
        runner,
        "callee_controller_compatibility",
        lambda *_args: image.startup.worker.compatibility,
    )
    monkeypatch.setattr(
        runner, "prepare_image", Mock(side_effect=AssertionError("lookup provisioned"))
    )
    selected = ModalRunner(worker, "sample", cache_root=tmp_path)
    resources = RunnerResources(cpus=1, memory_gb=1, gpus=0, time_limit="00:01:00")

    # Inherited (env=None) command callback routes in-process on parent worker.
    inherited_plan = compile_definition(
        DataTransformer, called_operations={"echo": CalledOperation(StreamingEcho)}
    )
    inherited = selected.resolve(inherited_plan, resources)
    assert isinstance(inherited, ModalSoftware)
    assert inherited.local.command_witness == worker_image.startup.layout.witness
    (bound_inherited,) = inherited.local.called_operations
    assert isinstance(bound_inherited, InProcessCalledOperation)
    assert bound_inherited.contract == inherited_plan.recipe.called_operations[0]
    assert inherited.remote_callees == ()

    # Foreign-env command callback routes to a separate Modal callback app.
    custom_plan = compile_definition(
        StreamingEcho, called_operations={"echo": CalledOperation(StreamingEcho)}
    )
    custom_plan = replace(
        custom_plan,
        called_operations=(
            replace(custom_plan.called_operations[0], environment=tool),
        ),
    )
    monkeypatch.setattr(ModalRunner, "_deployment_exists_named", lambda *_args: True)
    monkeypatch.setattr(
        "artisan.execution.worker_bootstrap.verify_runtime_compatibility", Mock()
    )
    custom = selected.resolve(custom_plan, resources)
    assert isinstance(custom, ModalSoftware)
    assert custom.image == worker_image
    (bound_custom,) = custom.local.called_operations
    assert isinstance(bound_custom, ExternalCalledOperation)
    assert bound_custom.contract == custom_plan.recipe.called_operations[0]
    (remote,) = custom.remote_callees
    assert isinstance(remote, RemoteModalCalledOperation)
    assert remote.app_name.startswith("sample-cb-")
    assert len(remote.app_name) <= 64
    assert remote.image_digest == image.digest
    assert custom.software_digest != inherited.software_digest

    monkeypatch.setattr("artisan.modal.software.verify_modal_runtime", Mock())
    monkeypatch.setattr("artisan.modal.software.verify_modal_function", Mock())
    monkeypatch.setattr(
        "artisan.execution.local_assignment.LocalLauncherIdentity.capture",
        lambda *_args: worker_image.startup.launcher,
    )
    monkeypatch.setattr(
        "artisan.execution.local_assignment.verify_command_witness", Mock()
    )
    monkeypatch.setattr(
        "artisan.execution.local_assignment.verify_native_environment", Mock()
    )
    assert isinstance(custom.local, PreparedLocalBindings)
    custom.verify(custom_plan)


def test_prepare_fails_fast_before_any_image_build_for_invalid_modal_callbacks(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    from enum import StrEnum

    import modal

    from artisan.composites import CompositeContext, CompositeDefinition
    from artisan.schemas import OutputSpec

    _, worker, tool = prepared
    other_dir = tmp_path / "other"
    other_dir.mkdir()
    (other_dir / "pixi.toml").write_text(
        '[workspace]\nname = "other"\nchannels = []\nplatforms = ["linux-64"]\n'
        "[environments]\nother = []\n"
    )
    (other_dir / "pixi.lock").write_text("version: 6\n")
    tool_b = Environment.from_pixi(other_dir / "pixi.toml", name="other")

    class GpuForeignCallee(StreamingEcho):
        name = "gpu_foreign_callee_test"
        environment: Environment | None = tool
        runner_resources: RunnerResources = RunnerResources(gpus=1)

    class ForeignA(StreamingEcho):
        name = "foreign_a_modal_test"
        environment: Environment | None = tool

    class ForeignB(StreamingEcho):
        name = "foreign_b_modal_test"
        environment: Environment | None = tool_b

    class MultiForeignComposite(CompositeDefinition):
        name = "multi_foreign_modal_composite"

        class OutputRole(StrEnum):
            metrics = "metrics"

        inputs: ClassVar = {}
        outputs: ClassVar = {"metrics": OutputSpec(artifact_type="csv")}

        def compose(self, ctx: CompositeContext) -> None:
            ctx.call(ForeignA, name="a")
            second = ctx.call(ForeignB, name="b")
            ctx.output("metrics", second.output("output"))

    build = Mock(side_effect=AssertionError("prepare_image should not be called"))
    publish = Mock(side_effect=AssertionError("publish_image should not be called"))
    app_cls = Mock(side_effect=AssertionError("modal.App should not be called"))
    resolve_mounts = Mock(
        side_effect=AssertionError("resolve_volume_mounts should not be called")
    )
    monkeypatch.setattr(runner, "prepare_image", build)
    monkeypatch.setattr(runner, "publish_image", publish)
    monkeypatch.setattr(runner, "resolve_volume_mounts", resolve_mounts)
    monkeypatch.setattr(modal, "App", app_cls)

    selected = ModalRunner(worker, "a" * 39, cache_root=tmp_path)

    # Missing gpu_type on remote GPU callee fails fast before image build.
    with pytest.raises(ValueError, match="gpu_type"):
        selected.prepare(
            DataTransformer,
            called_operations={"gpu_cb": CalledOperation(GpuForeignCallee)},
        )

    # Multi-foreign-env composite callback fails fast on Modal before image build.
    with pytest.raises(ValueError, match="distinct foreign tool environments"):
        selected.prepare(
            DataTransformer,
            called_operations={"multi": CalledOperation(MultiForeignComposite)},
        )

    # In-process callee rejecting runner_resources fails fast before image build.
    with pytest.raises(ValueError, match="does not accept runner_resources"):
        selected.prepare(
            DataTransformer,
            called_operations={
                "local": CalledOperation(DataGenerator, runner_resources={"cpus": 2})
            },
        )

    build.assert_not_called()
    publish.assert_not_called()
    app_cls.assert_not_called()
    resolve_mounts.assert_not_called()


def test_callback_deployment_name_stays_within_64_chars_for_max_prefix(
    prepared: tuple[PreparedModalImage, Environment, Environment],
) -> None:
    image, _, _ = prepared
    profile = runner.function_profile(
        image.image_id, RunnerResources(cpus=1, memory_gb=1, gpus=0)
    )
    name = runner._callback_deployment_name("x" * 39, image, profile)
    assert name.startswith("x" * 39 + "-cb-")
    assert len(name) == 63
    assert len(name) <= 64


def test_prepare_reuses_completed_image_after_failed_deployment(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    import modal

    image, worker, _ = prepared
    worker_image = _worker_only_image(image)
    monkeypatch.setattr(ModalRunner, "_providers", lambda _self: (ModalRunner,))
    monkeypatch.setattr(runner, "requirements", lambda *_args: ((), ()))
    monkeypatch.setattr(
        runner,
        "controller_compatibility",
        lambda *_args: worker_image.startup.worker.compatibility,
    )
    build = Mock(return_value=worker_image)
    monkeypatch.setattr(runner, "prepare_image", build)
    monkeypatch.setattr(ModalRunner, "_deployment_exists", lambda *_args: False)
    monkeypatch.setattr(runner, "_function", Mock())
    application = Mock()
    monkeypatch.setattr(modal, "App", Mock(return_value=application))
    selected = ModalRunner(worker, "sample", cache_root=tmp_path)
    application.deploy.side_effect = RuntimeError("failed deployment")
    with pytest.raises(RuntimeError, match="failed deployment"):
        selected.prepare(DataTransformer)
    assert len(tuple(tmp_path.glob("modal/images-v2/*/binding.json"))) == 1
    application.deploy.side_effect = None
    selected.prepare(DataTransformer)
    assert len(tuple(tmp_path.glob("modal/images-v2/*/binding.json"))) == 1
    assert application.deploy.call_args.kwargs["name"].startswith("sample-")
    build.assert_called_once()


def test_repeated_preparation_and_another_operation_reuse_image_and_deployment(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    import modal

    image, worker, tool = prepared
    names = tuple(
        package.name for package in image.startup.worker.compatibility.packages
    )
    monkeypatch.setattr(ModalRunner, "_providers", lambda _self: (ModalRunner,))
    monkeypatch.setattr(runner, "requirements", lambda *_args: (names, (tool, tool)))
    monkeypatch.setattr(
        runner,
        "controller_compatibility",
        lambda *_args: image.startup.worker.compatibility,
    )
    build = Mock(return_value=image)
    monkeypatch.setattr(runner, "prepare_image", build)
    monkeypatch.setattr(runner, "_function", Mock())
    application = Mock()
    monkeypatch.setattr(modal, "App", Mock(return_value=application))
    deployed = Mock(side_effect=(False, True, True))
    monkeypatch.setattr(ModalRunner, "_deployment_exists", deployed)
    first = ModalRunner(worker, "sample", cache_root=tmp_path)
    second = ModalRunner(worker, "sample", cache_root=tmp_path)
    first.prepare(DataTransformer)
    first.prepare(DataTransformer)
    second.prepare(DataGenerator)
    build.assert_called_once()
    application.deploy.assert_called_once()
    assert deployed.call_count == 3


@pytest.mark.parametrize("error", [None, "missing", "inaccessible"])
def test_deployment_lookup_only_classifies_not_found_as_absent(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
    error: str | None,
) -> None:
    import modal

    image, worker, _ = prepared
    profile = runner.function_profile(
        image.image_id, RunnerResources(cpus=1, memory_gb=1, gpus=0)
    )
    endpoint = Mock()
    if error == "missing":
        endpoint.hydrate.side_effect = modal.exception.NotFoundError("absent")
    elif error == "inaccessible":
        endpoint.hydrate.side_effect = PermissionError("service unavailable")
    lookup = Mock(return_value=endpoint)
    monkeypatch.setattr(modal.Function, "from_name", lookup)
    selected = ModalRunner(worker, "sample")
    if error == "inaccessible":
        with pytest.raises(PermissionError, match="service unavailable"):
            selected._deployment_exists(image, profile)
    else:
        assert selected._deployment_exists(image, profile) is (error is None)
    lookup.assert_called_once_with(
        runner._deployment_name("sample", image, profile), "assignment"
    )
    endpoint.hydrate.assert_called_once_with()


def test_inaccessible_or_ambiguous_preparation_does_not_build_or_deploy(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    import modal

    image, worker, _ = prepared
    worker_image = _worker_only_image(image)
    publish_image(worker_image, cache_root=tmp_path)
    monkeypatch.setattr(ModalRunner, "_providers", lambda _self: (ModalRunner,))
    monkeypatch.setattr(runner, "requirements", lambda *_args: ((), ()))
    monkeypatch.setattr(
        runner,
        "controller_compatibility",
        lambda *_args: worker_image.startup.worker.compatibility,
    )
    build = Mock(side_effect=AssertionError("unexpected image build"))
    app = Mock(side_effect=AssertionError("unexpected deployment"))
    monkeypatch.setattr(runner, "prepare_image", build)
    monkeypatch.setattr(modal, "App", app)
    monkeypatch.setattr(
        ModalRunner,
        "_deployment_exists",
        Mock(side_effect=PermissionError("service unavailable")),
    )
    selected = ModalRunner(worker, "sample", cache_root=tmp_path)
    with pytest.raises(PermissionError, match="service unavailable"):
        selected.prepare(DataTransformer)
    monkeypatch.setattr(
        runner, "lookup_image", Mock(side_effect=ValueError("Ambiguous bindings"))
    )
    with pytest.raises(ValueError, match="Ambiguous"):
        selected.prepare(DataTransformer)
    build.assert_not_called()
    app.assert_not_called()


def test_empty_launch_fails_before_any_owner_starts(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _, worker, _ = prepared
    owner = Mock()
    monkeypatch.setattr(ModalRunner, "_owner", owner)
    selected = ModalRunner(worker, "sample")
    with pytest.raises(ValueError, match="at least one"):
        selected.launch((), software=Mock(), dispatch=Mock())
    owner.assert_not_called()


def test_thread_start_failure_retains_handle_and_unit_owner(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    _, worker, _ = prepared
    dispatch = AssignmentDispatch(
        admissions_root=tmp_path / "admissions",
        files_root=tmp_path / "files",
        staging_root=tmp_path / "staging",
        working_root=tmp_path / "work",
    )
    assignment = Mock()
    owner = ModalGroupOwner((assignment,), Mock(), dispatch, Mock())
    monkeypatch.setattr(
        owner._thread, "start", Mock(side_effect=RuntimeError("start failed"))
    )
    monkeypatch.setattr(ModalRunner, "_owner", lambda *_args: owner)
    selected = ModalRunner(worker, "sample")
    with pytest.raises(AssignmentLaunchError) as raised:
        selected.launch((assignment,), software=Mock(), dispatch=dispatch)
    error = raised.value
    assert error.handles[0].attempt is assignment.attempt
    assert error.handles[0].worker_owner is owner.units[0]
    assert error.worker_owners == owner.units
    assert error.cancellation.status == CancellationStatus.UNKNOWN
    assert owner.ownership_state() == OwnershipState.UNKNOWN
    assert error.handles[0].ownership_state() == OwnershipState.UNKNOWN


def test_launch_creates_distinct_unit_owners_backed_by_one_group(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    _, worker, _ = prepared
    dispatch = AssignmentDispatch(
        admissions_root=tmp_path / "admissions",
        files_root=tmp_path / "files",
        staging_root=tmp_path / "staging",
        working_root=tmp_path / "work",
    )
    assignments = (Mock(), Mock())
    owner = ModalGroupOwner(assignments, Mock(), dispatch, Mock())
    started = Mock()
    monkeypatch.setattr(owner, "start", started)
    captured = []

    def make_owner(
        _self: ModalRunner, admitted: tuple, _software: object, _dispatch: object
    ) -> ModalGroupOwner:
        captured.append(admitted)
        return owner

    monkeypatch.setattr(ModalRunner, "_owner", make_owner)
    selected = ModalRunner(worker, "sample")
    handles = selected.launch(assignments, software=Mock(), dispatch=dispatch)
    assert captured == [assignments]
    assert len(handles) == 2
    assert isinstance(handles[0].worker_owner, ModalUnitOwner)
    assert isinstance(handles[1].worker_owner, ModalUnitOwner)
    assert handles[0].worker_owner is not handles[1].worker_owner
    assert handles[0].worker_owner is owner.units[0]
    assert handles[1].worker_owner is owner.units[1]
    started.assert_called_once_with()
