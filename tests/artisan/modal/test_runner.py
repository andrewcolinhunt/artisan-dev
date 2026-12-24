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


def test_cache_root_follows_artisan_setting(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    worker = Environment.from_pixi(tmp_path / "pixi.toml")
    monkeypatch.delenv("ARTISAN_CACHE_ROOT", raising=False)
    monkeypatch.setenv("HOME", str(tmp_path))
    assert (
        ModalRunner(worker, "sample").cache_root
        == tmp_path / ".cache/artisan/environments"
    )
    monkeypatch.setenv("ARTISAN_CACHE_ROOT", str(tmp_path / "artisan"))
    assert ModalRunner(worker, "sample").cache_root == tmp_path / "artisan"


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
    monkeypatch.setattr(
        ModalRunner,
        "_check_deployment",
        lambda _self, _app, expected: ("match", expected),
    )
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
        ModalRunner,
        "_check_deployment",
        lambda _self, _app, expected: ("match", expected),
    )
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
    assert remote.app_name == "sample-cb-echo"
    assert remote.cls_name == "CallbackWorker"
    assert remote.method_name == "callback"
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


def test_fallback_callback_app_name_enforces_64_char_limit_and_allows_override(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    tmp_path: Path,
) -> None:
    _, worker, tool = prepared

    class ForeignCallee(StreamingEcho):
        name = "foreign_long_key_callee_test"
        environment: Environment | None = tool

    long_key = "k" * 30
    selected = ModalRunner(worker, "x" * 39, cache_root=tmp_path)
    with pytest.raises(ValueError, match="callback_app_names"):
        selected.prepare(
            DataTransformer,
            called_operations={long_key: CalledOperation(ForeignCallee)},
        )

    plan = compile_definition(
        DataTransformer, called_operations={long_key: CalledOperation(ForeignCallee)}
    )
    classified = resolution.validate_modal_plan(
        plan, worker, RunnerResources(cpus=1, memory_gb=1, gpus=0)
    )
    with_override = ModalRunner(
        worker,
        "x" * 39,
        cache_root=tmp_path,
        callback_app_names={long_key: "apd-shared-tool"},
    )
    assert with_override._resolve_callback_app_names(classified) == {
        long_key: "apd-shared-tool"
    }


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
    monkeypatch.setattr(
        ModalRunner, "_check_deployment", lambda *_args: ("missing", None)
    )
    application = Mock()
    application.cls.return_value = lambda cls: cls
    app_ctor = Mock(return_value=application)
    monkeypatch.setattr(modal, "App", app_ctor)
    monkeypatch.setattr(modal.Image, "from_id", Mock(return_value=Mock()))
    selected = ModalRunner(
        worker, "sample", cache_root=tmp_path, environment_name="science-env"
    )
    application.deploy.side_effect = RuntimeError("failed deployment")
    with pytest.raises(RuntimeError, match="failed deployment"):
        selected.prepare(DataTransformer)
    assert len(tuple(tmp_path.glob("modal/images/*/binding.json"))) == 1
    assert build.call_args.kwargs["environment_name"] == "science-env"
    application.deploy.side_effect = None
    selected.prepare(DataTransformer)
    assert len(tuple(tmp_path.glob("modal/images/*/binding.json"))) == 1
    assert app_ctor.call_args.kwargs["tags"] == {
        "artisan_image_id": worker_image.image_id
    }
    assert application.deploy.call_args.kwargs == {
        "name": "sample",
        "environment_name": "science-env",
    }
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
    application = Mock()
    application.cls.return_value = lambda cls: cls
    monkeypatch.setattr(modal, "App", Mock(return_value=application))
    monkeypatch.setattr(modal.Image, "from_id", Mock(return_value=Mock()))
    checked = Mock(
        side_effect=(
            ("missing", None),
            ("match", image.image_id),
            ("match", image.image_id),
        )
    )
    monkeypatch.setattr(ModalRunner, "_check_deployment", checked)
    first = ModalRunner(worker, "sample", cache_root=tmp_path)
    second = ModalRunner(worker, "sample", cache_root=tmp_path)
    first.prepare(DataTransformer)
    first.prepare(DataTransformer)
    second.prepare(DataGenerator)
    build.assert_called_once()
    application.deploy.assert_called_once()
    assert checked.call_count == 3


@pytest.mark.parametrize("case", ["match", "mismatch", "missing", "inaccessible"])
def test_deployment_lookup_verifies_cls_and_app_image_tag(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
    case: str,
) -> None:
    import modal

    image, worker, _ = prepared
    cls_handle = Mock()
    if case == "missing":
        cls_handle.hydrate.side_effect = modal.exception.NotFoundError("absent")
    elif case == "inaccessible":
        cls_handle.hydrate.side_effect = PermissionError("service unavailable")
    cls_lookup = Mock(return_value=cls_handle)
    app_handle = Mock()
    app_handle.get_tags.return_value = {
        "artisan_image_id": image.image_id if case == "match" else "im-stale"
    }
    app_lookup = Mock(return_value=app_handle)
    monkeypatch.setattr(modal.Cls, "from_name", cls_lookup)
    monkeypatch.setattr(modal.App, "lookup", app_lookup)
    selected = ModalRunner(worker, "sample", environment_name="science-env")
    if case == "inaccessible":
        with pytest.raises(PermissionError, match="service unavailable"):
            selected._check_deployment("sample", image.image_id)
    elif case == "missing":
        assert selected._check_deployment("sample", image.image_id) == ("missing", None)
    elif case == "mismatch":
        assert selected._check_deployment("sample", image.image_id) == (
            "mismatch",
            "im-stale",
        )
        with pytest.raises(ValueError, match="re-run ModalRunner.prepare"):
            selected._verify_deployment("sample", image.image_id, label="Modal app")
    else:
        assert selected._check_deployment("sample", image.image_id) == (
            "match",
            image.image_id,
        )
        app_lookup.assert_called_once_with(
            "sample", environment_name="science-env", create_if_missing=False
        )
    assert cls_lookup.call_args_list[0].args == ("sample", "AssignmentWorker")
    assert cls_lookup.call_args_list[0].kwargs == {"environment_name": "science-env"}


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
        "_check_deployment",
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


def test_modal_runner_validates_app_name_environment_name_and_max_containers(
    tmp_path: Path,
) -> None:
    env = Environment.from_pixi(tmp_path / "pixi.toml")
    # Valid 64-char app name and environment name.
    valid = ModalRunner(
        env,
        "a" * 64,
        cache_root=tmp_path,
        environment_name="artisan-protein-design",
        callback_app_names={"reward": "apd-openfold3"},
        max_containers=4,
    )
    assert valid.environment_name == "artisan-protein-design"
    assert valid.callback_app_names == {"reward": "apd-openfold3"}
    assert valid.max_containers == 4
    with pytest.raises(TypeError):
        valid.callback_app_names["other"] = "apd-other"  # type: ignore[index]

    for bad_app in ("", "a" * 65, "-bad", "ap-" + "A" * 22, "bad name"):
        with pytest.raises(ValueError, match="application name"):
            ModalRunner(env, bad_app, cache_root=tmp_path)

    for bad_env in ("", "a", "a" * 65, "-bad", "bad env"):
        with pytest.raises(ValueError, match="environment_name"):
            ModalRunner(env, "sample", cache_root=tmp_path, environment_name=bad_env)

    for bad_max in (0, -1, True, False, "2"):
        with pytest.raises(ValueError, match="max_containers"):
            ModalRunner(
                env,
                "sample",
                cache_root=tmp_path,
                max_containers=bad_max,  # type: ignore[arg-type]
            )


def test_modal_runner_providers_includes_modal_cls_and_volume_factory_threads_env(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import modal

    env = Environment.from_pixi(tmp_path / "pixi.toml")
    selected = ModalRunner(
        env, "sample", cache_root=tmp_path, environment_name="science-env"
    )
    assert selected._providers() == (ModalRunner, modal.Cls, modal.Function)
    ephemeral = Mock(return_value=Mock())
    monkeypatch.setattr(modal.Volume, "ephemeral", ephemeral)
    selected._volume_factory()
    ephemeral.assert_called_once_with(version=2, environment_name="science-env")


def test_callback_app_names_rejects_unknown_in_process_and_colliding_apps(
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
        ModalRunner, "_check_deployment", lambda _self, _app, exp: ("match", exp)
    )
    resources = RunnerResources(cpus=1, memory_gb=1, gpus=0, time_limit="00:01:00")

    # Unknown callback key fails fast.
    bad_unknown = ModalRunner(
        worker,
        "sample",
        cache_root=tmp_path,
        callback_app_names={"typo": "apd-tool"},
    )
    with pytest.raises(ValueError, match="do not match any isolated"):
        bad_unknown.resolve(compile_definition(DataTransformer), resources)

    # Key targeting an in-process callee fails fast.
    in_proc_plan = compile_definition(
        DataTransformer, called_operations={"local": CalledOperation(DataGenerator)}
    )
    bad_in_proc = ModalRunner(
        worker,
        "sample",
        cache_root=tmp_path,
        callback_app_names={"local": "apd-worker"},
    )
    with pytest.raises(ValueError, match="in-process"):
        bad_in_proc.resolve(in_proc_plan, resources)

    # Isolated callee pointing at parent app with a DIFFERENT image fails fast.
    foreign_plan = compile_definition(
        StreamingEcho, called_operations={"echo": CalledOperation(StreamingEcho)}
    )
    foreign_plan = replace(
        foreign_plan,
        called_operations=(
            replace(foreign_plan.called_operations[0], environment=tool),
        ),
    )
    colliding = ModalRunner(
        worker,
        "sample",
        cache_root=tmp_path,
        environment_name="science-env",
        callback_app_names={"echo": "sample"},
    )
    with pytest.raises(ValueError, match="conflicting images"):
        colliding.resolve(foreign_plan, resources)

    # Distinct explicit callback_app_names succeeds and forwards environment_name.
    monkeypatch.setattr(
        "artisan.execution.worker_bootstrap.verify_runtime_compatibility", Mock()
    )
    explicit = ModalRunner(
        worker,
        "sample",
        cache_root=tmp_path,
        environment_name="science-env",
        callback_app_names={"echo": "apd-shared-tool"},
    )
    resolved = explicit.resolve(foreign_plan, resources)
    assert isinstance(resolved, ModalSoftware)
    assert resolved.remote_callees[0].app_name == "apd-shared-tool"
    assert resolved.remote_callees[0].environment_name == "science-env"
    assert resolved.remote_callees[0].max_containers is None


def test_modal_runner_validates_callback_max_containers_without_inheriting_parent_cap(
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
        ModalRunner, "_check_deployment", lambda _self, _app, exp: ("match", exp)
    )
    monkeypatch.setattr(
        "artisan.execution.worker_bootstrap.verify_runtime_compatibility", Mock()
    )

    with pytest.raises(TypeError, match="callback_max_containers"):
        ModalRunner(
            worker,
            "sample",
            cache_root=tmp_path,
            callback_max_containers=["echo"],  # type: ignore[arg-type]
        )
    with pytest.raises(ValueError, match="non-empty strings"):
        ModalRunner(
            worker,
            "sample",
            cache_root=tmp_path,
            callback_max_containers={"": 2},
        )
    for bad_cap in (0, -1, True, False, "2"):
        with pytest.raises(ValueError, match="callback_max_containers"):
            ModalRunner(
                worker,
                "sample",
                cache_root=tmp_path,
                callback_max_containers={"echo": bad_cap},  # type: ignore[dict-item]
            )

    resources = RunnerResources(cpus=1, memory_gb=1, gpus=0, time_limit="00:01:00")
    foreign_plan = compile_definition(
        StreamingEcho, called_operations={"echo": CalledOperation(StreamingEcho)}
    )
    foreign_plan = replace(
        foreign_plan,
        called_operations=(
            replace(foreign_plan.called_operations[0], environment=tool),
        ),
    )

    # Unknown callback key fails fast on resolve and prepare.
    bad_unknown = ModalRunner(
        worker,
        "sample",
        cache_root=tmp_path,
        callback_max_containers={"typo": 4},
    )
    with pytest.raises(ValueError, match="do not match any isolated"):
        bad_unknown.resolve(foreign_plan, resources)

    # Key targeting an in-process callee fails fast.
    in_proc_plan = compile_definition(
        DataTransformer, called_operations={"local": CalledOperation(DataGenerator)}
    )
    bad_in_proc = ModalRunner(
        worker,
        "sample",
        cache_root=tmp_path,
        callback_max_containers={"local": 4},
    )
    with pytest.raises(ValueError, match="in-process"):
        bad_in_proc.resolve(in_proc_plan, resources)

    # Parent max_containers is NOT inherited by omitted isolated callbacks.
    parent_only_cap = ModalRunner(
        worker,
        "sample",
        cache_root=tmp_path,
        max_containers=24,
    )
    resolved_uninherited = parent_only_cap.resolve(foreign_plan, resources)
    assert isinstance(resolved_uninherited, ModalSoftware)
    assert resolved_uninherited.remote_callees[0].max_containers is None

    # Explicit int caps CallbackWorker; explicit None leaves it uncapped; digest invariant.
    explicit_int = ModalRunner(
        worker,
        "sample",
        cache_root=tmp_path,
        max_containers=24,
        callback_max_containers={"echo": 8},
    )
    assert explicit_int.callback_max_containers == {"echo": 8}
    with pytest.raises(TypeError):
        explicit_int.callback_max_containers["other"] = 2  # type: ignore[index]
    resolved_int = explicit_int.resolve(foreign_plan, resources)
    assert isinstance(resolved_int, ModalSoftware)
    assert resolved_int.remote_callees[0].max_containers == 8

    explicit_none = ModalRunner(
        worker,
        "sample",
        cache_root=tmp_path,
        max_containers=24,
        callback_max_containers={"echo": None},
    )
    resolved_none = explicit_none.resolve(foreign_plan, resources)
    assert isinstance(resolved_none, ModalSoftware)
    assert resolved_none.remote_callees[0].max_containers is None

    assert (
        resolved_uninherited.software_digest
        == resolved_int.software_digest
        == resolved_none.software_digest
    )
