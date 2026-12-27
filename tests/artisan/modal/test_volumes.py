"""External bundles keep exact volume access separate from scientific identity."""

from __future__ import annotations

import json
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from pydantic import ValidationError

from artisan.modal import ModalRunner, ModalVolumeBinding, runner, runtime
from artisan.modal.bindings import (
    ModalFunctionRuntime,
    PreparedModalImage,
)
from artisan.modal.image_store import ImageSelection, publish_image
from artisan.modal.resolution import bind_software, function_profile
from artisan.modal.transport import ModalCall
from artisan.modal.volumes import (
    ModalVolumeMount,
    resolve_volume_mounts,
    validate_volume_bindings,
    validate_volume_mounts,
)
from artisan.operations.examples.data_transformer import DataTransformer
from artisan.orchestration.runner_api import (
    Environment,
    PreparedExternalFiles,
    RunnerResources,
    compile_definition,
)
from artisan.schemas.artifact.external_descriptor import (
    ExternalFile,
    ExternalFilesDescriptor,
    expected_receipt_digest,
)

MOUNT = Path("/mnt/artisan-external/references")


def _files(root: Path = MOUNT / "v1") -> PreparedExternalFiles:
    descriptor = ExternalFilesDescriptor(
        files=(ExternalFile(path="reference.bin", content_hash="a" * 32, size_bytes=3),)
    )
    return PreparedExternalFiles(
        root=root,
        descriptor=descriptor,
        receipt_digest=expected_receipt_digest(descriptor),
    )


def _volume(volume_id: str = "vo-selected", mount: Path = MOUNT) -> ModalVolumeMount:
    return ModalVolumeMount(volume_id=volume_id, mount_path=mount)


def _resources() -> RunnerResources:
    return RunnerResources(cpus=1, memory_gb=1, gpus=0, time_limit="00:01:00")


def test_function_profile_serializes_volumes_canonically_and_rejects_extra_fields() -> (
    None
):
    profile = function_profile("im-example", _resources())
    expected = {
        "image_id": "im-example",
        "milli_cpu": 1000,
        "memory_mb": 1024,
        "gpu_count": 0,
        "gpu_type": "",
        "max_inputs": 1,
        "timeout_seconds": 60,
        "volumes": [],
    }
    assert type(profile) is ModalFunctionRuntime
    assert profile.model_dump(mode="json") == expected
    assert profile.model_dump_json() == json.dumps(expected, separators=(",", ":"))
    unlimited = function_profile("im-example", RunnerResources())
    assert unlimited.timeout_seconds == 3600

    mounted = function_profile("im-example", _resources(), volumes=(_volume(),))
    assert type(mounted) is ModalFunctionRuntime
    assert mounted.volumes == (_volume(),)
    assert (
        ModalFunctionRuntime.model_validate_json(profile.model_dump_json()) == profile
    )
    assert (
        ModalFunctionRuntime.model_validate_json(mounted.model_dump_json()) == mounted
    )
    unordered = (
        _volume("vo-second", MOUNT.parent / "z"),
        _volume("vo-first", MOUNT.parent / "a"),
    )
    with pytest.raises(ValidationError, match="canonically ordered"):
        function_profile("im-example", _resources(), volumes=unordered)
    changed = mounted.model_dump(mode="json")
    changed["unexpected"] = True
    with pytest.raises(ValidationError, match="Extra inputs"):
        ModalFunctionRuntime.model_validate(changed)


@pytest.mark.parametrize(
    "path",
    ["relative", "/", "/tmp/models", "/opt/artisan/model", str(MOUNT / "../escape")],
)
def test_volume_declarations_reject_unsafe_mount_paths(path: str) -> None:
    with pytest.raises(ValidationError, match="beneath"):
        ModalVolumeBinding(name="files", environment_name="main", mount_path=path)


def test_volume_inventory_rejects_duplicate_sources_and_overlapping_roots() -> None:
    first = ModalVolumeBinding(name="files", environment_name="main", mount_path=MOUNT)
    with pytest.raises(ValueError, match="exactly one declared"):
        validate_volume_bindings(
            (first, first.model_copy(update={"mount_path": MOUNT.parent / "other"}))
        )
    with pytest.raises(ValueError, match="overlap"):
        validate_volume_bindings(
            (
                first,
                first.model_copy(
                    update={"name": "other", "mount_path": MOUNT / "nested"}
                ),
            )
        )
    with pytest.raises(ValueError, match="exactly one resolved"):
        validate_volume_mounts((_volume(), _volume(mount=MOUNT.parent / "other")))


def test_volume_lookup_selects_existing_named_object_without_file_access(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import modal

    volume = Mock(object_id="vo-selected")
    volume.hydrate.return_value = volume
    lookup = Mock(return_value=volume)
    monkeypatch.setattr(modal.Volume, "from_name", lookup)
    monkeypatch.setattr(Path, "open", Mock(side_effect=AssertionError("payload read")))
    declaration = ModalVolumeBinding(
        name="files", environment_name="science", mount_path=MOUNT
    )
    assert resolve_volume_mounts((declaration,)) == (_volume(),)
    lookup.assert_called_once_with(
        "files", environment_name="science", create_if_missing=False
    )
    volume.hydrate.assert_called_once_with()


def test_runner_freezes_remote_descriptors_without_reading_payloads(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    prepared = _files()
    supplied = {"c" * 32: prepared}
    monkeypatch.setattr(Path, "open", Mock(side_effect=AssertionError("payload read")))
    instance = ModalRunner(
        Environment.from_pixi(tmp_path / "pixi.toml"),
        "example",
        volumes=(
            ModalVolumeBinding(name="files", environment_name="main", mount_path=MOUNT),
        ),
        external_files=supplied,
    )
    supplied.clear()
    assert instance.external_files == {"c" * 32: prepared}
    with pytest.raises(TypeError):
        instance.external_files["d" * 32] = prepared
    for root in (MOUNT, Path("/elsewhere/v1")):
        with pytest.raises(ValueError, match="version directory"):
            replace(instance, external_files={"c" * 32: _files(root)})


def test_deployment_identity_changes_but_scientific_digest_ignores_placement(
    prepared: tuple[PreparedModalImage, Environment, Environment],
) -> None:
    image, _, _ = prepared
    compatibility = image.startup.worker.compatibility
    assert compatibility is not None
    first = bind_software(
        compile_definition(DataTransformer),
        ImageSelection(image, {}),
        compatibility,
        _resources(),
        (),
        external_files={"c" * 32: _files()},
        volumes=(_volume(),),
    )
    target = MOUNT.parent / "replica"
    second = bind_software(
        compile_definition(DataTransformer),
        ImageSelection(image, {}),
        compatibility,
        _resources(),
        (),
        external_files={"c" * 32: _files(target / "v1")},
        volumes=(_volume("vo-replica", target),),
    )
    assert first.software_digest == second.software_digest
    assert first.function != second.function
    assert first.external_provider == "modal"
    assert first.external_mounts[0].source_id == "vo-selected"
    assert first.external_mounts[0].target == MOUNT
    assert first.external_files["c" * 32].root == MOUNT / "v1"


def test_function_mounts_exact_resolved_volume_read_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import modal

    from artisan.modal._cls_workers import bind_worker_cls

    options = []
    volume, read_only = Mock(), Mock()
    volume.read_only.return_value = read_only
    lookup = Mock(return_value=volume)
    monkeypatch.setattr(modal.Volume, "from_id", lookup)
    bound_method = Mock()
    bound_cls = Mock(return_value=SimpleNamespace(assignment=bound_method))

    class _FakeCls:
        def with_options(self, **kwargs: object) -> object:
            options.append(kwargs)
            return bound_cls

    monkeypatch.setattr(modal.Cls, "from_name", Mock(return_value=_FakeCls()))
    profile = function_profile("im-example", _resources(), volumes=(_volume(),))
    assert (
        bind_worker_cls("example", "AssignmentWorker", "assignment", profile)
        is bound_method
    )
    lookup.assert_called_once_with("vo-selected")
    volume.read_only.assert_called_once_with()
    assert options == [
        {
            "cpu": 1.0,
            "memory": 1024,
            "timeout": 60,
            "volumes": {str(MOUNT): read_only},
        }
    ]


def _observed_definition() -> SimpleNamespace:
    return SimpleNamespace(
        image_id="im-example",
        resources=SimpleNamespace(
            milli_cpu=1000,
            memory_mb=1024,
            gpu_config=SimpleNamespace(count=0, gpu_type=""),
        ),
        max_concurrent_inputs=1,
        timeout_secs=60,
        volume_mounts=[
            SimpleNamespace(
                volume_id="vo-selected",
                mount_path=str(MOUNT),
                read_only=True,
                allow_background_commits=True,
            )
        ],
    )


def test_runtime_attests_full_actual_mount_inventory(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from modal._runtime.container_io_manager import _ContainerIOManager

    definition = _observed_definition()
    monkeypatch.setattr(
        _ContainerIOManager, "_singleton", SimpleNamespace(function_def=definition)
    )
    expected = function_profile("im-example", _resources(), volumes=(_volume(),))
    assert runtime.capture_modal_function() == expected
    runtime.verify_modal_function(expected)
    definition.volume_mounts[0].volume_id = "vo-substitute"
    with pytest.raises(ValueError, match="volume mounts"):
        runtime.verify_modal_function(expected)
    definition.volume_mounts = []
    with pytest.raises(ValueError, match="volume mounts"):
        runtime.verify_modal_function(expected)
    definition.volume_mounts = _observed_definition().volume_mounts
    definition.volume_mounts.append(
        SimpleNamespace(
            volume_id="vo-other",
            mount_path=str(MOUNT.parent / "other"),
            read_only=True,
            allow_background_commits=True,
        )
    )
    with pytest.raises(ValueError, match="volume mounts"):
        runtime.verify_modal_function(expected)


@pytest.mark.parametrize("field", ["read_only", "allow_background_commits"])
def test_runtime_rejects_unqualified_volume_flags(
    field: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from modal._runtime.container_io_manager import _ContainerIOManager

    definition = _observed_definition()
    setattr(definition.volume_mounts[0], field, False)
    monkeypatch.setattr(
        _ContainerIOManager, "_singleton", SimpleNamespace(function_def=definition)
    )
    with pytest.raises(ValidationError, match="read-only SDK mount"):
        runtime.capture_modal_function()


def test_transport_preserves_mount_profile(modal_call: ModalCall) -> None:
    profile = function_profile(
        modal_call.function.image_id, _resources(), volumes=(_volume(),)
    )
    request = modal_call.model_copy(update={"function": profile})
    restored = ModalCall.model_validate_json(request.model_dump_json())
    assert isinstance(restored.function, ModalFunctionRuntime)
    assert restored.function.volumes == (_volume(),)
    assert restored.inert().header == request.inert().header


def test_missing_volume_endpoint_does_not_deploy_or_read_payloads(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    image, worker, tool = prepared
    publish_image(image, cache_root=tmp_path)
    names = tuple(
        package.name for package in image.startup.worker.compatibility.packages
    )
    monkeypatch.setattr(ModalRunner, "_providers", lambda _self: ())
    monkeypatch.setattr(runner, "requirements", lambda *_args: (names, (tool,)))
    monkeypatch.setattr(
        runner,
        "controller_compatibility",
        lambda *_args: image.startup.worker.compatibility,
    )
    monkeypatch.setattr(runner, "resolve_volume_mounts", lambda _bindings: (_volume(),))
    monkeypatch.setattr(
        ModalRunner, "_check_deployment", lambda *_args: ("missing", None)
    )
    provision = Mock(side_effect=AssertionError("unexpected provisioning"))
    monkeypatch.setattr(ModalRunner, "_prepare", provision)
    instance = ModalRunner(
        worker,
        "example",
        cache_root=tmp_path,
        volumes=(
            ModalVolumeBinding(name="files", environment_name="main", mount_path=MOUNT),
        ),
        external_files={"c" * 32: _files()},
    )
    with pytest.raises(ValueError, match="not prepared"):
        instance.resolve(compile_definition(DataTransformer), _resources())
    provision.assert_not_called()
