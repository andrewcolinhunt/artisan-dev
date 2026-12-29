"""Canonical image lookup is pure and rejects changed or uncovered software."""

from __future__ import annotations

import hashlib
import json
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

from artisan.modal import image_store, resolution
from artisan.modal.bindings import (
    ImageEnvironment,
    ImageStartup,
    PreparedModalImage,
)
from artisan.modal.image_store import MissingPreparedImage, lookup_image, publish_image
from artisan.modal.preparation import BASE_IMAGE
from artisan.operations.examples.data_transformer import DataTransformer
from artisan.orchestration.runner_api import (
    DerivedWheel,
    Environment,
    EnvironmentSource,
    PreparedNativeEnvironment,
    RunnerResources,
    compile_definition,
)


def test_lookup_is_pure_and_call_count_does_not_require_another_image(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    binding, worker, tool = prepared
    publish_image(binding, cache_root=tmp_path)

    def forbidden(*_args: object, **_kwargs: object) -> None:
        message = "lookup attempted a subprocess"
        raise AssertionError(message)

    monkeypatch.setattr(subprocess, "run", forbidden)
    monkeypatch.setattr(subprocess, "Popen", forbidden)
    for tools in ((tool,), (tool, tool)):
        assert (
            lookup_image(
                worker, tools, package_names=("cloudpickle",), cache_root=tmp_path
            ).image
            == binding
        )
    with pytest.raises(MissingPreparedImage, match="prepare explicitly"):
        lookup_image(worker, (), package_names=("cloudpickle",), cache_root=tmp_path)


@pytest.mark.parametrize(
    "change", ["manifest", "lock", "tool", "package", "worker", "base"]
)
def test_lookup_rejects_changed_or_uncovered_requirements(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    tmp_path: Path,
    change: str,
) -> None:
    binding, worker, tool = prepared
    publish_image(binding, cache_root=tmp_path)
    names = ("cloudpickle",)
    base = BASE_IMAGE
    if change in {"manifest", "lock"}:
        if change == "manifest":
            path = tmp_path / "pixi.toml"
            path.write_text(path.read_text() + '\n[dependencies]\npython = "3.12.*"\n')
        else:
            path = tmp_path / "pixi.lock"
            doc = json.loads(path.read_text())
            doc["environments"]["worker"]["channels"] = [
                {"url": "https://example.test/c"}
            ]
            path.write_text(json.dumps(doc))
    elif change == "tool":
        tool = Environment.from_pixi(tmp_path / "pixi.toml", name="other")
    elif change == "package":
        names = ("uncovered-application",)
    elif change == "worker":
        worker = tool
    else:
        base = "example@sha256:" + "f" * 64
    with pytest.raises(ValueError, match="prepare explicitly"):
        lookup_image(
            worker, (tool,), package_names=names, cache_root=tmp_path, base_image=base
        )


def test_explicit_reprepare_replaces_same_request_binding(
    prepared: tuple[PreparedModalImage, Environment, Environment], tmp_path: Path
) -> None:
    first, worker, tool = prepared
    second = first.model_copy(update={"image_id": "im-reprepared"})
    assert publish_image(first, cache_root=tmp_path) == publish_image(
        second, cache_root=tmp_path
    )
    assert (
        lookup_image(
            worker, (tool,), package_names=("cloudpickle",), cache_root=tmp_path
        ).image
        == second
    )


def test_shared_declarations_resolve_once_then_bind_without_authored_files(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    image, worker, tool = prepared
    publish_image(image, cache_root=tmp_path)
    monkeypatch.setattr(
        "artisan.execution.environments.container_source.native_platform",
        lambda: "osx-arm64",
    )
    verify = image_store.verify_container_source
    observed = []

    def capture(
        declaration: Environment, source: EnvironmentSource, platform: str
    ) -> None:
        observed.append(declaration)
        assert platform == "linux-64"
        verify(declaration, source, platform)

    monkeypatch.setattr(image_store, "verify_container_source", capture)
    selected = lookup_image(
        worker, (worker, tool, tool), package_names=(), cache_root=tmp_path
    )
    assert observed == [worker, tool]
    for name in ("pixi.toml", "pixi.lock"):
        (tmp_path / name).unlink()
    monkeypatch.setattr(
        resolution,
        "select_tool_environments",
        lambda _plan: (
            SimpleNamespace(call_path=("a",), declaration=worker),
            SimpleNamespace(call_path=("b",), declaration=worker),
            SimpleNamespace(call_path=("c",), declaration=tool),
            SimpleNamespace(call_path=("d",), declaration=tool),
        ),
    )
    compatibility = image.startup.worker.compatibility
    assert compatibility is not None
    software = resolution.bind_software(
        compile_definition(DataTransformer),
        selected,
        compatibility,
        RunnerResources(cpus=1, memory_gb=1, gpus=0),
        (),
    )
    targets = tuple(binding.target for binding in software.local.tools)
    assert targets[0] is targets[1] is software.local.worker
    assert targets[2] is targets[3] is selected.targets[tool]
    assert targets[2] is not targets[0]
    assert observed == [worker, tool]
    with pytest.raises(MissingPreparedImage, match="prepare explicitly"):
        lookup_image(worker, (tool,), package_names=(), cache_root=tmp_path)


def test_equivalent_authored_locations_share_one_image_target(
    prepared: tuple[PreparedModalImage, Environment, Environment], tmp_path: Path
) -> None:
    image, worker, tool = prepared
    publish_image(image, cache_root=tmp_path)
    other = tmp_path / "another-operation"
    other.mkdir()
    for name in ("pixi.toml", "pixi.lock"):
        (other / name).write_bytes((tmp_path / name).read_bytes())
    equivalent = Environment.from_pixi(other / "pixi.toml", name=tool.name)
    selected = lookup_image(
        worker, (tool, equivalent), package_names=(), cache_root=tmp_path
    )
    assert selected.targets[tool] is selected.targets[equivalent]


def test_ambiguous_and_corrupt_bindings_are_errors_not_missing_images(
    prepared: tuple[PreparedModalImage, Environment, Environment], tmp_path: Path
) -> None:
    image, worker, tool = prepared
    original = publish_image(image, cache_root=tmp_path)
    duplicate = original.parent.with_name("duplicate") / "binding.json"
    duplicate.parent.mkdir()
    duplicate.write_bytes(original.read_bytes())
    with pytest.raises(ValueError, match="Ambiguous") as ambiguous:
        lookup_image(worker, (tool,), package_names=(), cache_root=tmp_path)
    assert not isinstance(ambiguous.value, MissingPreparedImage)
    duplicate.write_text("not a completed image binding")
    with pytest.raises(ValueError, match="Invalid JSON") as corrupt:
        lookup_image(worker, (tool,), package_names=(), cache_root=tmp_path)
    assert not isinstance(corrupt.value, MissingPreparedImage)


def test_exact_target_set_matching_disambiguates_worker_and_tool_images(
    prepared: tuple[PreparedModalImage, Environment, Environment], tmp_path: Path
) -> None:
    image_tool_a, worker, tool_a = prepared
    worker_env = image_tool_a.startup.layout.worker
    worker_layout = image_tool_a.startup.layout.model_copy(
        update={"environments": (worker_env,)}
    )
    image_worker_only = image_tool_a.model_copy(
        update={
            "image_id": "im-workeronly",
            "startup": image_tool_a.startup.model_copy(
                update={
                    "layout": worker_layout,
                    "targets": (image_tool_a.startup.worker,),
                    "activation_sha256": hashlib.sha256(
                        worker_layout.activation_config()
                    ).hexdigest(),
                }
            ),
        }
    )

    # Create a second tool environment (tool_b) in a distinct manifest.
    other_dir = tmp_path / "tool-b"
    other_dir.mkdir()
    (other_dir / "pixi.toml").write_text(
        (tmp_path / "pixi.toml").read_text().replace("tool", "tool_b")
    )
    (other_dir / "pixi.lock").write_text(
        (tmp_path / "pixi.lock").read_text().replace("tool", "tool_b")
    )
    from artisan.execution.environments.source import (
        capture_environment_source,
        read_environment_inputs,
    )

    tool_b = Environment.from_pixi(other_dir / "pixi.toml", name="tool_b")
    source_b = capture_environment_source(
        read_environment_inputs(tool_b, platform="linux-64")
    ).source
    env_b = ImageEnvironment(source=source_b, wheels=())
    envs_b = tuple(sorted((worker_env, env_b), key=lambda e: e.source.digest))
    layout_b = image_tool_a.startup.layout.model_copy(update={"environments": envs_b})
    target_b = PreparedNativeEnvironment(
        source=env_b.source,
        platform="linux-64",
        workspace=env_b.workspace,
        prefix=env_b.prefix,
        compatibility=None,
    )
    targets_b = tuple(
        image_tool_a.startup.worker
        if item.source.digest == worker_env.source.digest
        else target_b
        for item in envs_b
    )
    image_tool_b = image_tool_a.model_copy(
        update={
            "image_id": "im-toolb",
            "startup": image_tool_a.startup.model_copy(
                update={
                    "layout": layout_b,
                    "targets": targets_b,
                    "activation_sha256": hashlib.sha256(
                        layout_b.activation_config()
                    ).hexdigest(),
                }
            ),
        }
    )

    publish_image(image_worker_only, cache_root=tmp_path)
    publish_image(image_tool_a, cache_root=tmp_path)
    publish_image(image_tool_b, cache_root=tmp_path)

    assert (
        lookup_image(
            worker, (), package_names=("cloudpickle",), cache_root=tmp_path
        ).image
        == image_worker_only
    )
    assert (
        lookup_image(
            worker, (tool_a,), package_names=("cloudpickle",), cache_root=tmp_path
        ).image
        == image_tool_a
    )
    assert (
        lookup_image(
            worker, (tool_b,), package_names=("cloudpickle",), cache_root=tmp_path
        ).image
        == image_tool_b
    )


def _image_with_builder(
    image: PreparedModalImage, builder_digest: str
) -> PreparedModalImage:
    source = EnvironmentSource.model_validate(
        {
            **image.startup.worker.source.model_dump(),
            "files": [{"path": "example.py", "sha256": "a" * 64}],
            "packages": [
                {
                    "root": ".",
                    "name": "example",
                    "version": "1.0",
                    "files": ["example.py"],
                    "payloads": [{"path": "example.py", "source": "example.py"}],
                    "scan_roots": ["example.py"],
                    "membership_sha256": "a" * 64,
                }
            ],
        }
    )
    environment = ImageEnvironment(
        source=source,
        wheels=(
            DerivedWheel(
                name="example",
                version="1.0",
                source_root=".",
                source_digest=source.digest,
                builder_digest=builder_digest,
                filename="example-1.0-py3-none-any.whl",
                sha256="b" * 64,
            ),
        ),
        is_worker=True,
    )
    layout = image.startup.layout.model_copy(
        update={"worker_source": source.digest, "environments": (environment,)}
    )
    startup = ImageStartup(
        layout=layout,
        targets=(
            PreparedNativeEnvironment(
                source=source,
                wheels=environment.wheels,
                platform="linux-64",
                workspace=environment.workspace,
                prefix=environment.prefix,
                compatibility=image.startup.worker.compatibility,
            ),
        ),
        launcher=image.startup.launcher,
        runtime=image.startup.runtime,
        activation_sha256=hashlib.sha256(layout.activation_config()).hexdigest(),
    )
    return image.model_copy(update={"startup": startup})


def test_builder_recipe_changes_require_new_image_without_overwriting_old_target(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    image, worker, _ = prepared
    first = _image_with_builder(image, "c" * 64)
    old_record = publish_image(first, cache_root=tmp_path)
    monkeypatch.setattr(image_store, "verify_container_source", lambda *_args: None)
    monkeypatch.setattr(image_store, "wheel_builder_digest", lambda _platform: "c" * 64)
    assert (
        lookup_image(worker, (), package_names=(), cache_root=tmp_path).image == first
    )

    monkeypatch.setattr(image_store, "wheel_builder_digest", lambda _platform: "d" * 64)
    with pytest.raises(MissingPreparedImage, match="prepare explicitly"):
        lookup_image(worker, (), package_names=(), cache_root=tmp_path)

    second = _image_with_builder(image, "d" * 64)
    assert publish_image(second, cache_root=tmp_path) != old_record
    assert (
        lookup_image(worker, (), package_names=(), cache_root=tmp_path).image == second
    )
    assert PreparedModalImage.model_validate_json(old_record.read_bytes()) == first


def test_lookup_image_hits_cached_modal_image_across_readme_edits(
    prepared: tuple[PreparedModalImage, Environment, Environment],
    tmp_path: Path,
) -> None:
    from artisan.execution.environments.source import (
        capture_environment_source,
        read_environment_inputs,
    )
    from artisan.execution.environments.source_membership import source_membership
    from artisan.orchestration.runner_api import wheel_builder_digest
    from artisan.schemas.execution.prepared_environment import (
        LocalPackageSource,
        SourcePayload,
    )

    image, _, _ = prepared
    src = tmp_path / "modal-pkg"
    (src / "src/demo").mkdir(parents=True)
    (src / ".gitignore").write_text("__pycache__/\n")
    (src / "src/demo/__init__.py").write_text("VALUE = 1\n")
    (src / "README.md").write_text("# Modal package README v1\n")
    (src / "pyproject.toml").write_text(
        '[build-system]\nrequires=["hatchling==1.31.0"]\nbuild-backend="hatchling.build"\n'
        '[project]\nname="demo"\nversion="0.1.0"\nreadme="README.md"\n'
        'requires-python=">=3.12"\n'
        '[tool.hatch.build.targets.wheel]\npackages=["src/demo"]\n'
        '[tool.pixi.workspace]\nname="demo"\nplatforms=["linux-64"]\n'
    )
    (src / "pixi.lock").write_text(
        json.dumps(
            {
                "version": 7,
                "environments": {
                    "default": {"packages": {"linux-64": [{"pypi": "./"}]}}
                },
                "packages": [
                    {"pypi": "./", "name": "demo", "requires_python": ">=3.12"}
                ],
            }
        )
    )
    worker = Environment.from_pixi(src / "pyproject.toml")
    inputs = read_environment_inputs(worker, platform="linux-64")
    pkg = LocalPackageSource(
        root=".",
        name="demo",
        version="0.1.0",
        files=(".gitignore", "src/demo/__init__.py"),
        payloads=(
            SourcePayload(path="demo/__init__.py", source="src/demo/__init__.py"),
        ),
        scan_roots=("src/demo",),
        membership_sha256=source_membership(src, ("src/demo",)),
        readme_placeholder="README.md",
    )
    source = capture_environment_source(inputs, (pkg,)).source
    wheel = DerivedWheel(
        name="demo",
        version="0.1.0",
        source_root=".",
        source_digest="a" * 64,
        builder_digest=wheel_builder_digest("linux-64"),
        filename="demo-0.1.0-py3-none-any.whl",
        sha256="b" * 64,
    )
    env = ImageEnvironment(source=source, wheels=(wheel,), is_worker=True)
    layout = image.startup.layout.model_copy(
        update={"worker_source": source.digest, "environments": (env,)}
    )
    target = PreparedNativeEnvironment(
        source=source,
        wheels=(wheel,),
        platform="linux-64",
        workspace=env.workspace,
        prefix=env.prefix,
        compatibility=image.startup.worker.compatibility,
    )
    modal_image = image.model_copy(
        update={
            "startup": ImageStartup(
                layout=layout,
                targets=(target,),
                launcher=image.startup.launcher,
                runtime=image.startup.runtime,
                activation_sha256=hashlib.sha256(
                    layout.activation_config()
                ).hexdigest(),
            )
        }
    )
    cache_root = tmp_path / "modal-cache"
    publish_image(modal_image, cache_root=cache_root)

    assert (
        lookup_image(worker, (), package_names=(), cache_root=cache_root).image
        == modal_image
    )
    # In-place edit and atomic rename of README both hit the published Modal image.
    (src / "README.md").write_text("# Modal package README v2\n")
    assert (
        lookup_image(worker, (), package_names=(), cache_root=cache_root).image
        == modal_image
    )
    tmp_readme = src / "README.md.tmp"
    tmp_readme.write_text("# Modal package README v3 atomic\n")
    tmp_readme.replace(src / "README.md")
    assert (
        lookup_image(worker, (), package_names=(), cache_root=cache_root).image
        == modal_image
    )
    # Editing packaged Python code invalidates Modal image lookup.
    (src / "src/demo/__init__.py").write_text("VALUE = 2\n")
    with pytest.raises(MissingPreparedImage, match="prepare explicitly"):
        lookup_image(worker, (), package_names=(), cache_root=cache_root)
