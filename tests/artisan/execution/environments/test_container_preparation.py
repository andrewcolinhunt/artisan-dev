"""Immutable container metadata binds source evidence without implicit preparation."""

from __future__ import annotations

import fcntl
import hashlib
import json
from pathlib import Path
from unittest.mock import patch

import pytest

from artisan.execution.environments.cache_entries import use_file
from artisan.execution.environments.container_runtime import (
    ApptainerRuntime,
    DockerRuntime,
)
from artisan.execution.environments.container_source import (
    ContainerBuildInputs,
    container_recipe_digest,
)
from artisan.execution.environments.prepared_oci import (
    lookup_oci_environment,
    prepare_oci_environment,
    verify_oci_environment,
)
from artisan.execution.environments.prepared_sif import (
    SIF_CONVERSION_PROFILE,
    prepare_sif_environment,
    verify_sif_environment,
)
from artisan.execution.environments.source import (
    CapturedEnvironment,
    capture_environment_source,
    read_environment_inputs,
)
from artisan.schemas.execution.container_environment import (
    PreparedOCIEnvironment,
    PreparedSIFEnvironment,
)
from artisan.schemas.operation_config.environment import Environment
from artisan.utils.hashing import canonical_json_bytes


def test_oci_requires_immutable_binding_label(
    oci: PreparedOCIEnvironment, docker: DockerRuntime
) -> None:
    observed = {
        "Id": oci.image_id,
        "Os": "linux",
        "Config": {"Labels": {"org.artisan.prepared.payload": oci.payload_digest}},
    }
    with patch.object(DockerRuntime, "inspect_image", return_value=observed):
        verify_oci_environment(oci, docker=docker)
        changed = oci.model_copy(update={"recipe_sha256": "9" * 64})
        with pytest.raises(ValueError, match="identity changed"):
            verify_oci_environment(changed, docker=docker)


def test_sif_checks_completion_and_labels_without_hashing_bytes(
    sif: PreparedSIFEnvironment, docker: DockerRuntime
) -> None:
    runtime = ApptainerRuntime(docker.executable)
    metadata = {
        "data": {
            "attributes": {
                "labels": {"org.artisan.prepared.payload": sif.oci.payload_digest}
            }
        }
    }
    metadata["data"]["attributes"]["labels"].update(
        {
            "org.artisan.oci.source": sif.derivation.source_image_id,
            "org.artisan.oci.config": sif.derivation.source_config_sha256,
            "org.artisan.oci.rootfs": sif.derivation.rootfs_sha256,
        }
    )
    with patch("subprocess.check_output", return_value=json.dumps(metadata)) as inspect:
        verify_sif_environment(sif, apptainer=runtime)
        assert inspect.call_args.args[0][1:3] == ["inspect", "--json"]
        changed = sif.model_copy(
            update={"oci": sif.oci.model_copy(update={"recipe_sha256": "9" * 64})}
        )
        with pytest.raises(ValueError, match="completion record differs"):
            verify_sif_environment(changed, apptainer=runtime)
        changed = sif.model_copy(
            update={
                "oci": sif.oci.model_copy(update={"image_id": "sha256:" + "9" * 64}),
                "derivation": sif.derivation.model_copy(
                    update={"source_image_id": "sha256:" + "9" * 64}
                ),
            }
        )
        with pytest.raises(ValueError, match="completion record differs"):
            verify_sif_environment(changed, apptainer=runtime)
        sif.sif.write_bytes(b"changed image")
        with patch(
            "artisan.execution.environments.prepared_sif.file_digest",
            side_effect=AssertionError("installed SIF bytes read"),
        ):
            verify_sif_environment(sif, apptainer=runtime)
    with (
        use_file(sif.sif.parent).open("rb") as stream,
        pytest.raises(BlockingIOError),
    ):
        fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)


def test_oci_lookup_rejects_changed_source_without_building(
    tmp_path: Path,
    oci: PreparedOCIEnvironment,
    docker: DockerRuntime,
) -> None:
    source = tmp_path / "source"
    source.mkdir()
    (source / "pixi.toml").write_text(
        '[workspace]\nname="lookup"\nplatforms=["linux-64"]\n'
    )
    (source / "pixi.lock").write_text(
        json.dumps(
            {
                "version": 7,
                "environments": {"default": {"packages": {"linux-64": []}}},
                "packages": [],
            }
        )
    )
    declaration = Environment.from_pixi(source / "pixi.toml")
    captured = capture_environment_source(
        read_environment_inputs(declaration, platform="linux-64")
    )
    target = oci.model_copy(
        update={"native": oci.native.model_copy(update={"source": captured.source})}
    )
    cache = tmp_path / "cache"
    binding = cache / "oci/synthetic/binding.json"
    binding.parent.mkdir(parents=True)
    binding.write_text(target.model_dump_json())
    observed = {
        "Id": target.image_id,
        "Os": "linux",
        "Config": {"Labels": {"org.artisan.prepared.payload": target.payload_digest}},
    }
    with (
        patch.object(DockerRuntime, "inspect_image", return_value=observed),
        patch("subprocess.run", side_effect=AssertionError("provisioning")),
    ):
        assert (
            lookup_oci_environment(declaration, cache_root=cache, docker=docker)
            == target
        )
        # Comment-only manifest edits preserve sliced cache hit.
        (source / "pixi.toml").write_text(
            (source / "pixi.toml").read_text() + "# comment-only edit\n"
        )
        assert (
            lookup_oci_environment(declaration, cache_root=cache, docker=docker)
            == target
        )
        (source / "pixi.toml").write_text(
            (source / "pixi.toml").read_text() + '[dependencies]\npython = "3.12.*"\n'
        )
        with pytest.raises(ValueError, match="prepare it explicitly"):
            lookup_oci_environment(declaration, cache_root=cache, docker=docker)


def test_repeated_oci_prepare_reuses_before_building_packages(
    tmp_path: Path, oci: PreparedOCIEnvironment, docker: DockerRuntime
) -> None:
    source = tmp_path / "source"
    source.mkdir()
    (source / "pixi.toml").write_text(
        '[workspace]\nname="reuse"\nplatforms=["linux-64"]\n'
    )
    (source / "pixi.lock").write_text(
        json.dumps(
            {
                "version": 7,
                "environments": {"default": {"packages": {"linux-64": []}}},
                "packages": [],
            }
        )
    )
    declaration = Environment.from_pixi(source / "pixi.toml")
    captured = capture_environment_source(
        read_environment_inputs(declaration, platform="linux-64")
    )
    target = oci.model_copy(
        update={
            "native": oci.native.model_copy(update={"source": captured.source}),
            "recipe_sha256": container_recipe_digest(
                captured.source,
                (),
                base_image="artisan-environment-base:"
                + oci.base_image_id.removeprefix("sha256:"),
            ),
        }
    )
    binding = tmp_path / "oci/prepared/binding.json"
    binding.parent.mkdir(parents=True)
    binding.write_text(target.model_dump_json())
    base = {
        "Id": target.base_image_id,
        "Os": "linux",
        "Architecture": "amd64",
        "Config": {},
    }
    image = {
        "Id": target.image_id,
        "Os": "linux",
        "Config": {"Labels": {"org.artisan.prepared.payload": target.payload_digest}},
    }
    with (
        patch.object(DockerRuntime, "identity", return_value=target.build_runtime),
        patch.object(
            DockerRuntime,
            "inspect_image",
            side_effect=lambda selected: base if selected == "base" else image,
        ),
        patch(
            "artisan.execution.environments.prepared_oci.pixi_version",
            return_value=target.native.pixi_version,
        ),
        patch(
            "artisan.execution.environments.prepared_oci.capture_container_inputs",
            side_effect=AssertionError("package build"),
        ),
        patch("subprocess.run", side_effect=AssertionError("image build")),
    ):
        for _ in range(2):
            assert (
                prepare_oci_environment(
                    declaration, cache_root=tmp_path, docker=docker, base_image="base"
                )
                == target
            )


@pytest.mark.parametrize("field", ["base_image_id", "recipe_sha256", "build_runtime"])
def test_oci_prepare_cache_hit_must_match_requested_inputs(
    tmp_path: Path,
    oci: PreparedOCIEnvironment,
    docker: DockerRuntime,
    field: str,
) -> None:
    inputs = ContainerBuildInputs(
        CapturedEnvironment(oci.native.source, ()), (), (), oci.native.pixi_version
    )
    key = hashlib.sha256(
        canonical_json_bytes(
            {
                "source": oci.native.source.digest,
                "wheels": [],
                "base": oci.base_image_id,
                "recipe": oci.recipe_sha256,
                "runtime": oci.build_runtime.model_dump(mode="json"),
            }
        )
    ).hexdigest()
    changed = oci.model_copy(
        update={
            field: oci.build_runtime.model_copy(update={"version": "other"})
            if field == "build_runtime"
            else ("sha256:" if field == "base_image_id" else "") + "9" * 64
        }
    )
    binding = tmp_path / "oci" / key / "binding.json"
    binding.parent.mkdir(parents=True)
    binding.write_text(changed.model_dump_json())
    base = {
        "Id": oci.base_image_id,
        "Os": "linux",
        "Architecture": "amd64",
        "Config": {},
    }
    with (
        patch.object(DockerRuntime, "identity", return_value=oci.build_runtime),
        patch.object(DockerRuntime, "inspect_image", return_value=base),
        patch(
            "artisan.execution.environments.prepared_oci._reuse_oci_environment",
            return_value=None,
        ),
        patch(
            "artisan.execution.environments.prepared_oci.capture_container_inputs",
            return_value=inputs,
        ),
        patch(
            "artisan.execution.environments.prepared_oci._bind_base",
            return_value="synthetic-base",
        ),
        patch(
            "artisan.execution.environments.prepared_oci.write_container_recipe",
            return_value=oci.recipe_sha256,
        ),
        patch("artisan.execution.environments.prepared_oci.verify_oci_environment"),
        patch("subprocess.run", side_effect=AssertionError("build")),
        pytest.raises(ValueError, match="requested preparation inputs"),
    ):
        prepare_oci_environment(
            Environment.from_pixi(tmp_path / "pixi.toml"),
            cache_root=tmp_path,
            docker=docker,
            base_image="base",
        )


@pytest.mark.parametrize("field", ["oci", "build_runtime", "sif"])
def test_sif_prepare_cache_hit_must_match_requested_inputs(
    tmp_path: Path,
    sif: PreparedSIFEnvironment,
    docker: DockerRuntime,
    field: str,
) -> None:
    runtime = ApptainerRuntime(docker.executable)
    key = hashlib.sha256(
        canonical_json_bytes(
            {
                "oci": sif.oci.digest,
                "builder": sif.build_runtime.model_dump(mode="json"),
                "conversion": SIF_CONVERSION_PROFILE,
            }
        )
    ).hexdigest()
    binding = tmp_path / "sif-images" / key / "binding.json"
    binding.parent.mkdir(parents=True)
    target = sif.model_copy(update={"sif": binding.parent / "environment.sif"})
    changed = {
        "oci": target.oci.model_copy(update={"recipe_sha256": "9" * 64}),
        "build_runtime": target.build_runtime.model_copy(update={"version": "other"}),
        "sif": tmp_path / "other.sif",
    }[field]
    binding.write_text(target.model_copy(update={field: changed}).model_dump_json())
    with (
        patch.object(ApptainerRuntime, "identity", return_value=sif.build_runtime),
        patch("artisan.execution.environments.prepared_sif.verify_oci_environment"),
        patch("subprocess.run", side_effect=AssertionError("conversion")),
        pytest.raises(ValueError, match="requested source, builder or locator"),
    ):
        prepare_sif_environment(
            sif.oci, cache_root=tmp_path, docker=docker, apptainer=runtime
        )


def test_oci_and_sif_lookup_hit_cache_across_readme_edits(
    tmp_path: Path,
    oci: PreparedOCIEnvironment,
    sif: PreparedSIFEnvironment,
    docker: DockerRuntime,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from artisan.execution.environments.local_packages import (
        PackageStatRecord,
        current_python_tag,
        discover_package_inputs,
        write_package_stat_record,
    )
    from artisan.execution.environments.prepared_sif import (
        lookup_sif_source_environment,
    )
    from artisan.schemas.execution.prepared_environment import (
        DerivedWheel,
        LocalPackageSource,
    )

    monkeypatch.setattr(
        "artisan.execution.environments.prepared_oci.native_platform",
        lambda: "linux-64",
    )
    monkeypatch.setattr(
        "artisan.execution.environments.prepared_sif.native_platform",
        lambda: "linux-64",
    )

    source_dir = tmp_path / "source"
    (source_dir / "src/demo").mkdir(parents=True)
    (source_dir / "src/demo/__init__.py").write_text("X = 1\n")
    (source_dir / "README.md").write_text("# Container README v1\n")
    (source_dir / "pyproject.toml").write_text(
        '[build-system]\nrequires=["hatchling"]\nbuild-backend="hatchling.build"\n'
        '[project]\nname="demo"\nversion="0.1.0"\nreadme="README.md"\n'
        'requires-python=">=3.12"\n'
        '[tool.hatch.build.targets.wheel]\npackages=["src/demo"]\n'
        '[tool.pixi.workspace]\nname="demo"\nplatforms=["linux-64"]\n'
    )
    (source_dir / "pixi.lock").write_text(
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
    declaration = Environment.from_pixi(source_dir / "pyproject.toml")
    inputs = read_environment_inputs(declaration, platform="linux-64")
    wheel_sha = "b" * 64
    pkg = LocalPackageSource(
        root=".",
        name="demo",
        version="0.1.0",
        top_level_modules=("demo",),
        wheel_sha256=wheel_sha,
    )
    captured = capture_environment_source(inputs, (pkg,))
    wheel = DerivedWheel(
        name="demo",
        version="0.1.0",
        source_root=".",
        filename="demo-0.1.0-py3-none-any.whl",
        sha256=wheel_sha,
    )
    cache = tmp_path / "cache"
    discovered = discover_package_inputs(source_dir, compute_racy_hashes=True)
    write_package_stat_record(
        cache,
        PackageStatRecord(
            pkg_root=str(source_dir.resolve()),
            platform="linux-64",
            python_tag=current_python_tag(),
            captured_ns=discovered.captured_ns,
            packaging_manifest_sha256=discovered.packaging_manifest_sha256,
            watched_roots=discovered.watched_roots,
            used_fallback=discovered.used_fallback,
            entries=discovered.entries,
            name="demo",
            version="0.1.0",
            top_level_modules=("demo",),
            wheel_sha256=wheel_sha,
            wheel_filename=wheel.filename,
            requires_dist=(),
            requires_python=">=3.12",
        ),
    )
    oci_target = oci.model_copy(
        update={
            "native": oci.native.model_copy(
                update={"source": captured.source, "wheels": (wheel,)}
            ),
            "recipe_sha256": container_recipe_digest(
                captured.source,
                (wheel,),
                base_image="artisan-environment-base:"
                + oci.base_image_id.removeprefix("sha256:"),
            ),
        }
    )
    oci_binding = cache / "oci/demo/binding.json"
    oci_binding.parent.mkdir(parents=True)
    oci_binding.write_text(oci_target.model_dump_json())

    sif_dir = cache / "sif-images/demo"
    sif_dir.mkdir(parents=True)
    sif_file = sif_dir / "environment.sif"
    sif_file.write_bytes(b"synthetic sif")
    sif_target = sif.model_copy(
        update={
            "oci": oci_target,
            "sif": sif_file,
            "sha256": hashlib.sha256(sif_file.read_bytes()).hexdigest(),
        }
    )
    (sif_dir / "binding.json").write_text(sif_target.model_dump_json())

    observed_oci = {
        "Id": oci_target.image_id,
        "Os": "linux",
        "Config": {
            "Labels": {"org.artisan.prepared.payload": oci_target.payload_digest}
        },
    }
    base = {
        "Id": oci_target.base_image_id,
        "Os": "linux",
        "Architecture": "amd64",
        "Config": {},
    }
    sif_metadata = {
        "data": {
            "attributes": {
                "labels": {
                    "org.artisan.prepared.payload": oci_target.payload_digest,
                    "org.artisan.oci.source": sif_target.derivation.source_image_id,
                    "org.artisan.oci.config": sif_target.derivation.source_config_sha256,
                    "org.artisan.oci.rootfs": sif_target.derivation.rootfs_sha256,
                }
            }
        }
    }
    runtime = ApptainerRuntime(docker.executable)

    # Edit README in-place and via atomic rename: OCI lookup, OCI reuse, and SIF lookup all hit!
    (source_dir / "README.md").write_text("# Container README v2\n")
    tmp_readme = source_dir / "README.md.tmp"
    tmp_readme.write_text("# Container README v3 atomic\n")
    tmp_readme.replace(source_dir / "README.md")

    with (
        patch.object(DockerRuntime, "identity", return_value=oci_target.build_runtime),
        patch.object(
            DockerRuntime,
            "inspect_image",
            side_effect=lambda selected: base if selected == "base" else observed_oci,
        ),
        patch(
            "artisan.execution.environments.prepared_oci.pixi_version",
            return_value=oci_target.native.pixi_version,
        ),
        patch(
            "artisan.execution.environments.prepared_oci.capture_container_inputs",
            side_effect=AssertionError("rebuilt package after README edit"),
        ),
        patch("subprocess.run", side_effect=AssertionError("rebuilt container")),
        patch("subprocess.check_output", return_value=json.dumps(sif_metadata)),
    ):
        assert (
            lookup_oci_environment(declaration, cache_root=cache, docker=docker)
            == oci_target
        )
        assert (
            prepare_oci_environment(
                declaration, cache_root=cache, docker=docker, base_image="base"
            )
            == oci_target
        )
        assert (
            lookup_sif_source_environment(
                declaration, cache_root=cache, apptainer=runtime
            )
            == sif_target
        )
