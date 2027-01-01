"""Prepared software identities stay fixed for fixed inputs.

Cached results and deployed images are found through these digests. A change to
one of the expected values discards all of them.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from artisan.execution.environments.native import _target_entry
from artisan.schemas.execution.container_environment import (
    ContainerLauncherIdentity,
    OCIDerivation,
    PreparedOCIEnvironment,
    PreparedSIFEnvironment,
)
from artisan.schemas.execution.prepared_environment import (
    DerivedWheel,
    EnvironmentFile,
    EnvironmentSource,
    LocalPackageSource,
    PreparedNativeEnvironment,
)

WORKSPACE = Path("/opt/artisan/environment")


@pytest.fixture
def native() -> PreparedNativeEnvironment:
    module = "src/example/__init__.py"
    source = EnvironmentSource(
        manifest_name="pyproject.toml",
        name="default",
        selected_manifest_sha256="1" * 64,
        selected_lock_sha256="2" * 64,
        files=(EnvironmentFile(path=module, sha256="3" * 64, executable=0),),
        packages=(
            LocalPackageSource(
                name="example",
                version="1.0",
                root=".",
                top_level_modules=("example",),
                wheel_sha256="6" * 64,
            ),
        ),
    )
    wheel = DerivedWheel(
        name="example",
        version="1.0",
        source_root=".",
        filename="example-1.0-py3-none-any.whl",
        sha256="6" * 64,
    )
    return PreparedNativeEnvironment(
        source=source,
        platform="linux-64",
        pixi_version="0.83.0",
        wheels=(wheel,),
        workspace=WORKSPACE,
        prefix=WORKSPACE / ".pixi/envs/default",
    )


@pytest.fixture
def oci(native: PreparedNativeEnvironment) -> PreparedOCIEnvironment:
    return PreparedOCIEnvironment(
        native=native,
        image_id="sha256:" + "8" * 64,
        base_image_id="sha256:" + "9" * 64,
        recipe_sha256="a" * 64,
        build_runtime=ContainerLauncherIdentity(
            kind="docker", version="1", engine_id="engine"
        ),
    )


def test_native_digest_is_fixed(native: PreparedNativeEnvironment) -> None:
    assert native.digest == (
        "0a05e85b9277b5704f1246700dffd606997eb2264c3e8ae41b75e06c5be95048"
    )


def test_target_key_is_fixed(native: PreparedNativeEnvironment) -> None:
    source = native.source.model_copy(update={"files": (), "packages": ()})
    assert _target_entry(Path("/cache"), source, "linux-64") == Path(
        "/cache/targets/"
        "b960d39e6c2da68cc2ad5d9fc1ee7a3ac21d904ac8192b8ce2b4d7830933607d"
    )


def test_container_digests_are_fixed(oci: PreparedOCIEnvironment) -> None:
    sif = PreparedSIFEnvironment(
        oci=oci,
        derivation=OCIDerivation(
            source_image_id=oci.image_id,
            source_config_sha256="c" * 64,
            rootfs_sha256="d" * 64,
            flattened_image_id="sha256:" + "e" * 64,
            archive_sha256="f" * 64,
        ),
        sif=Path("/cache/sif/environment.sif"),
        sha256="0" * 64,
        build_runtime=ContainerLauncherIdentity(kind="apptainer", version="1"),
    )
    assert oci.digest == (
        "26d3a237c1046d69640ec4b6617957477e6dcf66091db4e562655289fcbca43f"
    )
    assert oci.payload_digest == (
        "2623f942158f600ef675457da9521e704e414cde6694dcdfedb802916e6ace73"
    )
    assert sif.digest == (
        "dc00eb75654c2aa0fdc1b6585534a2c0ae6dabf3f57a262a786e982d101b1dca"
    )


def test_code_location_does_not_change_native_digest(
    native: PreparedNativeEnvironment,
) -> None:
    layered = native.model_copy(update={"code": Path("/cache/targets/example")})
    assert layered.digest == native.digest


def test_unset_code_location_is_not_serialized(
    native: PreparedNativeEnvironment,
) -> None:
    assert "code" not in native.model_dump(mode="json")
    assert "code" not in native.model_dump_json()
    code = Path("/cache/targets/example")
    layered = native.model_copy(update={"code": code})
    restored = PreparedNativeEnvironment.model_validate_json(layered.model_dump_json())
    assert restored.code == code


def test_wheel_sha256_binds_digests_and_must_match_derived_wheel(
    native: PreparedNativeEnvironment,
) -> None:
    package = native.source.packages[0]
    changed_digest = "7" * 64
    updated_pkg = package.model_copy(update={"wheel_sha256": changed_digest})
    updated_source = native.source.model_copy(update={"packages": (updated_pkg,)})
    with pytest.raises(ValueError, match="Derived wheel identity differs"):
        PreparedNativeEnvironment(
            source=updated_source,
            platform=native.platform,
            pixi_version=native.pixi_version,
            wheels=native.wheels,
            workspace=native.workspace,
            prefix=native.prefix,
        )
    updated_wheel = native.wheels[0].model_copy(update={"sha256": changed_digest})
    updated_native = PreparedNativeEnvironment(
        source=updated_source,
        platform=native.platform,
        pixi_version=native.pixi_version,
        wheels=(updated_wheel,),
        workspace=native.workspace,
        prefix=native.prefix,
    )
    restored = PreparedNativeEnvironment.model_validate_json(
        updated_native.model_dump_json()
    )
    assert restored == updated_native
    assert restored.source.packages[0].wheel_sha256 == changed_digest
    assert updated_source.digest != native.source.digest
    assert updated_native.digest != native.digest
