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
                source_fingerprint="9" * 64,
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
        "53dfa6b7a8c7f79ab22bbe299bd1f795cd271f721ae92ffb74d162755c8db902"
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
        "c24f971123ff860d820fa91c5327d1607d0be8e5ba6ed599e89201918529f7dd"
    )
    assert oci.payload_digest == (
        "e6a099398e71c856d5437feb0df61cbf16a35d99f665bd744b47d9d06ede20be"
    )
    assert sif.digest == (
        "def3cfce2f3ddc017893200c58a71068ac20e8002686de10db35c3f82c37dd01"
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


def test_unset_ignored_readme_is_not_serialized_and_set_value_binds_digests(
    native: PreparedNativeEnvironment,
) -> None:
    package = native.source.packages[0]
    assert "ignored_readme" not in package.model_dump()
    assert "ignored_readme" not in package.model_dump(mode="json")
    assert "ignored_readme" not in native.model_dump_json()

    with_readme_pkg = package.model_copy(update={"ignored_readme": "README.md"})
    with_readme_source = native.source.model_copy(
        update={"packages": (with_readme_pkg,)}
    )
    with_readme_native = native.model_copy(update={"source": with_readme_source})
    restored = PreparedNativeEnvironment.model_validate_json(
        with_readme_native.model_dump_json()
    )
    assert restored == with_readme_native
    assert restored.source.packages[0].ignored_readme == "README.md"
    assert with_readme_source.digest != native.source.digest
    assert with_readme_native.digest != native.digest
