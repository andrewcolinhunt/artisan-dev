"""Capture local Hatch sources and build wheels in the qualified builder."""

from __future__ import annotations

import hashlib
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

from artisan.execution.environments.cache_entries import new_entry
from artisan.execution.environments.local_packages import (
    BACKEND_SCRIPT,
    HATCH_VERSION,
    LocalPackageSelection,
    backend_command,
    select_local_package,
    validate_source_profile,
)
from artisan.execution.environments.native_target import (
    native_executable,
    publish_native_environment,
    read_native_binding,
    verify_native_environment,
)
from artisan.execution.environments.pixi import install_locked, run_pixi
from artisan.execution.environments.preparation_lock import preparation_lock
from artisan.execution.environments.source import (
    CapturedEnvironment,
    EnvironmentInputs,
    capture_environment_source,
    read_environment_inputs,
)
from artisan.execution.environments.source_membership import package_root
from artisan.execution.environments.wheels import verify_wheel_metadata
from artisan.schemas.execution.prepared_environment import (
    NATIVE_BINDING_FILENAME,
    NATIVE_WHEEL_DIRECTORY,
    DerivedWheel,
    PreparedNativeEnvironment,
)
from artisan.schemas.operation_config.environment import Environment
from artisan.utils.hashing import canonical_json_bytes


@dataclass(frozen=True)
class _BuildSource:
    captured: CapturedEnvironment
    selections: tuple[LocalPackageSelection, ...]
    builder: PreparedNativeEnvironment | None


def capture_build_source(
    inputs: EnvironmentInputs, *, cache_root: Path, selected_platform: str
) -> _BuildSource:
    """Capture the source bytes and exact backend-selected package members."""
    if not inputs.packages:
        return _BuildSource(capture_environment_source(inputs), (), None)
    for package in inputs.packages:
        validate_source_profile(package_root(inputs, package.root), package)
    builder = prepare_wheel_builder(cache_root, selected_platform)
    selections = tuple(
        select_local_package(
            package_root(inputs, package.root),
            package,
            builder_python=native_executable(builder, "python"),
            exclude_root_manifest=(
                package.root == "."
                and inputs.declaration.manifest.name == "pyproject.toml"
            ),
        )
        for package in inputs.packages
    )
    captured = capture_environment_source(
        inputs, tuple(item.source for item in selections)
    )
    return _BuildSource(captured, selections, builder)


def prepare_wheel_builder(
    cache_root: Path, selected_platform: str
) -> PreparedNativeEnvironment:
    """Prepare or reuse the pinned, separately installed Hatch backend."""
    manifest_bytes = _builder_manifest(selected_platform)
    profile = hashlib.sha256(manifest_bytes).hexdigest()
    workspace = cache_root / "builders" / profile
    with preparation_lock(workspace) as lock:
        if (workspace / NATIVE_BINDING_FILENAME).exists():
            if (workspace / "pixi.toml").read_bytes() != manifest_bytes:
                msg = "Prepared build backend differs from the qualified static profile"
                raise ValueError(msg)
            inputs = read_environment_inputs(
                Environment.from_pixi(workspace / "pixi.toml"),
                platform=selected_platform,
            )
            target = read_native_binding(
                workspace, capture_environment_source(inputs).source, selected_platform
            )
            verify_native_environment(target)
            return target
        with new_entry(workspace):
            workspace.mkdir()
            manifest = workspace / "pixi.toml"
            manifest.write_bytes(manifest_bytes)
            run_pixi(["lock", "--no-config"], manifest, pass_fds=(lock,))
            install_locked(manifest, "default", preparation_lock=lock)
            inputs = read_environment_inputs(
                Environment.from_pixi(manifest), platform=selected_platform
            )
            prefix = workspace / ".pixi/envs/default"
            target = PreparedNativeEnvironment(
                source=capture_environment_source(inputs).source,
                platform=selected_platform,
                workspace=workspace,
                prefix=prefix,
            )
            publish_native_environment(target)
            verify_native_environment(target)
            return target


def build_wheels(
    build_source: _BuildSource,
    workspace: Path,
) -> tuple[tuple[DerivedWheel, ...], tuple[Path, ...]]:
    """Build each selected package from its captured workspace and record its bytes."""
    if not build_source.selections:
        return (), ()
    builder = build_source.builder
    assert builder is not None
    directory = workspace / NATIVE_WHEEL_DIRECTORY
    directory.mkdir()
    records, paths = [], []
    builder_digest = wheel_builder_digest(builder.platform)
    for selection in build_source.selections:
        result = backend_command(
            native_executable(builder, "python"),
            "build",
            workspace / selection.source.root,
            output=directory,
        )
        if len(result["wheels"]) != 1:
            msg = "Static Hatch preparation must produce one ordinary wheel per package"
            raise ValueError(msg)
        wheel = Path(result["wheels"][0]).resolve(strict=True)
        if wheel.parent != directory:
            msg = "Build backend produced a wheel outside its owned output directory"
            raise ValueError(msg)
        verify_wheel_metadata(
            wheel, selection.locked, source_version=selection.source.version
        )
        selected = {
            str(PurePosixPath(selection.source.root) / name)
            for name in selection.source.files
        }
        if (virtual_readme := selection.source.virtual_readme_placeholder) is not None:
            selected.add(virtual_readme)
        digest_files = [
            item.model_dump(mode="json")
            for item in build_source.captured.source.files
            if item.path in selected
        ]
        digest_input: object = (
            {
                "selected_manifest_sha256": (
                    build_source.captured.source.selected_manifest_sha256
                ),
                "files": digest_files,
            }
            if selection.source.root == "."
            and build_source.captured.source.manifest_name == "pyproject.toml"
            else digest_files
        )
        source_digest = hashlib.sha256(canonical_json_bytes(digest_input)).hexdigest()
        records.append(
            DerivedWheel(
                name=selection.locked.name,
                version=selection.source.version,
                source_root=selection.source.root,
                source_digest=source_digest,
                builder_digest=builder_digest,
                filename=wheel.name,
                sha256=hashlib.sha256(wheel.read_bytes()).hexdigest(),
            )
        )
        paths.append(wheel)
    return tuple(records), tuple(paths)


def builder_recipe_key() -> tuple[str, str]:
    """Return the active static builder script path and Hatch version."""
    return str(BACKEND_SCRIPT), HATCH_VERSION


def wheel_builder_digest(selected_platform: str) -> str:
    """Identify declared build inputs without depending on an installed builder.

    The prepared wheel descriptor uses this recipe identity and the exact
    output wheel hash. Builder cache cleanup does not invalidate prepared tools.
    """
    return hashlib.sha256(
        b"artisan.static-wheel-builder\0"
        + canonical_json_bytes(
            {
                "manifest": hashlib.sha256(
                    _builder_manifest(selected_platform)
                ).hexdigest(),
                "backend": hashlib.sha256(BACKEND_SCRIPT.read_bytes()).hexdigest(),
            }
        )
    ).hexdigest()


def wheel_builders_match(target: PreparedNativeEnvironment) -> bool:
    """Check recorded local wheels against the current declared build recipe."""
    if not target.wheels:
        return True
    expected = wheel_builder_digest(target.platform)
    return all(wheel.builder_digest == expected for wheel in target.wheels)


def _builder_manifest(selected_platform: str) -> bytes:
    return (
        '[workspace]\nname="artisan-static-hatch-builder"\nchannels=["conda-forge"]\n'
        f'platforms=["{selected_platform}"]\nrequires-pixi="==0.83.0"\n'
        '[dependencies]\npython="==3.12.12"\npip="==25.3"\n'
        f'[pypi-dependencies]\nhatchling="=={HATCH_VERSION}"\n'
    ).encode()
