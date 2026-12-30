"""Explicit native preparation and pure lookup of canonical Pixi software."""

from __future__ import annotations

import hashlib
import os
import tempfile
from dataclasses import dataclass
from pathlib import Path

from artisan.execution.environments import _wheel_builder
from artisan.execution.environments.cache_entries import (
    DEPENDENCY_ENTRIES,
    TARGET_ENTRIES,
    new_entry,
    use_entry,
)
from artisan.execution.environments.code_layer import create_code_layer
from artisan.execution.environments.native_activation import (
    capture_native_activation,
    load_native_activation,
    reject_activation_of_omitted_files,
    write_native_activation,
)
from artisan.execution.environments.native_target import (
    NATIVE_ACTIVATION_FILENAME,
    native_executable,
    publish_dependencies,
    publish_native_environment,
    read_native_binding,
    verify_dependencies,
    verify_native_environment,
)
from artisan.execution.environments.pixi import (
    PIXI_VERSION,
    install_locked,
    native_platform,
    pixi_version,
    run_pixi,
)
from artisan.execution.environments.preparation_lock import preparation_lock
from artisan.execution.environments.source import (
    CapturedEnvironment,
    EnvironmentInputs,
    base_dependency_paths,
    read_environment_inputs,
)
from artisan.execution.environments.source_membership import (
    MembershipCache,
    source_matches,
    verify_current_source,
)
from artisan.schemas.execution.prepared_environment import (
    NATIVE_BINDING_FILENAME,
    NATIVE_DEPENDENCIES_FILENAME,
    DerivedWheel,
    EnvironmentSource,
    PreparedDependencies,
    PreparedNativeEnvironment,
)
from artisan.schemas.operation_config.environment import Environment
from artisan.utils.hashing import canonical_json_bytes

BINDING_FILENAME = NATIVE_BINDING_FILENAME


@dataclass(frozen=True)
class _DependencyInputs:
    """The part of a captured project that its dependency entry holds."""

    paths: tuple[str, ...]
    placeholders: tuple[str, ...]
    skipped: tuple[str, ...]
    workspace_identity: tuple[str | None, ...]


def prepare_native_environment(
    declaration: Environment,
    *,
    cache_root: Path,
    pixi: Path | None = None,
    system_env: Path | None = None,
) -> PreparedNativeEnvironment:
    """Install a bounded snapshot at its final paths, then publish evidence.

    Dependencies are installed once for every target that locks the same ones.
    Local static Hatch packages are built from captured bytes and installed as
    ordinary wheels in the target's own code layer. The authored manifest and lock
    are never rewritten.
    """
    cache_root = cache_root.resolve()
    selected_platform = native_platform()
    pixi_version()
    inputs = read_environment_inputs(declaration, platform=selected_platform)
    build_source = _wheel_builder.capture_build_source(
        inputs, cache_root=cache_root, selected_platform=selected_platform
    )
    source = build_source.captured.source
    dependencies = _prepare_dependencies(
        build_source.captured,
        inputs,
        cache_root=cache_root,
        selected_platform=selected_platform,
        pixi=pixi,
        system_env=system_env,
    )
    code = _target_entry(cache_root, source, selected_platform)
    with preparation_lock(code) as lock:
        use_entry(code)
        if not (code / BINDING_FILENAME).exists():
            with new_entry(code):
                code.mkdir()
                wheels = _install_local_packages(
                    build_source, dependencies, code, preparation_lock=lock
                )
                verify_current_source(declaration, source, selected_platform)
                publish_native_environment(
                    PreparedNativeEnvironment(
                        source=source,
                        platform=selected_platform,
                        wheels=wheels,
                        workspace=dependencies.workspace,
                        prefix=dependencies.prefix,
                        code=code,
                    )
                )
        return _verify_binding(code, source, selected_platform)


def _prepare_dependencies(
    captured: CapturedEnvironment,
    inputs: EnvironmentInputs,
    *,
    cache_root: Path,
    selected_platform: str,
    pixi: Path | None,
    system_env: Path | None,
) -> PreparedDependencies:
    source = captured.source
    selected = _select_dependency_inputs(inputs, source)
    key = _dependency_key(source, selected, selected_platform)
    entry = cache_root / DEPENDENCY_ENTRIES / key
    dependencies = PreparedDependencies(
        name=source.name,
        manifest_name=source.manifest_name,
        platform=selected_platform,
        workspace=entry,
        prefix=entry / ".pixi/envs" / source.name,
    )
    with preparation_lock(entry) as lock:
        use_entry(entry)
        if not (entry / NATIVE_DEPENDENCIES_FILENAME).exists():
            with new_entry(entry):
                captured.write(
                    entry, only=selected.paths, placeholders=selected.placeholders
                )
                manifest = entry / source.manifest_name
                _validate_manifest(manifest)
                install_locked(
                    manifest,
                    source.name,
                    skip=selected.skipped,
                    preparation_lock=lock,
                )
                publish_dependencies(dependencies)
        verify_dependencies(dependencies)
        _ensure_native_activation(dependencies, pixi=pixi, system_env=system_env)
    reject_activation_of_omitted_files(
        dependencies,
        ({record.path for record in source.files} | set(source.readme_placeholders))
        - set(selected.paths),
    )
    return dependencies


def _select_dependency_inputs(
    inputs: EnvironmentInputs, source: EnvironmentSource
) -> _DependencyInputs:
    paths = base_dependency_paths(inputs.paths, source)
    return _DependencyInputs(
        paths=paths,
        placeholders=tuple(sorted(set(inputs.placeholders) - set(paths))),
        skipped=tuple(item.name for item in inputs.packages if not item.is_overlay),
        workspace_identity=inputs.workspace_identity,
    )


def _dependency_key(
    source: EnvironmentSource, selected: _DependencyInputs, selected_platform: str
) -> str:
    """Identify what Pixi reads when it installs and activates the dependencies."""
    return hashlib.sha256(
        b"artisan.native-dependencies\0"
        + canonical_json_bytes(
            {
                "layout": 1,
                "name": source.name,
                "manifest_name": source.manifest_name,
                "platform": selected_platform,
                "pixi_version": PIXI_VERSION,
                "selected_manifest_sha256": source.selected_manifest_sha256,
                "selected_lock_sha256": source.selected_lock_sha256,
                "files": [
                    record.model_dump(mode="json")
                    for record in source.files
                    if record.path in selected.paths
                ],
                "placeholders": selected.placeholders,
                "skipped": sorted(selected.skipped),
                "workspace_identity": selected.workspace_identity,
            }
        )
    ).hexdigest()


def _install_local_packages(
    build_source: _wheel_builder._BuildSource,
    dependencies: PreparedDependencies,
    code: Path,
    *,
    preparation_lock: int,
) -> tuple[DerivedWheel, ...]:
    if build_source.builder is None:
        return ()
    with tempfile.TemporaryDirectory(dir=code) as temporary:
        workspace = Path(temporary).resolve() / "workspace"
        build_source.captured.write(workspace)
        wheels, paths = _wheel_builder.build_wheels(build_source, workspace)
        create_code_layer(
            code,
            prefix=dependencies.prefix,
            wheels=paths,
            package_names=tuple(wheel.name for wheel in wheels),
            builder_python=native_executable(build_source.builder, "python"),
            preparation_lock=preparation_lock,
        )
    return wheels


def _ensure_native_activation(
    dependencies: PreparedDependencies,
    *,
    pixi: Path | None = None,
    system_env: Path | None = None,
) -> None:
    activation_path = dependencies.workspace / NATIVE_ACTIVATION_FILENAME
    if not activation_path.exists():
        activation = capture_native_activation(
            dependencies, pixi=pixi, system_env=system_env
        )
        write_native_activation(dependencies, activation)
        return
    load_native_activation(dependencies)


def lookup_native_environment(
    declaration: Environment, *, cache_root: Path
) -> PreparedNativeEnvironment:
    """Find exact prepared software with no subprocess, build, solve or install.

    Lookup checks captured files and a conservative bounded source membership
    inventory. New excluded files also require preparation; ordinary Python
    interpreter caches do not. No missing target falls back to host software.
    """
    selected_platform = native_platform()
    resolved_cache = cache_root.resolve()
    inputs = read_environment_inputs(declaration, platform=selected_platform)
    expected_package_roots = frozenset(package.root for package in inputs.packages)
    builder_digest = _wheel_builder.wheel_builder_digest(selected_platform)
    membership_cache: MembershipCache = {}
    root = resolved_cache / TARGET_ENTRIES
    for path in _iter_binding_paths(root):
        try:
            raw = path.read_bytes()
        except FileNotFoundError:
            continue
        target = PreparedNativeEnvironment.model_validate_json(raw)
        if not _candidate_matches_header(
            target,
            declaration=declaration,
            selected_platform=selected_platform,
            builder_digest=builder_digest,
            selected_manifest_sha256=inputs.selected_manifest_sha256,
            selected_lock_sha256=inputs.selected_lock_sha256,
            expected_package_roots=expected_package_roots,
        ):
            continue
        if source_matches(inputs, target.source, _membership_cache=membership_cache):
            return _verify_binding(path.parent, target.source, selected_platform)
    msg = "No compatible prepared native environment; call prepare explicitly"
    raise ValueError(msg)


def _iter_binding_paths(root: Path) -> list[Path]:
    try:
        with os.scandir(root) as scan:
            dirs = sorted(
                entry.path for entry in scan if entry.is_dir(follow_symlinks=False)
            )
    except FileNotFoundError:
        return []
    return [Path(directory) / BINDING_FILENAME for directory in dirs]


def _candidate_matches_header(
    target: PreparedNativeEnvironment,
    *,
    declaration: Environment,
    selected_platform: str,
    builder_digest: str,
    selected_manifest_sha256: str,
    selected_lock_sha256: str,
    expected_package_roots: frozenset[str],
) -> bool:
    if (
        target.platform != selected_platform
        or target.source.name != declaration.name
        or target.source.manifest_name != declaration.manifest.name
        or {package.root for package in target.source.packages}
        != expected_package_roots
    ):
        return False
    if target.wheels and any(
        wheel.builder_digest != builder_digest for wheel in target.wheels
    ):
        return False
    return not (
        selected_manifest_sha256
        and selected_lock_sha256
        and (
            target.source.selected_manifest_sha256 != selected_manifest_sha256
            or target.source.selected_lock_sha256 != selected_lock_sha256
        )
    )


def _target_entry(
    cache_root: Path, source: EnvironmentSource, selected_platform: str
) -> Path:
    descriptor = f"{source.digest}\0{selected_platform}"
    if source.packages:
        descriptor += f"\0{_wheel_builder.wheel_builder_digest(selected_platform)}"
    key = hashlib.sha256(descriptor.encode()).hexdigest()
    return cache_root / TARGET_ENTRIES / key


def _verify_binding(
    code: Path, source: EnvironmentSource, selected_platform: str
) -> PreparedNativeEnvironment:
    target = read_native_binding(code, source, selected_platform)
    if not _wheel_builder.wheel_builders_match(target):
        msg = "Prepared native binding does not match its source or final location"
        raise ValueError(msg)
    verify_native_environment(target)
    return target


def _validate_manifest(manifest: Path) -> None:
    run_pixi(["workspace", "name", "--no-config", "get"], manifest)
