"""Explicit native preparation and pure lookup of canonical Pixi software."""

from __future__ import annotations

import hashlib
import logging
import tempfile
from dataclasses import dataclass
from pathlib import Path

from pydantic import ValidationError

from artisan.execution.environments.cache_entries import (
    DEPENDENCY_ENTRIES,
    TARGET_ENTRIES,
    new_entry,
    use_entry,
)
from artisan.execution.environments.code_layer import create_code_layer
from artisan.execution.environments.local_packages import (
    build_local_packages,
    declared_readme_path,
    lookup_package_sources,
    package_root,
)
from artisan.execution.environments.native_activation import (
    capture_native_activation,
    load_native_activation,
    reject_activation_of_omitted_files,
    write_native_activation,
)
from artisan.execution.environments.native_target import (
    NATIVE_ACTIVATION_FILENAME,
    publish_dependencies,
    publish_native_environment,
    read_native_binding,
    verify_dependencies,
    verify_native_environment,
)
from artisan.execution.environments.pixi import (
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
    capture_environment_source,
    read_environment_inputs,
)
from artisan.schemas.execution.prepared_environment import (
    NATIVE_BINDING_FILENAME,
    NATIVE_DEPENDENCIES_FILENAME,
    EnvironmentSource,
    PreparedDependencies,
    PreparedNativeEnvironment,
    is_overlay_root,
)
from artisan.schemas.operation_config.environment import Environment
from artisan.utils.hashing import canonical_json_bytes

BINDING_FILENAME = NATIVE_BINDING_FILENAME
logger = logging.getLogger(__name__)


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
    Local PEP 517 packages are built into wheels with ``uv`` and installed into
    the target's own code layer. The authored manifest and lock are never
    rewritten.
    """
    cache_root = cache_root.resolve()
    cache_root.mkdir(parents=True, exist_ok=True)
    selected_platform = native_platform()
    current_pixi = pixi_version()
    inputs = read_environment_inputs(declaration, platform=selected_platform)
    reused = _reuse_native_environment(
        inputs,
        cache_root=cache_root,
        selected_platform=selected_platform,
        current_pixi=current_pixi,
        pixi=pixi,
        system_env=system_env,
    )
    if reused is not None:
        logger.info(
            "Reusing prepared native environment %r (%s)",
            declaration.name,
            selected_platform,
        )
        return reused

    with tempfile.TemporaryDirectory(
        prefix="artisan-wheels-", dir=cache_root
    ) as wheel_dir:
        if inputs.packages:
            logger.info(
                "Building %d local wheel(s) for environment %r",
                len(inputs.packages),
                declaration.name,
            )
        built = build_local_packages(
            inputs,
            output_dir=Path(wheel_dir),
            cache_root=cache_root,
            platform=selected_platform,
        )
        captured = capture_environment_source(inputs, built.sources)
        source = captured.source
        dependencies = _prepare_dependencies(
            captured,
            inputs,
            cache_root=cache_root,
            selected_platform=selected_platform,
            current_pixi=current_pixi,
            pixi=pixi,
            system_env=system_env,
        )
        code = _target_entry(cache_root, source, selected_platform)
        with preparation_lock(code) as lock:
            use_entry(code)
            existing_valid = False
            if (code / BINDING_FILENAME).is_file():
                try:
                    existing = PreparedNativeEnvironment.model_validate_json(
                        (code / BINDING_FILENAME).read_bytes()
                    )
                except (OSError, ValidationError):
                    existing = None
                existing_valid = (
                    existing is not None
                    and existing.pixi_version == current_pixi
                    and existing.workspace == dependencies.workspace
                )
            if not existing_valid:
                with new_entry(code):
                    code.mkdir()
                    if built.wheel_paths:
                        logger.info(
                            "Creating code layer with %d wheel(s) for environment %r",
                            len(built.wheel_paths),
                            source.name,
                        )
                        create_code_layer(
                            code,
                            prefix=dependencies.prefix,
                            wheels=built.wheel_paths,
                            package_names=tuple(wheel.name for wheel in built.wheels),
                            preparation_lock=lock,
                        )
                    publish_native_environment(
                        PreparedNativeEnvironment(
                            source=source,
                            platform=selected_platform,
                            pixi_version=current_pixi,
                            wheels=built.wheels,
                            workspace=dependencies.workspace,
                            prefix=dependencies.prefix,
                            code=code,
                        )
                    )
            return _verify_binding(code, source, selected_platform)


def _reuse_native_environment(
    inputs: EnvironmentInputs,
    *,
    cache_root: Path,
    selected_platform: str,
    current_pixi: str,
    pixi: Path | None,
    system_env: Path | None,
) -> PreparedNativeEnvironment | None:
    if not (cache_root / TARGET_ENTRIES).is_dir():
        return None
    packages = lookup_package_sources(
        inputs, platform=selected_platform, cache_root=cache_root
    )
    if packages is None:
        return None
    source = capture_environment_source(inputs, packages).source
    code = _target_entry(cache_root, source, selected_platform)
    binding_path = code / BINDING_FILENAME
    try:
        target = PreparedNativeEnvironment.model_validate_json(
            binding_path.read_bytes()
        )
    except (FileNotFoundError, OSError, ValidationError):
        return None
    if (
        target.pixi_version != current_pixi
        or target.source != source
        or target.platform != selected_platform
    ):
        return None
    if not (target.workspace / NATIVE_DEPENDENCIES_FILENAME).is_file():
        return None
    with preparation_lock(code):
        use_entry(code)
        if not binding_path.is_file():
            return None
        if not (target.workspace / NATIVE_DEPENDENCIES_FILENAME).is_file():
            return None
        use_entry(target.workspace)
        verified = _verify_binding(code, source, selected_platform)
    with preparation_lock(verified.workspace):
        _ensure_native_activation(
            verified.dependencies, pixi=pixi, system_env=system_env
        )
    return verified


def _prepare_dependencies(
    captured: CapturedEnvironment,
    inputs: EnvironmentInputs,
    *,
    cache_root: Path,
    selected_platform: str,
    current_pixi: str,
    pixi: Path | None,
    system_env: Path | None,
) -> PreparedDependencies:
    source = captured.source
    selected = _select_dependency_inputs(inputs, source)
    key = _dependency_key(source, selected, selected_platform, current_pixi)
    entry = cache_root / DEPENDENCY_ENTRIES / key
    dependencies = PreparedDependencies(
        name=source.name,
        manifest_name=source.manifest_name,
        platform=selected_platform,
        pixi_version=current_pixi,
        workspace=entry,
        prefix=entry / ".pixi/envs" / source.name,
    )
    with preparation_lock(entry) as lock:
        use_entry(entry)
        if not (entry / NATIVE_DEPENDENCIES_FILENAME).exists():
            logger.info(
                "Installing locked Pixi dependencies for environment %r (%s)",
                source.name,
                selected_platform,
            )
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
    omitted = ({record.path for record in source.files} - set(selected.paths)) | {
        package.root
        for package in source.packages
        if package.root != "." and not is_overlay_root(package.root)
    }
    for package in source.packages:
        if is_overlay_root(package.root):
            continue
        readme_rel = declared_readme_path(package_root(inputs, package.root))
        if readme_rel is None:
            continue
        readme_path = (
            readme_rel if package.root == "." else f"{package.root}/{readme_rel}"
        )
        if readme_path not in selected.paths:
            omitted.add(readme_path)
    reject_activation_of_omitted_files(dependencies, omitted)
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
    source: EnvironmentSource,
    selected: _DependencyInputs,
    selected_platform: str,
    pixi_ver: str = "unknown",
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
                "pixi_version": pixi_ver,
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
    """Find exact prepared software in O(1) with no subprocess, build, solve or install.

    Lookup checks captured files and host-local scoped package stat records.
    Unpackaged file and comment edits preserve the target key; code or packaged
    file edits fail fast instructing the user to re-run prepare explicitly.
    """
    selected_platform = native_platform()
    resolved_cache = cache_root.resolve()
    inputs = read_environment_inputs(declaration, platform=selected_platform)
    packages = lookup_package_sources(
        inputs, platform=selected_platform, cache_root=resolved_cache
    )
    if packages is None:
        msg = "No compatible prepared native environment; call prepare explicitly"
        raise ValueError(msg)
    source = capture_environment_source(inputs, packages).source
    code = _target_entry(resolved_cache, source, selected_platform)
    if not (code / BINDING_FILENAME).is_file():
        msg = "No compatible prepared native environment; call prepare explicitly"
        raise ValueError(msg)
    return _verify_binding(code, source, selected_platform)


def _target_entry(
    cache_root: Path, source: EnvironmentSource, selected_platform: str
) -> Path:
    descriptor = f"{source.digest}\0{selected_platform}"
    key = hashlib.sha256(descriptor.encode()).hexdigest()
    return cache_root / TARGET_ENTRIES / key


def _verify_binding(
    code: Path, source: EnvironmentSource, selected_platform: str
) -> PreparedNativeEnvironment:
    target = read_native_binding(code, source, selected_platform)
    verify_native_environment(target)
    return target


def _validate_manifest(manifest: Path) -> None:
    run_pixi(["workspace", "name", "--no-config", "get"], manifest)
