"""Explicit native preparation and pure lookup of canonical Pixi software."""

from __future__ import annotations

import hashlib
import os
import stat
import tempfile
import threading
import time
from collections import OrderedDict
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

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
    use_native_environment,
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
    resolve_overlay_roots,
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

_StatStamp = tuple[int, int, int, int, int, int]
_RACY_WINDOW_NS = 50_000_000
_MAX_LOOKUP_CACHE = 128

_LookupCacheKey = tuple[str, str, str, tuple[str, ...], str, str, str]

_NATIVE_LOOKUP_CACHE_LOCK = threading.RLock()
_NATIVE_LOOKUP_CACHE: OrderedDict[_LookupCacheKey, _CachedLookup] = OrderedDict()


@dataclass(frozen=True)
class _LookupValidationSnapshot:
    source_roots: tuple[Path, ...]
    regular_files: tuple[tuple[str, _StatStamp], ...]
    directories: tuple[tuple[str, _StatStamp], ...]
    absent_paths: tuple[str, ...]
    absent_parent_ignores: tuple[str, ...]
    racy_files: tuple[tuple[str, str], ...]
    racy_directories: tuple[tuple[str, tuple[tuple[str, str], ...]], ...]
    backend_script: str
    backend_stat: _StatStamp
    hatch_version: str

    def is_valid(self) -> bool:
        lstat = os.lstat
        stat_fn = os.stat
        is_reg = stat.S_ISREG
        is_dir = stat.S_ISDIR
        try:
            if any(root.resolve() != root for root in self.source_roots):
                return False
            current_script, current_hatch = _wheel_builder.builder_recipe_key()
            if (
                self.backend_script != current_script
                or self.hatch_version != current_hatch
            ):
                return False
            info = lstat(self.backend_script)
            if not is_reg(info.st_mode) or _stat_stamp(info) != self.backend_stat:
                return False
            for path, expected in self.regular_files:
                info = lstat(path)
                if not is_reg(info.st_mode) or _stat_stamp(info) != expected:
                    return False
            for path, expected in self.directories:
                info = lstat(path)
                if not is_dir(info.st_mode) or _stat_stamp(info) != expected:
                    return False
            for path in self.absent_paths:
                try:
                    lstat(path)
                except FileNotFoundError:
                    continue
                return False
            for path in self.absent_parent_ignores:
                try:
                    stat_fn(path)
                except FileNotFoundError:
                    continue
                return False
            for path, expected_sha in self.racy_files:
                with open(path, "rb") as stream:
                    if (
                        hashlib.file_digest(stream, "sha256").hexdigest()
                        != expected_sha
                    ):
                        return False
            for path, expected_entries in self.racy_directories:
                if _dir_entries(path) != expected_entries:
                    return False
        except OSError:
            return False
        return True


@dataclass(frozen=True)
class _CachedLookup:
    target: PreparedNativeEnvironment
    snapshot: _LookupValidationSnapshot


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
    try:
        os.lstat(activation_path)
    except FileNotFoundError:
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
    backend_script, hatch_version = _wheel_builder.builder_recipe_key()
    cache_key: _LookupCacheKey | None = None
    if isinstance(declaration.manifest, Path):
        cache_key = (
            str(resolved_cache),
            str(declaration.manifest),
            declaration.name,
            tuple(str(path) for path in declaration.extra_packages),
            selected_platform,
            hatch_version,
            backend_script,
        )
        with _NATIVE_LOOKUP_CACHE_LOCK:
            cached = _NATIVE_LOOKUP_CACHE.get(cache_key)
        if cached is not None:
            use_native_environment(cached.target)
            if cached.snapshot.is_valid():
                with _NATIVE_LOOKUP_CACHE_LOCK:
                    if _NATIVE_LOOKUP_CACHE.get(cache_key) is cached:
                        _NATIVE_LOOKUP_CACHE.move_to_end(cache_key)
                return cached.target
            with _NATIVE_LOOKUP_CACHE_LOCK:
                if _NATIVE_LOOKUP_CACHE.get(cache_key) is cached:
                    del _NATIVE_LOOKUP_CACHE[cache_key]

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
            verified = _verify_binding(path.parent, target.source, selected_platform)
            if cache_key is not None:
                snapshot = _capture_lookup_snapshot(
                    declaration,
                    verified,
                    backend_script=backend_script,
                    hatch_version=hatch_version,
                )
                if snapshot is not None:
                    entry = _CachedLookup(verified, snapshot)
                    with _NATIVE_LOOKUP_CACHE_LOCK:
                        if len(_NATIVE_LOOKUP_CACHE) >= _MAX_LOOKUP_CACHE:
                            _NATIVE_LOOKUP_CACHE.popitem(last=False)
                        _NATIVE_LOOKUP_CACHE[cache_key] = entry
            return verified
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


def _stat_stamp(info: os.stat_result) -> _StatStamp:
    return (
        info.st_dev,
        info.st_ino,
        info.st_mtime_ns,
        info.st_ctime_ns,
        info.st_size,
        info.st_mode,
    )


def _lstat_reg_stamp(path: Path) -> _StatStamp:
    info = os.lstat(path)
    if not stat.S_ISREG(info.st_mode):
        msg = f"Expected regular non-symlink file: {path}"
        raise ValueError(msg)
    return _stat_stamp(info)


def _record_reg(
    reg_map: dict[str, _StatStamp],
    path: Path,
    *,
    capture_ns: int,
    racy_files: dict[str, str],
) -> None:
    key = str(path)
    if key in reg_map:
        return
    stamp = _lstat_reg_stamp(path)
    reg_map[key] = stamp
    if max(stamp[2], stamp[3]) >= capture_ns - _RACY_WINDOW_NS:
        with open(path, "rb") as stream:
            racy_files[key] = hashlib.file_digest(stream, "sha256").hexdigest()


def _dir_entries(path: str | Path) -> tuple[tuple[str, str], ...]:
    with os.scandir(path) as scan:
        entries = []
        for item in scan:
            kind = (
                "s"
                if item.is_symlink()
                else "d"
                if item.is_dir(follow_symlinks=False)
                else "f"
                if item.is_file(follow_symlinks=False)
                else "o"
            )
            entries.append((item.name, kind))
    entries.sort()
    return tuple(entries)


def _record_dir(
    dir_map: dict[str, _StatStamp],
    path: Path,
    *,
    capture_ns: int,
    racy_dirs: dict[str, tuple[tuple[str, str], ...]] | None,
) -> None:
    key = str(path)
    if key in dir_map:
        return
    info = os.lstat(path)
    if not stat.S_ISDIR(info.st_mode):
        msg = f"Expected non-symlink directory: {path}"
        raise ValueError(msg)
    stamp = _stat_stamp(info)
    dir_map[key] = stamp
    if (
        racy_dirs is not None
        and max(stamp[2], stamp[3]) >= capture_ns - _RACY_WINDOW_NS
    ):
        racy_dirs[key] = _dir_entries(path)


def _record_dir_chain(
    base: Path,
    relative: str,
    *,
    dir_map: dict[str, _StatStamp],
    capture_ns: int,
    racy_dirs: dict[str, tuple[tuple[str, str], ...]],
    include_leaf: bool = True,
) -> Path:
    current = base
    parts = relative.split("/")
    limit = len(parts) if include_leaf else len(parts) - 1
    for part in parts[:limit]:
        current = current / part
        _record_dir(dir_map, current, capture_ns=capture_ns, racy_dirs=racy_dirs)
    return base / relative


def _record_path_components_and_file(
    base: Path,
    relative: str,
    *,
    reg_map: dict[str, _StatStamp],
    dir_map: dict[str, _StatStamp],
    capture_ns: int,
    racy_files: dict[str, str],
    racy_dirs: dict[str, tuple[tuple[str, str], ...]],
) -> None:
    leaf = _record_dir_chain(
        base,
        relative,
        dir_map=dir_map,
        capture_ns=capture_ns,
        racy_dirs=racy_dirs,
        include_leaf=False,
    )
    _record_reg(reg_map, leaf, capture_ns=capture_ns, racy_files=racy_files)


def _record_scan_root(
    pkg_root: Path,
    scan_root: str,
    *,
    reg_map: dict[str, _StatStamp],
    dir_map: dict[str, _StatStamp],
    capture_ns: int,
    racy_files: dict[str, str],
    racy_dirs: dict[str, tuple[tuple[str, str], ...]],
) -> None:
    entry = _record_dir_chain(
        pkg_root,
        scan_root,
        dir_map=dir_map,
        capture_ns=capture_ns,
        racy_dirs=racy_dirs,
        include_leaf=False,
    )
    info = os.lstat(entry)
    if stat.S_ISREG(info.st_mode):
        _record_reg(reg_map, entry, capture_ns=capture_ns, racy_files=racy_files)
        return
    if not stat.S_ISDIR(info.st_mode):
        msg = f"Expected regular file or directory in scan root: {entry}"
        raise ValueError(msg)
    _record_dir(dir_map, entry, capture_ns=capture_ns, racy_dirs=racy_dirs)
    stack: list[Path] = [entry]
    while stack:
        current = stack.pop()
        with os.scandir(current) as scan:
            for item in scan:
                if item.is_symlink():
                    msg = "Bounded local source trees cannot contain symbolic links"
                    raise ValueError(msg)
                if item.is_dir(follow_symlinks=False):
                    if item.name == "__pycache__":
                        continue
                    child = Path(item.path)
                    _record_dir(
                        dir_map, child, capture_ns=capture_ns, racy_dirs=racy_dirs
                    )
                    stack.append(child)


def _capture_lookup_snapshot(
    declaration: Environment,
    target: PreparedNativeEnvironment,
    *,
    backend_script: str,
    hatch_version: str,
) -> _LookupValidationSnapshot | None:
    manifest = declaration.manifest
    if not isinstance(manifest, Path):
        return None
    source_root = manifest.parent
    if source_root.resolve() != source_root:
        return None
    capture_ns = time.time_ns()
    reg_map: dict[str, _StatStamp] = {}
    dir_map: dict[str, _StatStamp] = {}
    absent_lstat: set[str] = set()
    absent_parent_ignores: set[str] = set()
    racy_files: dict[str, str] = {}
    racy_dirs: dict[str, tuple[tuple[str, str], ...]] = {}

    try:
        overlay_roots = resolve_overlay_roots(declaration)
        source_roots = (source_root, *overlay_roots.values())
        if any(root.resolve() != root for root in source_roots):
            return None
        _record_dir(dir_map, source_root, capture_ns=capture_ns, racy_dirs=racy_dirs)
        for overlay_root in overlay_roots.values():
            _record_dir(
                dir_map, overlay_root, capture_ns=capture_ns, racy_dirs=racy_dirs
            )
        _record_reg(reg_map, manifest, capture_ns=capture_ns, racy_files=racy_files)
        _record_reg(
            reg_map,
            source_root / "pixi.lock",
            capture_ns=capture_ns,
            racy_files=racy_files,
        )
        for item in target.source.files:
            parts = PurePosixPath(item.path).parts
            overlay_prefix = f"{parts[0]}/{parts[1]}" if len(parts) > 2 else ""
            if overlay_prefix in overlay_roots:
                _record_path_components_and_file(
                    overlay_roots[overlay_prefix],
                    "/".join(parts[2:]),
                    reg_map=reg_map,
                    dir_map=dir_map,
                    capture_ns=capture_ns,
                    racy_files=racy_files,
                    racy_dirs=racy_dirs,
                )
            else:
                _record_path_components_and_file(
                    source_root,
                    item.path,
                    reg_map=reg_map,
                    dir_map=dir_map,
                    capture_ns=capture_ns,
                    racy_files=racy_files,
                    racy_dirs=racy_dirs,
                )
        for package in target.source.packages:
            if package.root in overlay_roots:
                pkg_root = overlay_roots[package.root]
            elif package.root == ".":
                pkg_root = source_root
            else:
                pkg_root = _record_dir_chain(
                    source_root,
                    package.root,
                    dir_map=dir_map,
                    capture_ns=capture_ns,
                    racy_dirs=racy_dirs,
                )
            _record_dir(dir_map, pkg_root, capture_ns=capture_ns, racy_dirs=racy_dirs)
            for scan_root in package.scan_roots:
                _record_scan_root(
                    pkg_root,
                    scan_root,
                    reg_map=reg_map,
                    dir_map=dir_map,
                    capture_ns=capture_ns,
                    racy_files=racy_files,
                    racy_dirs=racy_dirs,
                )
            for ignore_name in (".gitignore", ".hgignore"):
                ignore_path = pkg_root / ignore_name
                if ignore_path.exists() or ignore_path.is_symlink():
                    _record_reg(
                        reg_map,
                        ignore_path,
                        capture_ns=capture_ns,
                        racy_files=racy_files,
                    )
                else:
                    absent_lstat.add(str(ignore_path))
                    for parent in pkg_root.parents:
                        absent_parent_ignores.add(str(parent / ignore_name))

        assert target.code is not None
        for workspace_dir in (
            target.workspace.parent,
            target.workspace,
            target.workspace / ".pixi",
            target.workspace / ".pixi/envs",
            target.prefix,
            target.code.parent,
            target.code,
        ):
            _record_dir(
                dir_map,
                workspace_dir,
                capture_ns=capture_ns,
                racy_dirs=None,
            )
        for record in (
            target.code / BINDING_FILENAME,
            target.workspace / NATIVE_DEPENDENCIES_FILENAME,
            target.workspace / target.source.manifest_name,
        ):
            _record_reg(reg_map, record, capture_ns=capture_ns, racy_files=racy_files)
        activation_path = target.workspace / NATIVE_ACTIVATION_FILENAME
        try:
            _record_reg(
                reg_map,
                activation_path,
                capture_ns=capture_ns,
                racy_files=racy_files,
            )
        except FileNotFoundError:
            absent_lstat.add(str(activation_path))
        backend_stat = _lstat_reg_stamp(Path(backend_script))
    except (OSError, ValueError):
        return None
    return _LookupValidationSnapshot(
        source_roots=source_roots,
        regular_files=tuple(reg_map.items()),
        directories=tuple(dir_map.items()),
        absent_paths=tuple(sorted(absent_lstat)),
        absent_parent_ignores=tuple(sorted(absent_parent_ignores)),
        racy_files=tuple(racy_files.items()),
        racy_directories=tuple(racy_dirs.items()),
        backend_script=backend_script,
        backend_stat=backend_stat,
        hatch_version=hatch_version,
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
