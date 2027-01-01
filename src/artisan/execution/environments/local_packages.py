"""Build standard PEP 517 local wheels with uv and detect scoped source drift."""

from __future__ import annotations

import fnmatch
import hashlib
import importlib.metadata
import os
import platform as std_platform
import shutil
import stat
import subprocess
import sys
import tempfile
import time
import tomllib
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any, Literal

import pathspec
from packaging.requirements import Requirement
from packaging.utils import canonicalize_name
from packaging.version import Version
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from artisan.execution.environments.cache_entries import (
    PACKAGE_STAT_ENTRIES,
    WHEEL_ENTRIES,
    new_entry,
    use_entry,
)
from artisan.execution.environments.pixi import native_platform
from artisan.execution.environments.preparation_lock import (
    preparation_lock as entry_preparation_lock,
)
from artisan.execution.environments.source import (
    EnvironmentInputs,
    LocalPackageInput,
    capture_environment_source,
    project_package_manifest_digest,
    relative_path,
    source_entry,
)
from artisan.execution.environments.wheels import (
    read_wheel_metadata,
    semantic_wheel_digest,
    uv_executable,
    verify_package_metadata,
    wheel_contents,
    wheel_top_levels,
)
from artisan.schemas.execution.prepared_environment import (
    NATIVE_ACTIVATION_FILENAME,
    NATIVE_BINDING_FILENAME,
    NATIVE_DEPENDENCIES_FILENAME,
    NATIVE_OVERLAY_DIRECTORY,
    NATIVE_PENDING_FILENAME,
    NATIVE_WHEEL_DIRECTORY,
    DerivedWheel,
    EnvironmentSource,
    LocalPackageSource,
)
from artisan.utils.hashing import canonical_json_bytes

IGNORED_SOURCE_DIRS = frozenset(
    {
        ".git",
        ".hg",
        ".svn",
        ".pixi",
        "__pycache__",
        "dist",
        "build",
        ".eggs",
        ".mypy_cache",
        ".pytest_cache",
        ".ruff_cache",
        ".venv",
        "venv",
        ".tox",
        ".nox",
        "node_modules",
        "_build",
        NATIVE_WHEEL_DIRECTORY,
        NATIVE_OVERLAY_DIRECTORY,
    }
)
_IGNORED_ROOT_FILES = frozenset(
    {
        "pixi.lock",
        NATIVE_BINDING_FILENAME,
        NATIVE_DEPENDENCIES_FILENAME,
        NATIVE_PENDING_FILENAME,
        NATIVE_ACTIVATION_FILENAME,
    }
)
_NON_PACKAGED_FALLBACK_DIRS = frozenset(
    {
        "runs",
        "docs",
        "doc",
        "tests",
        "test",
        "examples",
        "demos",
        "notebooks",
        "scratch",
        "outputs",
        "out",
        "slurm_logs",
    }
)
_LICENSE_FILE_PREFIXES = ("LICENSE", "LICENCE", "COPYING", "NOTICE", "AUTHORS")
_RACY_WINDOW_NS = 50_000_000
_GLOB_CHARS = frozenset("*?[")

_GitIgnoreRule = tuple[Path, pathspec.GitIgnoreSpec]


class StatEntry(BaseModel):
    """One stat observation for a file or symbolic link inside a local package."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    rel_path: str
    kind: Literal["file", "symlink"]
    size: int | None = None
    mtime_ns: int | None = None
    exec_bit: bool | None = None
    racy_sha256: str | None = None
    link_target: str | None = None


class PackageStatRecord(BaseModel):
    """Host-local stat snapshot mapping a package directory to built wheel facts."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    pkg_root: str
    platform: str
    python_tag: str
    captured_ns: int
    packaging_manifest_sha256: str | None
    watched_roots: tuple[str, ...]
    used_fallback: bool = False
    entries: tuple[StatEntry, ...]
    name: str
    version: str
    top_level_modules: tuple[str, ...]
    wheel_sha256: str = Field(pattern=r"^[0-9a-f]{64}$", strict=True)
    wheel_filename: str
    requires_dist: tuple[str, ...] = ()
    requires_python: str | None = None


@dataclass(frozen=True)
class DiscoveredPackageInputs:
    """Scoped package inputs discovered without invoking a build backend."""

    packaging_manifest_sha256: str | None
    watched_roots: tuple[str, ...]
    used_fallback: bool
    entries: tuple[StatEntry, ...]
    captured_ns: int


@dataclass(frozen=True)
class BuiltLocalPackages:
    """Built PEP 517 wheels paired with their captured package descriptors."""

    sources: tuple[LocalPackageSource, ...]
    wheels: tuple[DerivedWheel, ...]
    wheel_paths: tuple[Path, ...]


@dataclass(frozen=True)
class _DiscoveryPlan:
    use_fallback: bool
    apply_gitignore_standard: bool
    apply_gitignore_fallback: bool
    standard_roots: tuple[str, ...]
    standard_globs: tuple[str, ...]
    override_roots: tuple[str, ...]
    override_globs: tuple[str, ...]
    watched_roots: tuple[str, ...]


def current_python_tag() -> str:
    """Return the active interpreter tag used to partition host stat records."""
    cache_tag = sys.implementation.cache_tag or "unknown"
    return f"{std_platform.python_implementation()}-{std_platform.python_version()}-{cache_tag}"


def package_root(inputs: EnvironmentInputs, name: str) -> Path:
    """Resolve the host filesystem root of a local or overlay package."""
    overlay = dict(inputs.overlay_roots).get(name)
    if overlay is not None:
        return overlay
    root = inputs.root if name == "." else source_entry(inputs.root, name)
    if not isinstance(root, Path):
        msg = (
            "Local source builds require filesystem packages; "
            "use a published wheel for packaged resources"
        )
        raise ValueError(msg)
    return root


def declared_readme_path(root: Path) -> str | None:
    """Return the package-root-relative ``[project].readme`` path, if declared."""
    document = _read_pyproject(root)
    if document is None:
        return None
    return _declared_readme_from_document(document)


def package_stat_path(
    cache_root: Path,
    pkg_root: Path,
    *,
    selected_platform: str,
    python_tag: str | None = None,
) -> Path:
    """Return the host-local stat record path for ``(pkg_root, platform, python_tag)``."""
    resolved = str(pkg_root.resolve())
    tag = python_tag or current_python_tag()
    key = hashlib.sha256(
        canonical_json_bytes([resolved, selected_platform, tag])
    ).hexdigest()
    return cache_root / PACKAGE_STAT_ENTRIES / f"{key}.json"


def wheel_cache_entry(cache_root: Path, wheel_sha256: str) -> Path:
    """Return the content-addressed wheel cache directory for ``wheel_sha256``."""
    return cache_root / WHEEL_ENTRIES / wheel_sha256


def discover_package_inputs(
    root: Path,
    *,
    include_readme_for_build: bool = False,
    force_fallback: bool = False,
    exclude_dirs: frozenset[Path] = frozenset(),
    compute_racy_hashes: bool = False,
) -> DiscoveredPackageInputs:
    """Discover packaging-relevant files under ``root`` without running a backend.

    Uses declared PEP 517 package roots for known pure-Python backends without
    ``setup.py``, ``MANIFEST.in``, or Hatch build hooks, and falls back to a
    pruned root walk otherwise. Respects backend-specific ``.gitignore`` rules
    while never pruning explicit override targets or license files.
    """
    if not root.is_dir():
        msg = f"Local package directory does not exist: {root}"
        raise ValueError(msg)
    captured_ns = time.time_ns()
    document = _read_pyproject(root)
    packaging_manifest_sha256 = (
        project_package_manifest_digest(document) if document is not None else None
    )
    declared_readme = (
        _declared_readme_from_document(document) if document is not None else None
    )
    plan = _plan_package_roots(
        root,
        document,
        declared_readme=declared_readme,
        include_readme_for_build=include_readme_for_build,
        force_fallback=force_fallback,
    )
    base_specs = (
        _load_base_gitignore_specs(root)
        if plan.apply_gitignore_standard or plan.apply_gitignore_fallback
        else ()
    )
    found: dict[str, StatEntry] = {}

    if plan.use_fallback:
        _walk_target(
            root,
            ".",
            found=found,
            base_specs=base_specs,
            apply_gitignore=plan.apply_gitignore_fallback,
            is_fallback_root=True,
            skip_readme=None if include_readme_for_build else declared_readme,
            exclude_dirs=exclude_dirs,
            captured_ns=captured_ns,
            compute_racy_hashes=compute_racy_hashes,
        )
    else:
        for rel_target in plan.standard_roots:
            _walk_target(
                root,
                rel_target,
                found=found,
                base_specs=base_specs,
                apply_gitignore=plan.apply_gitignore_standard,
                is_fallback_root=False,
                skip_readme=None,
                exclude_dirs=exclude_dirs,
                captured_ns=captured_ns,
                compute_racy_hashes=compute_racy_hashes,
            )
        for pattern in plan.standard_globs:
            _expand_glob(
                root,
                pattern,
                found=found,
                base_specs=base_specs,
                apply_gitignore=plan.apply_gitignore_standard,
                exclude_dirs=exclude_dirs,
                captured_ns=captured_ns,
                compute_racy_hashes=compute_racy_hashes,
            )

    for rel_target in plan.override_roots:
        _walk_target(
            root,
            rel_target,
            found=found,
            base_specs=(),
            apply_gitignore=False,
            is_fallback_root=False,
            skip_readme=None,
            exclude_dirs=exclude_dirs,
            captured_ns=captured_ns,
            compute_racy_hashes=compute_racy_hashes,
            allow_root_pyproject=rel_target == "pyproject.toml",
        )
    for pattern in plan.override_globs:
        _expand_glob(
            root,
            pattern,
            found=found,
            base_specs=(),
            apply_gitignore=False,
            exclude_dirs=exclude_dirs,
            captured_ns=captured_ns,
            compute_racy_hashes=compute_racy_hashes,
        )

    entries = tuple(found[key] for key in sorted(found))
    return DiscoveredPackageInputs(
        packaging_manifest_sha256=packaging_manifest_sha256,
        watched_roots=plan.watched_roots,
        used_fallback=plan.use_fallback,
        entries=entries,
        captured_ns=captured_ns,
    )


def write_package_stat_record(cache_root: Path, record: PackageStatRecord) -> Path:
    """Atomically write one host-local package stat record."""
    destination = package_stat_path(
        cache_root,
        Path(record.pkg_root),
        selected_platform=record.platform,
        python_tag=record.python_tag,
    )
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = destination.with_name(f".{destination.name}.{uuid.uuid4().hex}.tmp")
    try:
        temporary.write_text(record.model_dump_json(), encoding="utf-8")
        temporary.replace(destination)
    finally:
        temporary.unlink(missing_ok=True)
    return destination


def lookup_package_sources(
    inputs: EnvironmentInputs,
    *,
    platform: str,
    cache_root: Path,
) -> tuple[LocalPackageSource, ...] | None:
    """Resolve all locked/overlay local packages from ``package-stat/`` with zero builds.

    Returns:
        Tuple of ``LocalPackageSource`` descriptors if every package hits its
        stat snapshot and matches locked requirements, or ``None`` on any miss.
    """
    if not inputs.packages:
        return ()
    sources: list[LocalPackageSource] = []
    for locked in inputs.packages:
        pkg_root = package_root(inputs, locked.root)
        record = _lookup_valid_stat_record(
            pkg_root,
            locked,
            selected_platform=platform,
            cache_root=cache_root,
        )
        if record is None:
            return None
        sources.append(
            LocalPackageSource(
                root=locked.root,
                name=canonicalize_name(record.name),
                version=record.version,
                top_level_modules=record.top_level_modules,
                wheel_sha256=record.wheel_sha256,
            )
        )
    return tuple(sources)


def _stage_source_tree(
    root: Path,
    destination: Path,
    *,
    exclude_dirs: frozenset[Path] = frozenset(),
) -> None:
    """Copy scoped packaging inputs into a writable staging directory.

    Uses ``discover_package_inputs(..., include_readme_for_build=True)`` so
    transient/non-packaged trees never bloat wheel builds and read-only source
    trees remain untouched.
    """
    resolved_root = root.resolve()
    destination.mkdir(parents=True, exist_ok=True)
    discovered = discover_package_inputs(
        root,
        include_readme_for_build=True,
        exclude_dirs=exclude_dirs,
    )
    pyproject = root / "pyproject.toml"
    if pyproject.is_file() and not pyproject.is_symlink():
        dst_pyproject = destination / "pyproject.toml"
        shutil.copyfile(pyproject, dst_pyproject)
        mode = stat.S_IMODE(pyproject.stat().st_mode)
        os.chmod(dst_pyproject, mode | 0o200)
    for entry in discovered.entries:
        src_path = root / entry.rel_path
        dst_path = destination / entry.rel_path
        dst_path.parent.mkdir(parents=True, exist_ok=True)
        if entry.kind == "symlink":
            link_target = entry.link_target or os.readlink(src_path)
            if not os.path.isabs(link_target):
                resolved_target = (src_path.parent / link_target).resolve()
                if (
                    not resolved_target.is_relative_to(resolved_root)
                    and resolved_target.exists()
                ):
                    link_target = str(resolved_target)
            if dst_path.exists() or dst_path.is_symlink():
                dst_path.unlink()
            os.symlink(link_target, dst_path)
            continue
        shutil.copyfile(src_path, dst_path)
        mode = stat.S_IMODE(src_path.stat(follow_symlinks=False).st_mode)
        os.chmod(dst_path, mode | 0o200)
    if _uses_vcs_versioning(root):
        git_entry = root / ".git"
        dst_git = destination / ".git"
        if git_entry.exists() and not dst_git.exists() and not dst_git.is_symlink():
            os.symlink(git_entry.resolve(), dst_git)


def build_wheel(
    root: Path,
    *,
    output_dir: Path,
    preparation_lock: int | None = None,
) -> Path:
    """Build one PEP 517 wheel from ``root`` using ``uv build --wheel``."""
    if not root.is_dir():
        msg = f"Local package directory does not exist: {root}"
        raise ValueError(msg)
    output_dir.mkdir(parents=True, exist_ok=True)
    uv = uv_executable()
    requires = _build_system_requires(root)
    offline = _is_offline()
    use_no_isolation = _build_requirements_satisfied(requires)
    pass_fds = (preparation_lock,) if preparation_lock is not None else ()
    env = _uv_build_env(uv)

    with tempfile.TemporaryDirectory(prefix="_src-", dir=output_dir) as stage_parent:
        staged_root = Path(stage_parent) / (root.name or "package")
        _stage_source_tree(
            root,
            staged_root,
            exclude_dirs=frozenset(
                {output_dir.resolve(), Path(stage_parent).resolve()}
            ),
        )

        def _run(*, no_build_isolation: bool) -> None:
            command = [
                str(uv),
                "build",
                "--wheel",
                "--out-dir",
                str(output_dir),
                "--no-create-gitignore",
                "--no-config",
                "--no-python-downloads",
                "--python",
                sys.executable,
            ]
            if no_build_isolation:
                command.append("--no-build-isolation")
            if offline:
                command.append("--offline")
            command.append(str(staged_root))
            subprocess.run(
                command,
                env=env,
                check=True,
                text=True,
                capture_output=True,
                timeout=300,
                pass_fds=pass_fds,
            )

        try:
            if use_no_isolation:
                try:
                    _run(no_build_isolation=True)
                except subprocess.CalledProcessError:
                    for stale in output_dir.glob("*.whl"):
                        stale.unlink()
                    _run(no_build_isolation=False)
            else:
                _run(no_build_isolation=False)
        except subprocess.CalledProcessError as exc:
            detail = (exc.stderr or "").strip() or (exc.stdout or "").strip()
            msg = f"Failed to build wheel for {root} (exit code {exc.returncode})"
            if detail:
                msg = f"{msg}:\n{detail}"
            raise RuntimeError(msg) from exc

    built = sorted(output_dir.glob("*.whl"))
    if len(built) != 1:
        msg = (
            f"PEP 517 build of {root} must produce exactly one wheel; "
            f"found {len(built)}"
        )
        raise ValueError(msg)
    return built[0].resolve(strict=True)


def build_local_packages(
    inputs: EnvironmentInputs,
    *,
    output_dir: Path,
    cache_root: Path | None = None,
    platform: str | None = None,
    preparation_lock: int | None = None,
) -> BuiltLocalPackages:
    """Build or reuse cached PEP 517 wheels for every local/overlay package."""
    if not inputs.packages:
        return BuiltLocalPackages((), (), ())
    output_dir.mkdir(parents=True, exist_ok=True)
    resolved_cache = cache_root.resolve() if cache_root is not None else None
    selected_platform = platform or (
        native_platform() if resolved_cache is not None else None
    )
    python_tag = current_python_tag()
    sources: list[LocalPackageSource] = []
    wheels: list[DerivedWheel] = []
    wheel_paths: list[Path] = []

    for index, locked in enumerate(inputs.packages):
        pkg_root = package_root(inputs, locked.root)
        reused = (
            _reuse_cached_wheel(
                pkg_root,
                locked,
                output_dir=output_dir,
                cache_root=resolved_cache,
                selected_platform=selected_platform,
            )
            if resolved_cache is not None and selected_platform is not None
            else None
        )
        if reused is not None:
            pkg_source, derived_wheel, copied_wheel = reused
            sources.append(pkg_source)
            wheels.append(derived_wheel)
            wheel_paths.append(copied_wheel)
            continue

        pre_stat = discover_package_inputs(pkg_root, compute_racy_hashes=True)
        staging = output_dir / f"_build-{index}"
        staging.mkdir(parents=True, exist_ok=False)
        try:
            built_wheel = build_wheel(
                pkg_root, output_dir=staging, preparation_lock=preparation_lock
            )
            final_wheel = output_dir / built_wheel.name
            shutil.move(str(built_wheel), str(final_wheel))
        finally:
            shutil.rmtree(staging, ignore_errors=True)

        contents = wheel_contents(final_wheel)
        metadata = read_wheel_metadata(final_wheel, contents=contents)
        version = verify_package_metadata(
            name=metadata.name,
            version=metadata.version,
            requires_dist=metadata.requires_dist,
            requires_python=metadata.requires_python,
            locked=locked,
        )
        wheel_sha256 = semantic_wheel_digest(final_wheel, contents=contents)
        top_levels = wheel_top_levels(contents)
        if not pre_stat.used_fallback and not _top_levels_covered(
            top_levels, pre_stat.entries
        ):
            pre_stat = discover_package_inputs(
                pkg_root, force_fallback=True, compute_racy_hashes=True
            )

        if resolved_cache is not None:
            _publish_cached_wheel(resolved_cache, wheel_sha256, final_wheel)
            if selected_platform is not None:
                record = PackageStatRecord(
                    pkg_root=str(pkg_root.resolve()),
                    platform=selected_platform,
                    python_tag=python_tag,
                    captured_ns=pre_stat.captured_ns,
                    packaging_manifest_sha256=pre_stat.packaging_manifest_sha256,
                    watched_roots=pre_stat.watched_roots,
                    used_fallback=pre_stat.used_fallback,
                    entries=pre_stat.entries,
                    name=metadata.name,
                    version=version,
                    top_level_modules=top_levels,
                    wheel_sha256=wheel_sha256,
                    wheel_filename=final_wheel.name,
                    requires_dist=metadata.requires_dist,
                    requires_python=metadata.requires_python,
                )
                write_package_stat_record(resolved_cache, record)

        sources.append(
            LocalPackageSource(
                root=locked.root,
                name=locked.name,
                version=version,
                top_level_modules=top_levels,
                wheel_sha256=wheel_sha256,
            )
        )
        wheels.append(
            DerivedWheel(
                name=locked.name,
                version=version,
                source_root=locked.root,
                filename=final_wheel.name,
                sha256=wheel_sha256,
            )
        )
        wheel_paths.append(final_wheel)
    return BuiltLocalPackages(tuple(sources), tuple(wheels), tuple(wheel_paths))


def source_matches(
    inputs: EnvironmentInputs,
    expected: EnvironmentSource,
    *,
    platform: str | None = None,
    cache_root: Path | None = None,
) -> bool:
    """Compare current source files and local package stat records without building."""
    try:
        return (
            _current_source(inputs, expected, platform=platform, cache_root=cache_root)
            == expected
        )
    except (ValueError, FileNotFoundError):
        return False


def _current_source(
    inputs: EnvironmentInputs,
    expected: EnvironmentSource,
    *,
    platform: str | None = None,
    cache_root: Path | None = None,
) -> EnvironmentSource:
    if not inputs.packages:
        return capture_environment_source(inputs, ()).source
    if cache_root is None:
        msg = "Verifying environment source with local packages requires cache_root"
        raise ValueError(msg)
    selected_platform = platform or native_platform()
    packages = lookup_package_sources(
        inputs, platform=selected_platform, cache_root=cache_root.resolve()
    )
    if packages is None:
        msg = "Local package source changed or has no cached stat record"
        raise ValueError(msg)
    return capture_environment_source(inputs, packages).source


def _reuse_cached_wheel(
    pkg_root: Path,
    locked: LocalPackageInput,
    *,
    output_dir: Path,
    cache_root: Path,
    selected_platform: str,
) -> tuple[LocalPackageSource, DerivedWheel, Path] | None:
    record = _lookup_valid_stat_record(
        pkg_root,
        locked,
        selected_platform=selected_platform,
        cache_root=cache_root,
    )
    if record is None:
        return None
    entry = wheel_cache_entry(cache_root, record.wheel_sha256)
    cached_wheel = entry / record.wheel_filename
    if not cached_wheel.is_file() or cached_wheel.is_symlink():
        return None
    with entry_preparation_lock(entry):
        use_entry(entry)
        if not cached_wheel.is_file() or cached_wheel.is_symlink():
            return None
        destination = output_dir / record.wheel_filename
        shutil.copyfile(cached_wheel, destination)
    return (
        LocalPackageSource(
            root=locked.root,
            name=locked.name,
            version=record.version,
            top_level_modules=record.top_level_modules,
            wheel_sha256=record.wheel_sha256,
        ),
        DerivedWheel(
            name=locked.name,
            version=record.version,
            source_root=locked.root,
            filename=record.wheel_filename,
            sha256=record.wheel_sha256,
        ),
        destination,
    )


def _publish_cached_wheel(
    cache_root: Path, wheel_sha256: str, wheel_path: Path
) -> Path:
    entry = wheel_cache_entry(cache_root, wheel_sha256)
    entry.parent.mkdir(parents=True, exist_ok=True)
    cached = entry / wheel_path.name
    with entry_preparation_lock(entry):
        use_entry(entry)
        if not cached.is_file():
            with new_entry(entry):
                entry.mkdir()
                temporary = entry / f".{wheel_path.name}.{uuid.uuid4().hex}.tmp"
                shutil.copyfile(wheel_path, temporary)
                temporary.replace(cached)
    return cached


def _lookup_valid_stat_record(
    pkg_root: Path,
    locked: LocalPackageInput,
    *,
    selected_platform: str,
    cache_root: Path,
) -> PackageStatRecord | None:
    resolved_root = pkg_root.resolve()
    python_tag = current_python_tag()
    stat_file = package_stat_path(
        cache_root,
        resolved_root,
        selected_platform=selected_platform,
        python_tag=python_tag,
    )
    if not stat_file.is_file() or stat_file.is_symlink():
        return None
    try:
        record = PackageStatRecord.model_validate_json(stat_file.read_bytes())
    except (OSError, ValidationError, ValueError):
        return None
    if (
        record.pkg_root != str(resolved_root)
        or record.platform != selected_platform
        or record.python_tag != python_tag
    ):
        return None
    try:
        verify_package_metadata(
            name=record.name,
            version=record.version,
            requires_dist=record.requires_dist,
            requires_python=record.requires_python,
            locked=locked,
        )
    except ValueError:
        return None
    try:
        current = discover_package_inputs(
            resolved_root,
            force_fallback=record.used_fallback,
            compute_racy_hashes=False,
        )
    except (OSError, ValueError):
        return None
    if (
        current.packaging_manifest_sha256 != record.packaging_manifest_sha256
        or current.watched_roots != record.watched_roots
        or len(current.entries) != len(record.entries)
    ):
        return None
    for cur, rec in zip(current.entries, record.entries, strict=True):
        if cur.rel_path != rec.rel_path or cur.kind != rec.kind:
            return None
        if rec.kind == "symlink":
            if cur.link_target != rec.link_target:
                return None
            continue
        if (
            cur.size != rec.size
            or cur.mtime_ns != rec.mtime_ns
            or cur.exec_bit != rec.exec_bit
        ):
            return None
        if rec.racy_sha256 is not None:
            try:
                if _file_sha256(resolved_root / cur.rel_path) != rec.racy_sha256:
                    return None
            except OSError:
                return None
    return record


def _plan_package_roots(
    root: Path,
    document: Mapping[str, Any] | None,
    *,
    declared_readme: str | None,
    include_readme_for_build: bool,
    force_fallback: bool,
) -> _DiscoveryPlan:
    standard_roots: list[str] = []
    standard_globs: list[str] = []
    override_roots: list[str] = []
    override_globs: list[str] = []

    project = _mapping(document, "project")
    tool = _mapping(document, "tool")
    hatch = _mapping(tool, "hatch")
    hatch_build = _mapping(hatch, "build")
    hatch_wheel = _mapping(_mapping(hatch_build, "targets"), "wheel")
    ignore_vcs = bool(
        hatch_wheel.get("ignore-vcs", hatch_build.get("ignore-vcs", False))
    )

    _collect_universal_overrides(
        root,
        project,
        declared_readme=declared_readme,
        include_readme_for_build=include_readme_for_build,
        override_roots=override_roots,
        override_globs=override_globs,
    )

    backend_kind = _classify_backend(document, root=root)
    has_fallback_trigger = (
        force_fallback
        or backend_kind is None
        or (root / "MANIFEST.in").exists()
        or (root / "setup.py").exists()
        or bool(hatch_build.get("hooks"))
        or bool(hatch_wheel.get("hooks"))
    )

    use_fallback = has_fallback_trigger
    apply_gitignore_standard = not ignore_vcs and backend_kind not in {
        "setuptools",
        "flit_core",
    }
    apply_gitignore_fallback = not ignore_vcs

    if backend_kind == "hatchling":
        fallback_requested = _collect_hatchling_roots(
            root,
            project,
            hatch,
            hatch_build,
            hatch_wheel,
            standard_roots=standard_roots,
            standard_globs=standard_globs,
            override_roots=override_roots,
            override_globs=override_globs,
        )
        use_fallback = use_fallback or fallback_requested
    elif not use_fallback and backend_kind == "setuptools":
        use_fallback = _collect_setuptools_roots(
            root,
            _mapping(tool, "setuptools"),
            include_readme_for_build=include_readme_for_build,
            standard_roots=standard_roots,
            override_roots=override_roots,
        )
    elif not use_fallback and backend_kind == "flit_core":
        use_fallback = _collect_flit_roots(
            root,
            project,
            _mapping(tool, "flit"),
            standard_roots=standard_roots,
            override_roots=override_roots,
        )
    elif not use_fallback and backend_kind == "pdm":
        use_fallback = _collect_pdm_roots(
            root,
            _mapping(_mapping(tool, "pdm"), "build"),
            standard_roots=standard_roots,
            standard_globs=standard_globs,
        )
    elif not use_fallback and backend_kind == "uv_build":
        use_fallback = _collect_uv_build_roots(
            root,
            _mapping(_mapping(tool, "uv"), "build-backend"),
            standard_roots=standard_roots,
            standard_globs=standard_globs,
            override_roots=override_roots,
        )
    elif not use_fallback and backend_kind == "poetry":
        use_fallback = _collect_poetry_roots(
            root,
            _mapping(tool, "poetry"),
            standard_roots=standard_roots,
            standard_globs=standard_globs,
        )

    dedup_standard_roots = tuple(sorted(set(standard_roots)))
    dedup_standard_globs = tuple(sorted(set(standard_globs)))
    dedup_override_roots = tuple(sorted(set(override_roots)))
    dedup_override_globs = tuple(sorted(set(override_globs)))

    if use_fallback:
        watched_summary = tuple(
            sorted(
                {
                    ".",
                    *(f"override:{p}" for p in dedup_override_roots),
                    *(f"override-glob:{p}" for p in dedup_override_globs),
                }
            )
        )
    else:
        watched_summary = tuple(
            sorted(
                {
                    *dedup_standard_roots,
                    *(f"glob:{p}" for p in dedup_standard_globs),
                    *(f"override:{p}" for p in dedup_override_roots),
                    *(f"override-glob:{p}" for p in dedup_override_globs),
                }
            )
        )
    return _DiscoveryPlan(
        use_fallback=use_fallback,
        apply_gitignore_standard=apply_gitignore_standard,
        apply_gitignore_fallback=apply_gitignore_fallback,
        standard_roots=dedup_standard_roots,
        standard_globs=dedup_standard_globs,
        override_roots=dedup_override_roots,
        override_globs=dedup_override_globs,
        watched_roots=watched_summary,
    )


def _classify_backend(
    document: Mapping[str, Any] | None, *, root: Path
) -> (
    Literal["hatchling", "setuptools", "flit_core", "pdm", "uv_build", "poetry"] | None
):
    if document is None:
        return None
    build_system = _mapping(document, "build-system")
    backend = build_system.get("build-backend")
    if isinstance(backend, str):
        if backend.startswith("hatchling"):
            return "hatchling"
        if backend.startswith("setuptools"):
            return "setuptools"
        if backend.startswith("flit_core"):
            return "flit_core"
        if backend.startswith(("pdm.backend", "pdm.pep517")):
            return "pdm"
        if backend.startswith("uv_build"):
            return "uv_build"
        if backend.startswith(("poetry.core", "poetry.masonry")):
            return "poetry"
        return None
    tool = _mapping(document, "tool")
    if (
        isinstance(tool.get("setuptools"), dict)
        and not (root / "setup.py").exists()
        and not (root / "MANIFEST.in").exists()
    ):
        return "setuptools"
    return None


def _collect_universal_overrides(
    root: Path,
    project: Mapping[str, Any],
    *,
    declared_readme: str | None,
    include_readme_for_build: bool,
    override_roots: list[str],
    override_globs: list[str],
) -> None:
    license_files = project.get("license-files")
    if isinstance(license_files, list):
        for item in license_files:
            if isinstance(item, str):
                _add_path_or_glob(item, override_roots, override_globs)
    license_field = project.get("license")
    if isinstance(license_field, dict) and isinstance(license_field.get("file"), str):
        normalized = _normalize_rel_pattern(license_field["file"])
        if normalized is not None:
            override_roots.append(normalized)
    with os.scandir(root) as scan:
        for entry in scan:
            if entry.is_dir(follow_symlinks=False):
                continue
            if entry.name.upper().startswith(_LICENSE_FILE_PREFIXES):
                override_roots.append(entry.name)
    if (root / "setup.cfg").is_file():
        override_roots.append("setup.cfg")
    if include_readme_for_build and declared_readme is not None:
        override_roots.append(declared_readme)


def _collect_hatchling_roots(
    root: Path,
    project: Mapping[str, Any],
    hatch: Mapping[str, Any],
    hatch_build: Mapping[str, Any],
    hatch_wheel: Mapping[str, Any],
    *,
    standard_roots: list[str],
    standard_globs: list[str],
    override_roots: list[str],
    override_globs: list[str],
) -> bool:
    use_fallback = False
    has_explicit_target = False
    source_prefixes: list[str] = []

    for table in (hatch_build, hatch_wheel):
        sources = table.get("sources")
        if isinstance(sources, dict):
            for key in sources:
                if isinstance(key, str):
                    normalized = _normalize_rel_pattern(key)
                    if normalized in {"", "."}:
                        use_fallback = True
                    elif normalized is not None:
                        source_prefixes.append(normalized)
        elif isinstance(sources, list):
            for item in sources:
                if isinstance(item, str):
                    normalized = _normalize_rel_pattern(item)
                    if normalized in {"", "."}:
                        use_fallback = True
                    elif normalized is not None:
                        source_prefixes.append(normalized)

        for key in ("packages", "only-include"):
            values = table.get(key)
            if isinstance(values, list):
                for item in values:
                    if not isinstance(item, str):
                        continue
                    has_explicit_target = True
                    normalized = _normalize_rel_pattern(item)
                    if normalized in {"", "."}:
                        use_fallback = True
                    elif normalized is not None:
                        if not (root / normalized).exists():
                            for prefix in source_prefixes:
                                candidate = f"{prefix}/{normalized}"
                                if (root / candidate).exists():
                                    normalized = candidate
                                    break
                        standard_roots.append(normalized)

        includes = table.get("include")
        if isinstance(includes, list):
            for item in includes:
                if isinstance(item, str):
                    has_explicit_target = True
                    _add_path_or_glob(item, standard_roots, standard_globs)

        for key in ("force-include", "shared-data", "shared-scripts"):
            mapping = table.get(key)
            if isinstance(mapping, dict):
                for src_key in mapping:
                    if isinstance(src_key, str):
                        normalized = _normalize_rel_pattern(src_key)
                        if normalized is not None and normalized not in {"", "."}:
                            has_explicit_target = True
                            override_roots.append(normalized)

        artifacts = table.get("artifacts")
        if isinstance(artifacts, list):
            for item in artifacts:
                if isinstance(item, str):
                    _add_path_or_glob(item, override_roots, override_globs)

    dynamic = project.get("dynamic")
    if isinstance(dynamic, list) and "version" in dynamic:
        ver_path = _mapping(hatch, "version").get("path")
        if isinstance(ver_path, str):
            normalized = _normalize_rel_pattern(ver_path)
            if normalized is not None and normalized not in {"", "."}:
                override_roots.append(normalized)

    if not has_explicit_target:
        if source_prefixes:
            standard_roots.extend(source_prefixes)
        elif (root / "src").is_dir():
            standard_roots.append("src")
        else:
            use_fallback = True
    return use_fallback


def _collect_setuptools_roots(
    root: Path,
    st: Mapping[str, Any],
    *,
    include_readme_for_build: bool,
    standard_roots: list[str],
    override_roots: list[str],
) -> bool:
    use_fallback = False
    raw_pkg_dir = st.get("package-dir")
    pkg_dir: dict[str, str] = (
        {
            k: v
            for k, v in raw_pkg_dir.items()
            if isinstance(k, str) and isinstance(v, str)
        }
        if isinstance(raw_pkg_dir, dict)
        else {}
    )
    default_dir = _normalize_rel_pattern(pkg_dir.get("", "")) or ""
    if default_dir == ".":
        default_dir = ""

    st_packages = st.get("packages")
    if isinstance(st_packages, list):
        for item in st_packages:
            if not isinstance(item, str) or not item:
                continue
            mapped = _map_setuptools_package(item, pkg_dir, default_dir)
            if mapped is not None:
                standard_roots.append(mapped)
    elif isinstance(st_packages, dict):
        find = st_packages.get("find")
        if isinstance(find, dict):
            where = find.get("where", ["."])
            if isinstance(where, list):
                for entry in where:
                    if not isinstance(entry, str):
                        continue
                    normalized = _normalize_rel_pattern(entry)
                    if normalized in {"", "."}:
                        use_fallback = True
                    elif normalized is not None:
                        standard_roots.append(normalized)

    py_modules = st.get("py-modules")
    if isinstance(py_modules, list):
        for mod in py_modules:
            if not isinstance(mod, str) or not mod:
                continue
            mod_rel = f"{mod.replace('.', '/')}.py"
            candidate = f"{default_dir}/{mod_rel}" if default_dir else mod_rel
            normalized = _normalize_rel_pattern(candidate)
            if normalized is not None:
                standard_roots.append(normalized)

    if not standard_roots and not use_fallback and pkg_dir:
        for value in pkg_dir.values():
            normalized = _normalize_rel_pattern(value)
            if normalized in {"", "."}:
                use_fallback = True
            elif normalized is not None:
                standard_roots.append(normalized)

    dynamic = st.get("dynamic")
    if isinstance(dynamic, dict):
        for key, spec in dynamic.items():
            if key == "readme" and not include_readme_for_build:
                continue
            if not isinstance(spec, dict) or "file" not in spec:
                continue
            raw_files = spec["file"]
            files = [raw_files] if isinstance(raw_files, str) else raw_files
            if isinstance(files, list):
                for entry in files:
                    if isinstance(entry, str):
                        normalized = _normalize_rel_pattern(entry)
                        if normalized is not None and normalized not in {"", "."}:
                            override_roots.append(normalized)

    if not standard_roots and not use_fallback:
        if (root / "setup.cfg").is_file():
            use_fallback = True
        elif (root / "src").is_dir():
            standard_roots.append("src")
        else:
            use_fallback = True
    return use_fallback


def _map_setuptools_package(
    package_name: str, pkg_dir: Mapping[str, str], default_dir: str
) -> str | None:
    if package_name in pkg_dir:
        return _normalize_rel_pattern(pkg_dir[package_name])
    parts = package_name.split(".")
    for idx in range(len(parts) - 1, 0, -1):
        prefix = ".".join(parts[:idx])
        if prefix in pkg_dir:
            base = _normalize_rel_pattern(pkg_dir[prefix])
            suffix = "/".join(parts[idx:])
            if base in {None, "", "."}:
                return suffix
            return f"{base}/{suffix}"
    rel = "/".join(parts)
    return f"{default_dir}/{rel}" if default_dir else rel


def _collect_flit_roots(
    root: Path,
    project: Mapping[str, Any],
    flit: Mapping[str, Any],
    *,
    standard_roots: list[str],
    override_roots: list[str],
) -> bool:
    module_name = _mapping(flit, "module").get("name")
    if not isinstance(module_name, str) or not module_name:
        raw_name = project.get("name")
        module_name = (
            raw_name.replace("-", "_")
            if isinstance(raw_name, str) and raw_name
            else None
        )
    ext_dir = _mapping(flit, "external-data").get("directory")
    if isinstance(ext_dir, str):
        normalized = _normalize_rel_pattern(ext_dir)
        if normalized is not None and normalized not in {"", "."}:
            override_roots.append(normalized)

    if isinstance(module_name, str) and module_name:
        for candidate in (
            f"src/{module_name}",
            f"src/{module_name}.py",
            module_name,
            f"{module_name}.py",
        ):
            if (root / candidate).exists():
                standard_roots.append(candidate)
                return False
    if (root / "src").is_dir():
        standard_roots.append("src")
        return False
    return True


def _collect_pdm_roots(
    root: Path,
    pdm_build: Mapping[str, Any],
    *,
    standard_roots: list[str],
    standard_globs: list[str],
) -> bool:
    pkg_dir = pdm_build.get("package-dir")
    if isinstance(pkg_dir, str):
        normalized = _normalize_rel_pattern(pkg_dir)
        if normalized in {"", "."}:
            return True
        if normalized is not None:
            standard_roots.append(normalized)
    includes = pdm_build.get("includes")
    if isinstance(includes, list):
        for item in includes:
            if isinstance(item, str):
                _add_path_or_glob(item, standard_roots, standard_globs)
    if not standard_roots and not standard_globs:
        if (root / "src").is_dir():
            standard_roots.append("src")
        else:
            return True
    return False


def _collect_uv_build_roots(
    root: Path,
    uv_backend: Mapping[str, Any],
    *,
    standard_roots: list[str],
    standard_globs: list[str],
    override_roots: list[str],
) -> bool:
    use_fallback = False
    mod_root = uv_backend.get("module-root", "src")
    mod_name = uv_backend.get("module-name")
    if isinstance(mod_root, str):
        normalized = _normalize_rel_pattern(mod_root)
        if normalized is not None and normalized not in {"", "."}:
            if (root / normalized).exists():
                standard_roots.append(normalized)
            else:
                use_fallback = True
        elif isinstance(mod_name, str):
            mod_path = mod_name.replace(".", "/")
            for candidate in (mod_path, f"{mod_path}.py"):
                if (root / candidate).exists():
                    standard_roots.append(candidate)
                    break
        elif isinstance(mod_name, list):
            for item in mod_name:
                if not isinstance(item, str):
                    continue
                mod_path = item.replace(".", "/")
                for candidate in (mod_path, f"{mod_path}.py"):
                    if (root / candidate).exists():
                        standard_roots.append(candidate)
                        break
        else:
            use_fallback = True
    source_include = uv_backend.get("source-include")
    if isinstance(source_include, list):
        for item in source_include:
            if isinstance(item, str):
                _add_path_or_glob(item, standard_roots, standard_globs)
    data = uv_backend.get("data")
    if isinstance(data, dict):
        for value in data.values():
            if isinstance(value, str):
                normalized = _normalize_rel_pattern(value)
                if normalized is not None and normalized not in {"", "."}:
                    override_roots.append(normalized)
    if not standard_roots and not standard_globs and not use_fallback:
        if (root / "src").is_dir():
            standard_roots.append("src")
        else:
            use_fallback = True
    return use_fallback


def _collect_poetry_roots(
    root: Path,
    poetry: Mapping[str, Any],
    *,
    standard_roots: list[str],
    standard_globs: list[str],
) -> bool:
    packages = poetry.get("packages")
    if isinstance(packages, list):
        for entry in packages:
            if not isinstance(entry, dict):
                continue
            inc = entry.get("include")
            if not isinstance(inc, str) or not inc:
                continue
            frm = entry.get("from", "")
            prefix = _normalize_rel_pattern(frm) if isinstance(frm, str) else None
            combined = f"{prefix}/{inc}" if prefix and prefix != "." else inc
            _add_path_or_glob(combined, standard_roots, standard_globs)
    includes = poetry.get("include")
    if isinstance(includes, list):
        for entry in includes:
            if isinstance(entry, str):
                _add_path_or_glob(entry, standard_roots, standard_globs)
            elif isinstance(entry, dict):
                fmt = entry.get("format")
                if fmt == "sdist" or (
                    isinstance(fmt, list) and fmt and "wheel" not in fmt
                ):
                    continue
                path_value = entry.get("path")
                if isinstance(path_value, str):
                    _add_path_or_glob(path_value, standard_roots, standard_globs)
    if not standard_roots and not standard_globs:
        if (root / "src").is_dir():
            standard_roots.append("src")
        else:
            return True
    return False


def _load_base_gitignore_specs(root: Path) -> tuple[_GitIgnoreRule, ...]:
    resolved_root = root.resolve()
    repo_root = _find_git_repo_root(resolved_root)
    ancestors: list[Path] = []
    if repo_root is not None and repo_root != resolved_root:
        rel_parts = resolved_root.relative_to(repo_root).parts
        current = repo_root
        for part in rel_parts:
            ancestors.append(current)
            current = current / part
    specs: list[_GitIgnoreRule] = []
    for ancestor in ancestors:
        spec = _load_gitignore_file(ancestor / ".gitignore")
        if spec is not None:
            specs.append((ancestor, spec))
    # If an ancestor .gitignore ignores pkg_root itself (e.g. an overlay created
    # inside a gitignored scratch directory), do not apply those ancestor rules.
    if specs and _path_or_parent_gitignored(resolved_root, repo_root, tuple(specs)):
        specs = []
    root_spec = _load_gitignore_file(resolved_root / ".gitignore")
    if root_spec is not None:
        specs.append((resolved_root, root_spec))
    return tuple(specs)


def _find_git_repo_root(start: Path) -> Path | None:
    current = start
    while True:
        if (current / ".git").exists():
            return current
        parent = current.parent
        if parent == current:
            return None
        current = parent


def _load_gitignore_file(path: Path) -> pathspec.GitIgnoreSpec | None:
    if not path.is_file() or path.is_symlink():
        return None
    try:
        lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return None
    return pathspec.GitIgnoreSpec.from_lines(lines)


def _path_or_parent_gitignored(
    target: Path, repo_root: Path | None, specs: tuple[_GitIgnoreRule, ...]
) -> bool:
    if repo_root is None:
        return False
    current = repo_root
    for part in target.relative_to(repo_root).parts:
        current = current / part
        if _is_gitignored(current, specs, is_dir=True):
            return True
    return False


def _is_gitignored(
    path: Path | str, specs: Sequence[_GitIgnoreRule], *, is_dir: bool
) -> bool:
    if not specs:
        return False
    candidate = Path(path)
    ignored = False
    for spec_dir, spec in specs:
        try:
            rel = candidate.relative_to(spec_dir).as_posix()
        except ValueError:
            continue
        if is_dir:
            rel = f"{rel}/"
        result = spec.check_file(rel)
        if result.include is not None:
            ignored = result.include
    return ignored


def _intermediate_gitignore_specs(
    root: Path, rel_dir: str, base_specs: tuple[_GitIgnoreRule, ...]
) -> tuple[_GitIgnoreRule, ...]:
    if not rel_dir or rel_dir == ".":
        return base_specs
    resolved_root = root.resolve()
    specs = list(base_specs)
    current = resolved_root
    for part in PurePosixPath(rel_dir).parts:
        current = current / part
        spec = _load_gitignore_file(current / ".gitignore")
        if spec is not None:
            specs.append((current, spec))
    return tuple(specs)


def _walk_target(
    root: Path,
    rel_target: str,
    *,
    found: dict[str, StatEntry],
    base_specs: tuple[_GitIgnoreRule, ...],
    apply_gitignore: bool,
    is_fallback_root: bool,
    skip_readme: str | None,
    exclude_dirs: frozenset[Path],
    captured_ns: int,
    compute_racy_hashes: bool,
    allow_root_pyproject: bool = False,
) -> None:
    resolved_root = root.resolve()
    abs_target = resolved_root if rel_target == "." else resolved_root / rel_target
    if not abs_target.exists() and not abs_target.is_symlink():
        return
    if abs_target.is_symlink():
        if apply_gitignore and _is_gitignored(abs_target, base_specs, is_dir=False):
            return
        found[rel_target] = StatEntry(
            rel_path=rel_target, kind="symlink", link_target=os.readlink(abs_target)
        )
        return
    if abs_target.is_file():
        if rel_target == "pyproject.toml" and not allow_root_pyproject:
            return
        if apply_gitignore:
            parent_rel = (
                ""
                if PurePosixPath(rel_target).parent == PurePosixPath(".")
                else PurePosixPath(rel_target).parent.as_posix()
            )
            parent_specs = _intermediate_gitignore_specs(
                resolved_root, parent_rel, base_specs
            )
            if _is_gitignored(abs_target, parent_specs, is_dir=False):
                return
        found[rel_target] = _stat_file_entry(
            abs_target,
            rel_target,
            captured_ns=captured_ns,
            compute_racy_hashes=compute_racy_hashes,
        )
        return
    if not abs_target.is_dir():
        return
    if exclude_dirs and abs_target.resolve() in exclude_dirs:
        return
    start_rel = "" if rel_target == "." else rel_target
    if apply_gitignore and start_rel:
        parent_rel = (
            ""
            if PurePosixPath(start_rel).parent == PurePosixPath(".")
            else PurePosixPath(start_rel).parent.as_posix()
        )
        parent_specs = _intermediate_gitignore_specs(
            resolved_root, parent_rel, base_specs
        )
        if _is_gitignored(abs_target, parent_specs, is_dir=True):
            return
    initial_specs = (
        _intermediate_gitignore_specs(resolved_root, start_rel, base_specs)
        if apply_gitignore
        else ()
    )

    stack: list[tuple[str, str, tuple[_GitIgnoreRule, ...]]] = [
        (str(abs_target), start_rel, initial_specs)
    ]
    while stack:
        current_dir, rel_dir, specs = stack.pop()
        if apply_gitignore and rel_dir and rel_dir != start_rel:
            nested_spec = _load_gitignore_file(Path(current_dir) / ".gitignore")
            if nested_spec is not None:
                specs = (*specs, (Path(current_dir), nested_spec))
        with os.scandir(current_dir) as scan:
            children = sorted(scan, key=lambda item: item.name)
        for item in children:
            name = item.name
            rel_path = f"{rel_dir}/{name}" if rel_dir else name
            if item.is_symlink():
                if not rel_dir and name in IGNORED_SOURCE_DIRS:
                    continue
                if is_fallback_root and (
                    name.startswith(".")
                    or (not rel_dir and name in _NON_PACKAGED_FALLBACK_DIRS)
                ):
                    continue
                if apply_gitignore and _is_gitignored(item.path, specs, is_dir=False):
                    continue
                found[rel_path] = StatEntry(
                    rel_path=rel_path,
                    kind="symlink",
                    link_target=os.readlink(item.path),
                )
                continue
            if item.is_dir(follow_symlinks=False):
                if name in IGNORED_SOURCE_DIRS or name.endswith(
                    (".egg-info", ".dist-info")
                ):
                    continue
                if is_fallback_root and (
                    name.startswith(".")
                    or (not rel_dir and name in _NON_PACKAGED_FALLBACK_DIRS)
                ):
                    continue
                if exclude_dirs and Path(item.path).resolve() in exclude_dirs:
                    continue
                if apply_gitignore and _is_gitignored(item.path, specs, is_dir=True):
                    continue
                stack.append((item.path, rel_path, specs))
                continue
            if not item.is_file(follow_symlinks=False):
                continue
            if name.endswith((".pyc", ".pyo")):
                continue
            if not rel_dir and (
                name in _IGNORED_ROOT_FILES or name == "pyproject.toml"
            ):
                continue
            if is_fallback_root and name.startswith("."):
                continue
            if skip_readme is not None and rel_path == skip_readme:
                continue
            if apply_gitignore and _is_gitignored(item.path, specs, is_dir=False):
                continue
            st = item.stat(follow_symlinks=False)
            found[rel_path] = _stat_file_entry(
                Path(item.path),
                rel_path,
                st=st,
                captured_ns=captured_ns,
                compute_racy_hashes=compute_racy_hashes,
            )


def _expand_glob(
    root: Path,
    pattern: str,
    *,
    found: dict[str, StatEntry],
    base_specs: tuple[_GitIgnoreRule, ...],
    apply_gitignore: bool,
    exclude_dirs: frozenset[Path],
    captured_ns: int,
    compute_racy_hashes: bool,
) -> None:
    resolved_root = root.resolve()
    parts = PurePosixPath(pattern).parts
    if not parts:
        return
    # Fast top-level-only glob (e.g. "LICENSE*", "*.txt") never descends into subdirs.
    if len(parts) == 1 and "**" not in pattern:
        with os.scandir(resolved_root) as scan:
            for item in scan:
                name = item.name
                if name == "pyproject.toml" or name in _IGNORED_ROOT_FILES:
                    continue
                if not fnmatch.fnmatchcase(name, pattern):
                    continue
                if item.is_symlink():
                    if apply_gitignore and _is_gitignored(
                        item.path, base_specs, is_dir=False
                    ):
                        continue
                    found[name] = StatEntry(
                        rel_path=name,
                        kind="symlink",
                        link_target=os.readlink(item.path),
                    )
                elif item.is_file(follow_symlinks=False):
                    if name.endswith((".pyc", ".pyo")):
                        continue
                    if apply_gitignore and _is_gitignored(
                        item.path, base_specs, is_dir=False
                    ):
                        continue
                    found[name] = _stat_file_entry(
                        Path(item.path),
                        name,
                        st=item.stat(follow_symlinks=False),
                        captured_ns=captured_ns,
                        compute_racy_hashes=compute_racy_hashes,
                    )
        return

    static_parts: list[str] = []
    for part in parts:
        if any(ch in part for ch in _GLOB_CHARS):
            break
        static_parts.append(part)
    walk_root = "/".join(static_parts) if static_parts else "."
    matcher = pathspec.GitIgnoreSpec.from_lines([f"/{pattern}"])
    candidates: dict[str, StatEntry] = {}
    _walk_target(
        resolved_root,
        walk_root,
        found=candidates,
        base_specs=base_specs,
        apply_gitignore=apply_gitignore,
        is_fallback_root=walk_root == ".",
        skip_readme=None,
        exclude_dirs=exclude_dirs,
        captured_ns=captured_ns,
        compute_racy_hashes=compute_racy_hashes,
    )
    for rel_path, entry in candidates.items():
        if matcher.match_file(rel_path):
            found[rel_path] = entry


def _stat_file_entry(
    path: Path,
    rel_path: str,
    *,
    st: os.stat_result | None = None,
    captured_ns: int,
    compute_racy_hashes: bool,
) -> StatEntry:
    stat_res = st if st is not None else path.stat(follow_symlinks=False)
    exec_bit = bool(stat.S_IMODE(stat_res.st_mode) & 0o111)
    racy_sha256: str | None = None
    if compute_racy_hashes and stat_res.st_mtime_ns >= captured_ns - _RACY_WINDOW_NS:
        racy_sha256 = _file_sha256(path)
    return StatEntry(
        rel_path=rel_path,
        kind="file",
        size=stat_res.st_size,
        mtime_ns=stat_res.st_mtime_ns,
        exec_bit=exec_bit,
        racy_sha256=racy_sha256,
    )


def _file_sha256(path: Path) -> str:
    with open(path, "rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _top_levels_covered(
    top_levels: tuple[str, ...], entries: tuple[StatEntry, ...]
) -> bool:
    if not top_levels:
        return True
    known: set[str] = set()
    for entry in entries:
        posix = PurePosixPath(entry.rel_path)
        known.update(posix.parts[:-1])
        known.add(posix.name.split(".", 1)[0])
    return all(module in known for module in top_levels)


def _add_path_or_glob(raw: str, roots_out: list[str], globs_out: list[str]) -> None:
    normalized = _normalize_rel_pattern(raw)
    if normalized is None or normalized in {"", "."}:
        return
    if any(ch in normalized for ch in _GLOB_CHARS):
        globs_out.append(normalized)
    else:
        roots_out.append(normalized)


def _normalize_rel_pattern(raw: str) -> str | None:
    cleaned = raw.strip().lstrip("/").rstrip("/")
    if not cleaned:
        return ""
    if cleaned == ".":
        return "."
    posix = PurePosixPath(cleaned)
    if posix.is_absolute() or ".." in posix.parts or "\\" in cleaned:
        return None
    return posix.as_posix()


def _read_pyproject(root: Path) -> dict[str, Any] | None:
    pyproject = root / "pyproject.toml"
    if not pyproject.is_file():
        return None
    return tomllib.loads(pyproject.read_bytes().decode("utf-8"))


def _declared_readme_from_document(document: Mapping[str, Any]) -> str | None:
    project = document.get("project")
    if not isinstance(project, dict):
        return None
    readme = project.get("readme")
    if isinstance(readme, str):
        return relative_path(readme)
    if isinstance(readme, dict) and isinstance(readme.get("file"), str):
        return relative_path(readme["file"])
    return None


def _mapping(document: Mapping[str, Any] | None, key: str) -> Mapping[str, Any]:
    if document is None:
        return {}
    value = document.get(key)
    return value if isinstance(value, dict) else {}


def _uses_vcs_versioning(root: Path) -> bool:
    document = _read_pyproject(root)
    if document is None:
        return False
    tool = _mapping(document, "tool")
    if "setuptools_scm" in tool:
        return True
    hatch_version = _mapping(_mapping(tool, "hatch"), "version")
    if hatch_version.get("source") == "vcs":
        return True
    requires = _build_system_requires(root)
    for req in requires:
        if not req.strip():
            continue
        try:
            name = canonicalize_name(Requirement(req).name)
        except ValueError:
            continue
        if name in {"setuptools-scm", "hatch-vcs"}:
            return True
    return False


def _build_system_requires(root: Path) -> tuple[str, ...]:
    document = _read_pyproject(root)
    if document is None:
        return ("setuptools>=40.8.0",)
    build_system = document.get("build-system")
    if not isinstance(build_system, dict):
        return ("setuptools>=40.8.0",)
    requires = build_system.get("requires", [])
    if not isinstance(requires, list) or any(
        not isinstance(item, str) for item in requires
    ):
        return ()
    return tuple(requires)


def _build_requirements_satisfied(requires: Sequence[str]) -> bool:
    if not requires:
        return True
    for raw in requires:
        try:
            req = Requirement(raw)
        except ValueError:
            return False
        if req.marker is not None and not req.marker.evaluate():
            continue
        if req.url is not None or req.extras:
            return False
        try:
            installed = importlib.metadata.version(canonicalize_name(req.name))
        except importlib.metadata.PackageNotFoundError:
            return False
        if req.specifier and Version(installed) not in req.specifier:
            return False
    return True


def _is_offline() -> bool:
    return any(
        os.environ.get(var, "").strip().lower() in {"1", "true", "yes"}
        for var in ("UV_OFFLINE", "PIXI_OFFLINE")
    )


def _uv_build_env(uv: Path) -> dict[str, str]:
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith(("PIP_", "VIRTUAL_ENV"))
    }
    existing_path = env.get("PATH", os.defpath)
    env["PATH"] = f"{uv.parent}{os.pathsep}{existing_path}"
    env["UV_NO_PROGRESS"] = "1"
    return env
