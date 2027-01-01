"""Build standard PEP 517 local wheels with uv and detect source-tree drift."""

from __future__ import annotations

import hashlib
import importlib.metadata
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import tomllib
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

from packaging.requirements import Requirement
from packaging.utils import canonicalize_name
from packaging.version import Version

from artisan.execution.environments.source import (
    EnvironmentInputs,
    capture_environment_source,
    read_environment_inputs,
    relative_path,
    source_entry,
)
from artisan.execution.environments.wheels import (
    is_readme_packaged_in_wheel,
    semantic_wheel_digest,
    uv_executable,
    verify_wheel_metadata,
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
from artisan.schemas.operation_config.environment import Environment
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

FingerprintCache = dict[tuple[Path, str | None, bool], str | ValueError]


@dataclass(frozen=True)
class BuiltLocalPackages:
    """Built PEP 517 wheels paired with their captured package descriptors."""

    sources: tuple[LocalPackageSource, ...]
    wheels: tuple[DerivedWheel, ...]
    wheel_paths: tuple[Path, ...]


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
    pyproject = root / "pyproject.toml"
    if not pyproject.is_file():
        return None
    document = tomllib.loads(pyproject.read_bytes().decode("utf-8"))
    project = document.get("project")
    if not isinstance(project, dict):
        return None
    readme = project.get("readme")
    if isinstance(readme, str):
        return relative_path(readme)
    if isinstance(readme, dict) and isinstance(readme.get("file"), str):
        return relative_path(readme["file"])
    return None


def source_tree_fingerprint(
    root: Path,
    *,
    ignored_readme: str | None = None,
    exclude_root_manifest: bool = False,
) -> str:
    """Compute a fast deterministic content fingerprint of a local package tree.

    Ignores VCS, build, and interpreter/tool cache directories as well as
    ``ignored_readme`` when that README was not packaged inside the built wheel.
    """
    if not root.is_dir():
        msg = f"Local package directory does not exist: {root}"
        raise ValueError(msg)
    entries: list[tuple[str, str, str]] = []
    stack: list[tuple[str, str]] = [(str(root), "")]
    while stack:
        current_dir, rel_dir = stack.pop()
        with os.scandir(current_dir) as scan:
            children = sorted(scan, key=lambda item: item.name)
        for item in children:
            name = item.name
            rel_path = f"{rel_dir}/{name}" if rel_dir else name
            if item.is_symlink():
                if not rel_dir and name in IGNORED_SOURCE_DIRS:
                    continue
                entries.append(("symlink", rel_path, os.readlink(item.path)))
                continue
            if item.is_dir(follow_symlinks=False):
                if name in IGNORED_SOURCE_DIRS or name.endswith(
                    (".egg-info", ".dist-info")
                ):
                    continue
                stack.append((item.path, rel_path))
                continue
            if not item.is_file(follow_symlinks=False):
                continue
            if name.endswith((".pyc", ".pyo")):
                continue
            if not rel_dir and (
                name in _IGNORED_ROOT_FILES
                or (exclude_root_manifest and name == "pyproject.toml")
            ):
                continue
            if ignored_readme is not None and rel_path == ignored_readme:
                continue
            with open(item.path, "rb") as stream:
                digest = hashlib.file_digest(stream, "sha256").hexdigest()
            entries.append(("file", rel_path, digest))
    entries.sort()
    return hashlib.sha256(
        b"artisan.local-source-tree\0" + canonical_json_bytes(entries)
    ).hexdigest()


def _stage_source_tree(
    root: Path,
    destination: Path,
    *,
    exclude_dirs: frozenset[Path] = frozenset(),
) -> None:
    """Copy non-ignored source files into a writable staging directory.

    Uses the same exclusion rules as ``source_tree_fingerprint`` so transient
    build/cache directories never leak into wheels and read-only source trees
    remain untouched.
    """
    resolved_root = root.resolve()
    destination.mkdir(parents=True, exist_ok=True)
    stack: list[tuple[str, Path, str]] = [(str(root), destination, "")]
    while stack:
        current_src, current_dst, rel_dir = stack.pop()
        with os.scandir(current_src) as scan:
            children = sorted(scan, key=lambda item: item.name)
        for item in children:
            name = item.name
            dst_path = current_dst / name
            if item.is_symlink():
                if not rel_dir and name in IGNORED_SOURCE_DIRS:
                    continue
                link_target = os.readlink(item.path)
                if not os.path.isabs(link_target):
                    resolved_target = (Path(item.path).parent / link_target).resolve()
                    if (
                        not resolved_target.is_relative_to(resolved_root)
                        and resolved_target.exists()
                    ):
                        link_target = str(resolved_target)
                os.symlink(link_target, dst_path)
                continue
            if item.is_dir(follow_symlinks=False):
                if name in IGNORED_SOURCE_DIRS or name.endswith(
                    (".egg-info", ".dist-info")
                ):
                    continue
                if exclude_dirs and Path(item.path).resolve() in exclude_dirs:
                    continue
                dst_path.mkdir(exist_ok=True)
                rel_path = f"{rel_dir}/{name}" if rel_dir else name
                stack.append((item.path, dst_path, rel_path))
                continue
            if not item.is_file(follow_symlinks=False):
                continue
            if name.endswith((".pyc", ".pyo")):
                continue
            if not rel_dir and name in _IGNORED_ROOT_FILES:
                continue
            shutil.copyfile(item.path, dst_path)
            mode = stat.S_IMODE(item.stat(follow_symlinks=False).st_mode)
            os.chmod(dst_path, mode | 0o200)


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
    preparation_lock: int | None = None,
) -> BuiltLocalPackages:
    """Build wheels for every local/overlay package and capture fingerprints."""
    if not inputs.packages:
        return BuiltLocalPackages((), (), ())
    output_dir.mkdir(parents=True, exist_ok=True)
    env_paths = set(inputs.paths)
    sources: list[LocalPackageSource] = []
    wheels: list[DerivedWheel] = []
    wheel_paths: list[Path] = []

    for index, locked in enumerate(inputs.packages):
        pkg_root = package_root(inputs, locked.root)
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
        version = verify_wheel_metadata(final_wheel, locked, contents=contents)
        wheel_sha256 = semantic_wheel_digest(final_wheel, contents=contents)
        top_levels = wheel_top_levels(contents)
        ignored_readme = _resolve_ignored_readme(
            pkg_root, locked.root, contents, env_paths
        )
        exclude_root_manifest = (
            locked.root == "." and inputs.declaration.manifest.name == "pyproject.toml"
        )
        fingerprint = source_tree_fingerprint(
            pkg_root,
            ignored_readme=ignored_readme,
            exclude_root_manifest=exclude_root_manifest,
        )
        sources.append(
            LocalPackageSource(
                root=locked.root,
                name=locked.name,
                version=version,
                top_level_modules=top_levels,
                source_fingerprint=fingerprint,
                ignored_readme=ignored_readme,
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
    _fingerprint_cache: FingerprintCache | None = None,
) -> bool:
    """Compare current source files and local package fingerprints without building."""
    try:
        return (
            _current_source(inputs, expected, _fingerprint_cache=_fingerprint_cache)
            == expected
        )
    except (ValueError, FileNotFoundError):
        return False


def verify_current_source(
    declaration: Environment, expected: EnvironmentSource, selected_platform: str
) -> None:
    """Require the authored source to retain its prepared bytes and fingerprints."""
    inputs = read_environment_inputs(declaration, platform=selected_platform)
    if _current_source(inputs, expected) != expected:
        msg = "Environment source changed during preparation"
        raise ValueError(msg)


def _current_source(
    inputs: EnvironmentInputs,
    expected: EnvironmentSource,
    *,
    _fingerprint_cache: FingerprintCache | None = None,
) -> EnvironmentSource:
    def _fingerprint(
        root: Path, ignored_readme: str | None, exclude_root_manifest: bool
    ) -> str:
        if _fingerprint_cache is None:
            return source_tree_fingerprint(
                root,
                ignored_readme=ignored_readme,
                exclude_root_manifest=exclude_root_manifest,
            )
        key = (root, ignored_readme, exclude_root_manifest)
        cached = _fingerprint_cache.get(key)
        if cached is None:
            try:
                cached = source_tree_fingerprint(
                    root,
                    ignored_readme=ignored_readme,
                    exclude_root_manifest=exclude_root_manifest,
                )
            except ValueError as error:
                _fingerprint_cache[key] = error
                raise
            _fingerprint_cache[key] = cached
        elif isinstance(cached, ValueError):
            raise cached
        return cached

    packages = tuple(
        package.model_copy(
            update={
                "source_fingerprint": _fingerprint(
                    package_root(inputs, package.root),
                    package.ignored_readme,
                    package.root == "." and expected.manifest_name == "pyproject.toml",
                )
            }
        )
        for package in expected.packages
    )
    return capture_environment_source(inputs, packages).source


def _resolve_ignored_readme(
    pkg_root: Path,
    locked_root: str,
    contents: dict[str, bytes],
    env_paths: set[str],
) -> str | None:
    readme_rel = declared_readme_path(pkg_root)
    if readme_rel is None:
        return None
    readme_entry = source_entry(pkg_root, readme_rel)
    if not isinstance(readme_entry, Path) or not readme_entry.is_file():
        return None
    virtual_readme = (
        readme_rel
        if locked_root == "."
        else str(PurePosixPath(locked_root) / readme_rel)
    )
    if virtual_readme in env_paths:
        return None
    if is_readme_packaged_in_wheel(readme_rel, readme_entry.read_bytes(), contents):
        return None
    return readme_rel


def _build_system_requires(root: Path) -> tuple[str, ...]:
    pyproject = root / "pyproject.toml"
    if not pyproject.is_file():
        return ("setuptools>=40.8.0",)
    document = tomllib.loads(pyproject.read_bytes().decode("utf-8"))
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
