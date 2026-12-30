"""Capture canonical sliced manifest inputs without copying an arbitrary project tree."""

from __future__ import annotations

import hashlib
import stat
import tomllib
from collections.abc import Container, Mapping
from dataclasses import dataclass
from importlib.resources.abc import Traversable
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Any, Literal, cast

import yaml  # type: ignore[import-untyped]
from packaging.requirements import Requirement
from packaging.specifiers import SpecifierSet
from packaging.utils import canonicalize_name
from packaging.version import InvalidVersion, Version

from artisan.schemas.execution.prepared_environment import (
    NATIVE_ACTIVATION_FILENAME,
    NATIVE_BINDING_FILENAME,
    NATIVE_DEPENDENCIES_FILENAME,
    NATIVE_OVERLAY_DIRECTORY,
    NATIVE_PENDING_FILENAME,
    NATIVE_WHEEL_DIRECTORY,
    EnvironmentFile,
    EnvironmentSource,
    LocalPackageSource,
    is_overlay_root,
    overlay_root_for,
)
from artisan.schemas.operation_config.environment import Environment
from artisan.utils.hashing import canonical_json_bytes

_YAML_LOADER = getattr(yaml, "CSafeLoader", yaml.SafeLoader)

_FEATURE_RUNTIME_KEYS = (
    "dependencies",
    "host-dependencies",
    "build-dependencies",
    "pypi-dependencies",
    "pypi-options",
    "activation",
    "system-requirements",
    "channels",
    "channel-priority",
    "solve-strategy",
)
_WORKSPACE_RUNTIME_KEYS = (
    "channels",
    "requires-pixi",
    "preview",
    "pypi-options",
    "channel-priority",
    "solve-strategy",
)
_PROJECT_PACKAGING_KEYS = (
    "name",
    "version",
    "requires-python",
    "dependencies",
    "optional-dependencies",
    "scripts",
    "gui-scripts",
    "entry-points",
    "readme",
    "license",
    "license-files",
    "dynamic",
)


@dataclass(frozen=True)
class LocalPackageInput:
    """One local package selected by the canonical lock or extra_packages overlay."""

    root: str
    name: str
    version: str | None
    requirements: tuple[str, ...]
    requires_python: str | None
    is_overlay: bool = False


@dataclass(frozen=True)
class EnvironmentInputs:
    """Resolved references awaiting bounded backend source selection."""

    declaration: Environment
    root: Path | Traversable
    paths: tuple[str, ...]
    packages: tuple[LocalPackageInput, ...]
    selected_manifest_sha256: str = ""
    selected_lock_sha256: str = ""
    raw_files: tuple[tuple[str, bytes], ...] = ()
    placeholders: tuple[str, ...] = ()
    overlay_roots: tuple[tuple[str, Path], ...] = ()
    workspace_identity: tuple[str | None, ...] = ()


@dataclass(frozen=True)
class CapturedEnvironment:
    """Immutable file bytes paired with their portable content descriptor."""

    source: EnvironmentSource
    contents: tuple[bytes, ...]
    raw_files: tuple[tuple[str, bytes], ...] = ()

    def write(
        self,
        destination: Path,
        *,
        only: Container[str] | None = None,
        placeholders: tuple[str, ...] | None = None,
    ) -> None:
        """Write captured bytes to a new owned workspace without reading sources.

        Args:
            destination: Directory to create.
            only: Source files to write besides the manifest and lock. Defaults to
                all of them. When omitted, local package README placeholders are
                also written as empty files for wheel builds.
            placeholders: Empty files to write for wheels that only other
                environments install. Defaults to those the source records.
        """
        destination.mkdir(parents=True, exist_ok=False)
        for name, content in self.raw_files:
            target = destination / name
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(content)
            target.chmod(0o644)
        for record, content in zip(self.source.files, self.contents, strict=True):
            if only is not None and record.path not in only:
                continue
            target = destination / record.path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(content)
            target.chmod(0o644 | record.executable)
        if placeholders is None:
            placeholders = self.source.placeholders
        for name in placeholders:
            target = destination / name
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(b"")
            target.chmod(0o644)
        if only is None:
            for name in self.source.readme_placeholders:
                target = destination / name
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(b"")
                target.chmod(0o644)


def base_dependency_paths(
    input_paths: tuple[str, ...], source: EnvironmentSource
) -> tuple[str, ...]:
    """Select manifest, lock, assets, and base package metadata without local code."""
    source_paths = {record.path for record in source.files}
    selected = {source.manifest_name, "pixi.lock", *input_paths}
    for package in source.packages:
        if is_overlay_root(package.root):
            continue
        manifest = (
            "pyproject.toml"
            if package.root == "."
            else str(PurePosixPath(package.root) / "pyproject.toml")
        )
        if manifest in source_paths or manifest == source.manifest_name:
            selected.add(manifest)
    return tuple(sorted(selected))


def relative_path(value: str, *, allow_root: bool = False) -> str:
    """Require canonical in-root names without shell expansion or traversal."""
    path = PurePosixPath(value)
    if allow_root and value in {".", "./"}:
        return "."
    if (
        not value
        or value == "."
        or path.is_absolute()
        or PureWindowsPath(value).drive
        or ".." in path.parts
        or "\\" in value
        or ":" in value
        or "__pycache__" in path.parts
        or path.parts[0]
        in {
            ".pixi",
            NATIVE_BINDING_FILENAME,
            NATIVE_DEPENDENCIES_FILENAME,
            NATIVE_PENDING_FILENAME,
            NATIVE_ACTIVATION_FILENAME,
            NATIVE_WHEEL_DIRECTORY,
            NATIVE_OVERLAY_DIRECTORY,
        }
        or any(character in value for character in "*?[]")
        or str(path) != value
    ):
        msg = (
            f"Environment input {value!r} must use exact canonical relative paths "
            "inside the manifest root"
        )
        raise ValueError(msg)
    return value


def source_entry(root: Path | Traversable, name: str) -> Path | Traversable:
    """Resolve a declared input while rejecting filesystem symbolic links."""
    relative_path(name)
    result = root
    for part in PurePosixPath(name).parts:
        result = result.joinpath(part)
        if isinstance(result, Path) and result.is_symlink():
            msg = "Environment source inputs cannot contain symbolic links"
            raise ValueError(msg)
    return result


def read_environment_inputs(
    declaration: Environment, *, platform: str
) -> EnvironmentInputs:
    """Read exact files and canonical sliced projections for one environment."""
    root = cast("Path | Traversable", getattr(declaration.manifest, "parent", None))
    if isinstance(root, Path) and root.resolve() != root:
        msg = "Environment source root must be resolved and free of symbolic links"
        raise ValueError(msg)
    manifest_name = declaration.manifest.name
    manifest_bytes = source_entry(root, manifest_name).read_bytes()
    document = tomllib.loads(manifest_bytes.decode("utf-8"))
    project = document if manifest_name == "pixi.toml" else document["tool"]["pixi"]
    sections = _selected_sections(project, declaration.name, platform=platform)
    paths = set(_extra_assets(document))
    for section in sections:
        activation = _table(section.get("activation", {}), "activation")
        paths.update(_strings(activation.get("scripts", []), "activation scripts"))
    lock_bytes = source_entry(root, "pixi.lock").read_bytes()
    lock = yaml.load(lock_bytes, Loader=_YAML_LOADER)
    local_files, placeholders, packages = _locked_local_inputs(
        lock, declaration.name, platform
    )
    _validate_unselected_metadata(root, local_files)
    paths.update(local_files)
    paths.discard(manifest_name)
    paths.discard("pixi.lock")
    canonical_paths = tuple(sorted(relative_path(path) for path in paths))
    placeholder_paths = tuple(
        sorted({relative_path(path) for path in placeholders} - set(canonical_paths))
    )
    has_root_local_package = any(package.root == "." for package in packages)
    overlay_packages: tuple[LocalPackageInput, ...] = ()
    overlay_roots: tuple[tuple[str, Path], ...] = ()
    if declaration.extra_packages:
        overlay_packages, overlay_roots = _read_overlay_packages(
            declaration.extra_packages,
            lock=lock,
            environment=declaration.name,
            platform=platform,
            base_root=root,
            base_document=document,
            base_manifest_name=manifest_name,
            base_packages=packages,
        )
        packages = tuple(
            sorted((*packages, *overlay_packages), key=lambda item: item.root)
        )
    selected_manifest_sha256 = _project_manifest_digest(
        document,
        manifest_name=manifest_name,
        env_name=declaration.name,
        platform=platform,
        has_root_local_package=has_root_local_package,
    )
    selected_lock_sha256 = _project_lock_digest(
        lock, env_name=declaration.name, platform=platform
    )
    raw_files = tuple(
        sorted(((manifest_name, manifest_bytes), ("pixi.lock", lock_bytes)))
    )
    return EnvironmentInputs(
        declaration=declaration,
        root=root,
        paths=canonical_paths,
        packages=packages,
        selected_manifest_sha256=selected_manifest_sha256,
        selected_lock_sha256=selected_lock_sha256,
        raw_files=raw_files,
        placeholders=placeholder_paths,
        overlay_roots=overlay_roots,
        workspace_identity=_workspace_identity(document, manifest_name),
    )


def _workspace_identity(
    document: dict[str, Any], manifest_name: str
) -> tuple[str | None, ...]:
    """Read the workspace name and version, which activation exports to programs."""
    if manifest_name == "pixi.toml":
        project, defaults = document, {}
    else:
        project, defaults = document["tool"]["pixi"], document.get("project", {})
    workspace = project.get("workspace", project.get("project", {}))
    return tuple(workspace.get(key, defaults.get(key)) for key in ("name", "version"))


def resolve_overlay_roots(declaration: Environment) -> dict[str, Path]:
    """Map each declared overlay package's virtual root to its host directory."""
    if not declaration.extra_packages:
        return {}
    roots: dict[str, Path] = {}
    for overlay_dir in declaration.extra_packages:
        if not overlay_dir.is_dir():
            msg = f"Overlay package directory does not exist: {overlay_dir}"
            raise ValueError(msg)
        if overlay_dir.resolve() != overlay_dir:
            msg = f"Overlay package root must be resolved and free of symbolic links: {overlay_dir}"
            raise ValueError(msg)
        pyproject = source_entry(overlay_dir, "pyproject.toml")
        if not pyproject.is_file():
            msg = f"Overlay package requires a pyproject.toml: {overlay_dir}"
            raise ValueError(msg)
        document = tomllib.loads(pyproject.read_bytes().decode("utf-8"))
        project = _table(document.get("project", {}), "overlay project")
        raw_name = project.get("name")
        if not isinstance(raw_name, str) or not raw_name:
            msg = f"Overlay package pyproject.toml requires a non-empty [project].name: {overlay_dir}"
            raise ValueError(msg)
        virtual_root = overlay_root_for(canonicalize_name(raw_name))
        if virtual_root in roots:
            msg = f"Duplicate overlay package name: {canonicalize_name(raw_name)!r}"
            raise ValueError(msg)
        roots[virtual_root] = overlay_dir
    return roots


def capture_environment_source(
    inputs: EnvironmentInputs,
    packages: tuple[LocalPackageSource, ...] = (),
) -> CapturedEnvironment:
    """Capture inferred inputs and the qualified backend's selected package files."""
    if {package.root for package in packages} != {
        package.root for package in inputs.packages
    }:
        msg = "Every locked local package requires a bounded source snapshot"
        raise ValueError(msg)
    manifest_name = cast(
        "Literal['pixi.toml', 'pyproject.toml']",
        inputs.declaration.manifest.name,
    )
    overlay_map = dict(inputs.overlay_roots)
    entries: dict[str, Path | Traversable] = {
        path: source_entry(inputs.root, path) for path in inputs.paths
    }
    for package in packages:
        overlay_dir = overlay_map.get(package.root)
        for path in package.files:
            rel = relative_path(path)
            virtual = str(PurePosixPath(package.root) / rel)
            if overlay_dir is not None:
                entries[virtual] = source_entry(overlay_dir, rel)
            else:
                entries[virtual] = source_entry(inputs.root, virtual)
    if manifest_name in entries or "pixi.lock" in entries:
        msg = (
            "Environment source files must not duplicate raw manifest or lock; "
            "they are tracked by selected_manifest_sha256 and selected_lock_sha256"
        )
        raise ValueError(msg)
    placeholder_paths = tuple(sorted(set(inputs.placeholders) - entries.keys()))
    normalized_packages = tuple(
        package.model_copy(update={"readme_placeholder": None})
        if (virtual_readme := package.virtual_readme_placeholder) is not None
        and virtual_readme in entries
        else package
        for package in packages
    )
    records, contents = [], []
    for name in sorted(entries):
        entry = entries[name]
        if not entry.is_file():
            msg = f"Declared environment input is not a regular file: {name}"
            raise ValueError(msg)
        content = entry.read_bytes()
        records.append(
            EnvironmentFile(
                path=name,
                sha256=hashlib.sha256(content).hexdigest(),
                executable=(stat.S_IMODE(entry.stat().st_mode) & 0o111)
                if isinstance(entry, Path)
                else 0,
            )
        )
        contents.append(content)
    return CapturedEnvironment(
        EnvironmentSource(
            manifest_name=manifest_name,
            name=inputs.declaration.name,
            selected_manifest_sha256=inputs.selected_manifest_sha256,
            selected_lock_sha256=inputs.selected_lock_sha256,
            files=tuple(records),
            packages=normalized_packages,
            placeholders=placeholder_paths,
        ),
        tuple(contents),
        inputs.raw_files,
    )


def _matching_targets(platform: str) -> frozenset[str]:
    if platform.startswith("linux-"):
        return frozenset({platform, "linux", "unix"})
    if platform.startswith("osx-"):
        return frozenset({platform, "osx", "unix"})
    if platform.startswith("win-"):
        return frozenset({platform, "win"})
    return frozenset({platform})


def _project_feature_section(
    section: Mapping[str, Any], *, platform: str
) -> dict[str, Any]:
    projected: dict[str, Any] = {}
    for key in _FEATURE_RUNTIME_KEYS:
        if key in section:
            projected[key] = section[key]
    targets = _table(section.get("target", {}), "target")
    allowed_targets = _matching_targets(platform)
    selected_targets: dict[str, Any] = {}
    for target_name in sorted(targets):
        if target_name not in allowed_targets:
            continue
        target_table = _table(targets[target_name], "target section")
        target_projected = {
            key: target_table[key]
            for key in _FEATURE_RUNTIME_KEYS
            if key in target_table
        }
        if target_projected:
            selected_targets[target_name] = target_projected
    if selected_targets:
        projected["target"] = selected_targets
    return projected


def _project_manifest_digest(
    document: dict[str, Any],
    *,
    manifest_name: str,
    env_name: str,
    platform: str,
    has_root_local_package: bool,
) -> str:
    pixi_root = document if manifest_name == "pixi.toml" else document["tool"]["pixi"]
    workspace_raw = pixi_root.get("workspace")
    if workspace_raw is None:
        workspace_raw = pixi_root.get("project", {})
    workspace = _table(workspace_raw, "workspace")
    projected_workspace = {
        key: workspace[key] for key in _WORKSPACE_RUNTIME_KEYS if key in workspace
    }
    projected_workspace["platform"] = platform

    environments = _table(pixi_root.get("environments", {}), "environments")
    selected_raw = environments.get(env_name, {})
    env_config = (
        {"features": list(selected_raw)}
        if isinstance(selected_raw, list)
        else _table(selected_raw, "environment")
    )
    features = _strings(env_config.get("features", []), "environment features")
    no_default_feature = bool(env_config.get("no-default-feature", False))
    declared_features = _table(pixi_root.get("feature", {}), "features")

    selected_features: list[dict[str, Any]] = []
    if not no_default_feature:
        selected_features.append(
            {
                "name": "default",
                "config": _project_feature_section(pixi_root, platform=platform),
            }
        )
    for feature in features:
        selected_features.append(
            {
                "name": feature,
                "config": _project_feature_section(
                    _table(declared_features[feature], "feature"), platform=platform
                ),
            }
        )
    env_inline = _project_feature_section(env_config, platform=platform)

    payload: dict[str, Any] = {
        "manifest_name": manifest_name,
        "environment": env_name,
        "workspace": projected_workspace,
        "features": list(features),
        "no_default_feature": no_default_feature,
        "solve_group": env_config.get("solve-group"),
        "feature_sections": selected_features,
        "environment_section": env_inline,
        "assets": list(_extra_assets(document)),
    }
    if manifest_name == "pyproject.toml" and has_root_local_package:
        project_table = _table(document.get("project", {}), "project")
        payload["project"] = {
            key: project_table[key]
            for key in _PROJECT_PACKAGING_KEYS
            if key in project_table
        }
        payload["build_system"] = _table(
            document.get("build-system", {}), "build-system"
        )
        tool_table = _table(document.get("tool", {}), "tool")
        hatch_table = _table(tool_table.get("hatch", {}), "hatch")
        payload["hatch"] = {
            key: hatch_table[key]
            for key in ("build", "metadata", "version")
            if key in hatch_table
        }
    return hashlib.sha256(
        b"artisan.manifest-slice\0" + canonical_json_bytes(payload)
    ).hexdigest()


def _project_lock_digest(lock: object, *, env_name: str, platform: str) -> str:
    document = _table(lock, "Pixi lock")
    environments = _table(document.get("environments"), "locked environments")
    selected_env = _table(environments[env_name], "locked environment")
    by_platform = _table(selected_env.get("packages"), "locked platform packages")
    selected_platform_key = _locked_platform_key(document, by_platform, platform)
    platform_descriptor: dict[str, Any] | None = None
    if "platforms" in document:
        for entry in document["platforms"]:
            descriptor = _table(entry, "locked platform descriptor")
            if descriptor.get("name") == selected_platform_key:
                platform_descriptor = descriptor
                break
    references = by_platform[selected_platform_key]
    conda_refs = {ref["conda"] for ref in references if "conda" in ref}
    pypi_refs = {ref["pypi"] for ref in references if "pypi" in ref}
    selected_packages = [
        record
        for record in document.get("packages", [])
        if (record.get("conda") is not None and record.get("conda") in conda_refs)
        or (record.get("pypi") is not None and record.get("pypi") in pypi_refs)
    ]
    sorted_refs = sorted(references, key=canonical_json_bytes)
    sorted_packages = sorted(selected_packages, key=canonical_json_bytes)
    payload: dict[str, Any] = {
        "version": document["version"],
        "platform": platform_descriptor,
        "channels": selected_env.get("channels", []),
        "indexes": selected_env.get("indexes", []),
        "references": sorted_refs,
        "packages": sorted_packages,
    }
    return hashlib.sha256(
        b"artisan.lock-slice\0" + canonical_json_bytes(payload)
    ).hexdigest()


def _table(value: object, label: str) -> dict[str, Any]:
    if not isinstance(value, dict) or any(not isinstance(key, str) for key in value):
        msg = f"Expected a {label} table"
        raise ValueError(msg)
    return value


def _strings(value: object, label: str) -> tuple[str, ...]:
    if not isinstance(value, list) or any(not isinstance(item, str) for item in value):
        msg = f"Expected a list of strings for {label}"
        raise ValueError(msg)
    return tuple(value)


def _extra_assets(document: dict[str, Any]) -> tuple[str, ...]:
    tool = _table(document.get("tool", {}), "tool")
    artisan = _table(tool.get("dexterity-artisan", {}), "dexterity-artisan")
    config = _table(artisan.get("environment", {}), "environment assets")
    if config.keys() - {"assets"}:
        msg = "Environment packaging accepts only the assets option"
        raise ValueError(msg)
    paths = _strings(config.get("assets", []), "environment assets")
    if len(paths) != len(set(paths)):
        msg = "Environment assets must not contain duplicates"
        raise ValueError(msg)
    return tuple(relative_path(path) for path in paths)


def _selected_sections(
    project: dict[str, Any], name: str, *, platform: str
) -> tuple[dict[str, Any], ...]:
    environments = _table(project.get("environments", {}), "environments")
    if name not in environments and name != "default":
        msg = f"Unknown Pixi environment: {name}"
        raise ValueError(msg)
    selected = environments.get(name, {})
    config = (
        {"features": selected}
        if isinstance(selected, list)
        else _table(selected, "environment")
    )
    features = _strings(config.get("features", []), "environment features")
    declared = _table(project.get("feature", {}), "features")
    sections = [] if config.get("no-default-feature", False) else [project]
    for feature in features:
        if feature not in declared:
            msg = f"Unknown Pixi feature: {feature}"
            raise ValueError(msg)
        sections.append(_table(declared[feature], "feature"))
    sections.append(config)
    allowed = _matching_targets(platform)
    return tuple(
        entry
        for section in sections
        for entry in (
            section,
            *(
                _table(target, "target section")
                for target_name, target in _table(
                    section.get("target", {}), "target"
                ).items()
                if target_name in allowed
            ),
        )
    )


def _locked_local_inputs(
    lock: object, environment: str, platform: str
) -> tuple[tuple[str, ...], tuple[str, ...], tuple[LocalPackageInput, ...]]:
    document = _table(lock, "Pixi lock")
    if document.get("version") != 7:
        msg = "Environment preparation requires Pixi lock format 7"
        raise ValueError(msg)
    environments = _table(document.get("environments"), "locked environments")
    try:
        selected_environment = _table(environments[environment], "locked environment")
        by_platform = _table(
            selected_environment.get("packages"), "locked platform packages"
        )
    except KeyError as error:
        msg = f"Lock has no {environment} environment for {platform}"
        raise ValueError(msg) from error
    selected_platform = _locked_platform_key(document, by_platform, platform)
    references = by_platform[selected_platform]
    selected = {reference["pypi"] for reference in references if "pypi" in reference}
    local_files: list[str] = []
    placeholders: list[str] = []
    packages: list[LocalPackageInput] = []
    for record in document.get("packages", []):
        path = record.get("pypi")
        if path is None or path.startswith(
            (
                "https://",
                "http://",
                "direct+https://",
                "direct+http://",
                "git+https://",
                "git+http://",
                "git+ssh://",
            )
        ):
            continue
        is_selected = path in selected
        if path.startswith("./"):
            path = path[2:] or "."
        try:
            path = relative_path(path, allow_root=True)
        except ValueError as error:
            msg = (
                f"Locked local dependency {path!r} must use exact canonical relative "
                "paths inside the manifest root; use "
                "Environment.from_pixi(..., extra_packages=[...]) for pure-Python "
                "overlays, or pin a Git URL, PEP 503 wheel index, or in-root .whl "
                "for standalone environments"
            )
            raise ValueError(msg) from error
        if path.endswith(".whl"):
            if PurePosixPath(path).name == ".whl":
                msg = "Environment inputs must name an ordinary wheel file"
                raise ValueError(msg)
            if is_selected:
                local_files.append(path)
            else:
                placeholders.append(path)
            continue
        if not is_selected:
            local_files.append(str(PurePosixPath(path) / "pyproject.toml"))
            continue
        packages.append(
            LocalPackageInput(
                root=path,
                name=canonicalize_name(record["name"]),
                version=record.get("version"),
                requirements=_strings(
                    record.get("requires_dist", []), "locked requirements"
                ),
                requires_python=record.get("requires_python"),
            )
        )
    return (
        tuple(sorted(set(local_files))),
        tuple(sorted(set(placeholders))),
        tuple(sorted(packages, key=lambda item: item.root)),
    )


def _locked_platform_key(
    document: dict[str, Any], packages: dict[str, Any], requested: str
) -> str:
    """Select one locked platform without ranking host virtual-package variants."""
    if "platforms" not in document:
        candidates = [requested] if requested in packages else []
    else:
        subdirs = _locked_platform_subdirs(document["platforms"])
        if packages.keys() - subdirs.keys():
            msg = "Locked environment references unknown platform descriptor names"
            raise ValueError(msg)
        candidates = [name for name in packages if subdirs[name] == requested]
    if len(candidates) != 1:
        msg = f"Lock requires exactly one platform for {requested!r} in the selected environment; found {candidates}"
        raise ValueError(msg)
    return candidates[0]


def _locked_platform_subdirs(value: object) -> dict[str, str]:
    """Validate the format-7 platform names used by environment package maps."""
    if not isinstance(value, list):
        msg = "Expected a list of locked platform descriptors"
        raise ValueError(msg)
    subdirs: dict[str, str] = {}
    for entry in value:
        descriptor = _table(entry, "locked platform descriptor")
        name = descriptor.get("name")
        subdir = descriptor.get("subdir", name)
        if (
            not isinstance(name, str)
            or not name
            or not isinstance(subdir, str)
            or not subdir
        ):
            msg = "Locked platform descriptors require nonempty name and subdir strings"
            raise ValueError(msg)
        if name in subdirs:
            msg = "Locked platform descriptors contain duplicate names"
            raise ValueError(msg)
        subdirs[name] = subdir
    return subdirs


def _validate_unselected_metadata(
    root: Path | Traversable, paths: tuple[str, ...]
) -> None:
    """Supply only static metadata needed by Pixi's whole-workspace lock check."""
    for path in paths:
        if PurePosixPath(path).name != "pyproject.toml":
            continue
        document = tomllib.loads(source_entry(root, path).read_bytes().decode("utf-8"))
        project, build = document.get("project", {}), document.get("build-system", {})
        hatch = document.get("tool", {}).get("hatch", {})
        if (
            project.get("dynamic")
            or not isinstance(project.get("name"), str)
            or not isinstance(project.get("version"), str)
            or build.get("build-backend") != "hatchling.build"
            or "backend-path" in build
            or hatch.get("version")
            or hatch.get("metadata", {}).get("hooks")
            or hatch.get("build", {}).get("hooks")
        ):
            msg = "Unselected local dependencies require static Hatch metadata for canonical lock validation; supply an ordinary wheel"
            raise ValueError(msg)


def _try_parse_version(raw: object) -> Version | None:
    if not isinstance(raw, str) or not raw:
        return None
    try:
        return Version(raw)
    except InvalidVersion:
        return None


def _parse_conda_filename(url: str) -> tuple[str | None, Version | None]:
    filename = url.rsplit("/", 1)[-1]
    for suffix in (".conda", ".tar.bz2"):
        if filename.endswith(suffix):
            filename = filename.removesuffix(suffix)
            break
    parts = filename.rsplit("-", 2)
    if len(parts) != 3:
        return None, None
    return parts[0], _try_parse_version(parts[1])


def _base_locked_package_versions(
    lock: object,
    *,
    environment: str,
    platform: str,
    base_root: Path | Traversable,
    base_document: dict[str, Any],
    base_manifest_name: str,
    base_packages: tuple[LocalPackageInput, ...],
) -> tuple[dict[str, Version | None], Version | None]:
    """Collect canonical Python package versions already locked in the base env."""
    document = _table(lock, "Pixi lock")
    environments = _table(document.get("environments"), "locked environments")
    selected_env = _table(environments[environment], "locked environment")
    by_platform = _table(selected_env.get("packages"), "locked platform packages")
    selected_platform = _locked_platform_key(document, by_platform, platform)
    references = by_platform[selected_platform]
    conda_refs = {ref["conda"] for ref in references if "conda" in ref}
    pypi_refs = {ref["pypi"] for ref in references if "pypi" in ref}

    versions: dict[str, Version | None] = {}
    python_version: Version | None = None
    for record in document.get("packages", []):
        pypi_ref = record.get("pypi")
        if pypi_ref is not None and pypi_ref in pypi_refs:
            raw_name = record.get("name")
            if isinstance(raw_name, str) and raw_name:
                versions[canonicalize_name(raw_name)] = _try_parse_version(
                    record.get("version")
                )
            continue
        conda_ref = record.get("conda")
        if conda_ref is not None and conda_ref in conda_refs:
            conda_name, conda_ver = _parse_conda_filename(str(conda_ref))
            if conda_name == "python" and conda_ver is not None:
                python_version = conda_ver
            for purl in record.get("purls") or ():
                if not isinstance(purl, str) or not purl.startswith("pkg:pypi/"):
                    continue
                body = purl.removeprefix("pkg:pypi/").split("?", 1)[0]
                purl_name, _, purl_ver = body.partition("@")
                if not purl_name:
                    continue
                parsed = _try_parse_version(purl_ver) or conda_ver
                versions.setdefault(canonicalize_name(purl_name), parsed)

    for pkg in base_packages:
        if versions.get(pkg.name) is not None:
            continue
        if pkg.root == "." and base_manifest_name == "pyproject.toml":
            project = base_document.get("project", {})
            if isinstance(project, dict):
                versions[pkg.name] = _try_parse_version(project.get("version"))
        else:
            pyproject_rel = (
                "pyproject.toml"
                if pkg.root == "."
                else str(PurePosixPath(pkg.root) / "pyproject.toml")
            )
            entry = source_entry(base_root, pyproject_rel)
            if entry.is_file():
                pkg_doc = tomllib.loads(entry.read_bytes().decode("utf-8"))
                project = pkg_doc.get("project", {})
                if isinstance(project, dict):
                    versions[pkg.name] = _try_parse_version(project.get("version"))
    return versions, python_version


def _read_overlay_packages(
    extra_packages: tuple[Path, ...],
    *,
    lock: object,
    environment: str,
    platform: str,
    base_root: Path | Traversable,
    base_document: dict[str, Any],
    base_manifest_name: str,
    base_packages: tuple[LocalPackageInput, ...],
) -> tuple[tuple[LocalPackageInput, ...], tuple[tuple[str, Path], ...]]:
    """Validate pure-Python overlay packages against the locked base environment."""
    base_versions, python_version = _base_locked_package_versions(
        lock,
        environment=environment,
        platform=platform,
        base_root=base_root,
        base_document=base_document,
        base_manifest_name=base_manifest_name,
        base_packages=base_packages,
    )
    base_names = set(base_versions) | {pkg.name for pkg in base_packages}

    parsed: list[tuple[str, Path, str, str, Version, tuple[str, ...], str | None]] = []
    overlay_versions: dict[str, Version | None] = {}
    for overlay_dir in extra_packages:
        if not overlay_dir.is_dir():
            msg = f"Overlay package directory does not exist: {overlay_dir}"
            raise ValueError(msg)
        if overlay_dir.resolve() != overlay_dir:
            msg = f"Overlay package root must be resolved and free of symbolic links: {overlay_dir}"
            raise ValueError(msg)
        pyproject = source_entry(overlay_dir, "pyproject.toml")
        if not pyproject.is_file():
            msg = f"Overlay package requires a pyproject.toml: {overlay_dir}"
            raise ValueError(msg)
        document = tomllib.loads(pyproject.read_bytes().decode("utf-8"))
        project = _table(document.get("project", {}), "overlay project")
        raw_name = project.get("name")
        raw_version = project.get("version")
        if not isinstance(raw_name, str) or not raw_name:
            msg = f"Overlay package pyproject.toml requires a non-empty [project].name: {overlay_dir}"
            raise ValueError(msg)
        if not isinstance(raw_version, str) or not raw_version:
            msg = f"Overlay package pyproject.toml requires a static [project].version: {overlay_dir}"
            raise ValueError(msg)
        parsed_version = _try_parse_version(raw_version)
        if parsed_version is None:
            msg = (
                f"Overlay package {raw_name!r} has an invalid version: {raw_version!r}"
            )
            raise ValueError(msg)
        canonical_name: str = str(canonicalize_name(raw_name))
        if canonical_name in base_names:
            msg = (
                f"Overlay package {canonical_name!r} collides with a package already "
                "present in the base environment"
            )
            raise ValueError(msg)
        if canonical_name in overlay_versions:
            msg = f"Duplicate overlay package name: {canonical_name!r}"
            raise ValueError(msg)
        optional_deps = project.get("optional-dependencies")
        if optional_deps:
            msg = (
                f"Overlay package {canonical_name!r} cannot declare [project.optional-dependencies]; "
                "remove optional-dependencies or give the experiment its own pixi.lock"
            )
            raise ValueError(msg)
        dependencies = _strings(project.get("dependencies", []), "overlay dependencies")
        requires_python = project.get("requires-python")
        if requires_python is not None and not isinstance(requires_python, str):
            msg = f"Overlay package {canonical_name!r} requires-python must be a string"
            raise ValueError(msg)
        overlay_versions[canonical_name] = parsed_version
        parsed.append(
            (
                overlay_root_for(canonical_name),
                overlay_dir,
                canonical_name,
                raw_version,
                parsed_version,
                dependencies,
                requires_python,
            )
        )

    available_versions: dict[str, Version | None] = {
        **base_versions,
        **overlay_versions,
    }
    overlay_inputs: list[LocalPackageInput] = []
    overlay_roots: list[tuple[str, Path]] = []
    for (
        virtual_root,
        overlay_dir,
        overlay_name,
        raw_version,
        _parsed_version,
        dependencies,
        requires_python,
    ) in sorted(parsed, key=lambda item: item[0]):
        if (
            requires_python is not None
            and python_version is not None
            and python_version not in SpecifierSet(requires_python)
        ):
            msg = (
                f"Overlay package {overlay_name!r} requires Python {requires_python!r}, "
                f"which is not satisfied by the base environment (Python {python_version})"
            )
            raise ValueError(msg)
        for raw_dep in dependencies:
            req = Requirement(raw_dep)
            if req.url is not None:
                msg = (
                    f"Overlay package {overlay_name!r} cannot declare URL dependency "
                    f"{raw_dep!r}; remove the dependency or give the experiment "
                    "its own pixi.lock"
                )
                raise ValueError(msg)
            dep_name = canonicalize_name(req.name)
            if dep_name not in available_versions:
                msg = (
                    f"Overlay package {overlay_name!r} requires {raw_dep!r}, which is "
                    "not in the base environment; remove the dependency or give "
                    "the experiment its own pixi.lock"
                )
                raise ValueError(msg)
            dep_version = available_versions[dep_name]
            if (
                req.specifier
                and dep_version is not None
                and dep_version not in req.specifier
            ):
                msg = (
                    f"Overlay package {overlay_name!r} requires {raw_dep!r}, which is "
                    f"not satisfied by the base environment ({dep_name}=={dep_version}); "
                    "adjust the dependency or give the experiment its own pixi.lock"
                )
                raise ValueError(msg)
        overlay_inputs.append(
            LocalPackageInput(
                root=virtual_root,
                name=overlay_name,
                version=raw_version,
                requirements=dependencies,
                requires_python=requires_python,
                is_overlay=True,
            )
        )
        overlay_roots.append((virtual_root, overlay_dir))
    return tuple(overlay_inputs), tuple(overlay_roots)
