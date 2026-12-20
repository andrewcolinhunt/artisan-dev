"""Capture canonical sliced manifest inputs without copying an arbitrary project tree."""

from __future__ import annotations

import hashlib
import stat
from collections.abc import Mapping
from dataclasses import dataclass
from importlib.resources.abc import Traversable
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Any, Literal, cast

import tomli
import yaml  # type: ignore[import-untyped]
from packaging.utils import canonicalize_name

from artisan.schemas.execution.prepared_environment import (
    NATIVE_ACTIVATION_FILENAME,
    NATIVE_BINDING_FILENAME,
    NATIVE_PENDING_FILENAME,
    NATIVE_WHEEL_DIRECTORY,
    EnvironmentFile,
    EnvironmentSource,
    LocalPackageSource,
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
    """One local package selected by the canonical lock for this platform."""

    root: str
    name: str
    version: str | None
    requirements: tuple[str, ...]
    requires_python: str | None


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


@dataclass(frozen=True)
class CapturedEnvironment:
    """Immutable file bytes paired with their portable content descriptor."""

    source: EnvironmentSource
    contents: tuple[bytes, ...]
    raw_files: tuple[tuple[str, bytes], ...] = ()

    def write(self, destination: Path) -> None:
        """Write captured bytes to a new owned workspace without reading sources."""
        destination.mkdir(parents=True, exist_ok=False)
        for name, content in self.raw_files:
            target = destination / name
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(content)
            target.chmod(0o644)
        for record, content in zip(self.source.files, self.contents, strict=True):
            target = destination / record.path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(content)
            target.chmod(0o644 | record.executable)
        for name in self.source.placeholders:
            target = destination / name
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(b"")
            target.chmod(0o644)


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
            NATIVE_PENDING_FILENAME,
            NATIVE_ACTIVATION_FILENAME,
            NATIVE_WHEEL_DIRECTORY,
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
    document = tomli.loads(manifest_bytes.decode("utf-8"))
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
    )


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
    paths = set(inputs.paths)
    for package in packages:
        for path in package.files:
            paths.add(str(PurePosixPath(package.root) / relative_path(path)))
    if manifest_name in paths or "pixi.lock" in paths:
        msg = (
            "Environment source files must not duplicate raw manifest or lock; "
            "they are tracked by selected_manifest_sha256 and selected_lock_sha256"
        )
        raise ValueError(msg)
    placeholder_paths = tuple(sorted(set(inputs.placeholders) - paths))
    records, contents = [], []
    for name in sorted(paths):
        entry = source_entry(inputs.root, name)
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
            packages=packages,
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
        document = tomli.loads(source_entry(root, path).read_bytes().decode("utf-8"))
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
