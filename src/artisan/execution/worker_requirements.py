"""Collect transport packages from trusted live definitions and schema registrations."""

from __future__ import annotations

import importlib.machinery
import importlib.metadata
import json
import os
import sys
import sysconfig
import tomllib
from collections.abc import Iterator, Mapping, Sequence
from importlib.resources.abc import Traversable
from pathlib import Path
from types import ModuleType
from typing import cast, get_args

from packaging.utils import canonicalize_name
from pydantic import BaseModel

from artisan.composites.base.compiled import CompiledPlan
from artisan.composites.base.composite_definition import CompositeDefinition
from artisan.composites.base.snapshots import parameter_class
from artisan.execution.environments._distribution_index import (
    installed_packages_distributions,
)
from artisan.execution.environments.called_operations import (
    in_process_called_definitions,
)
from artisan.execution.environments.local_packages import IGNORED_SOURCE_DIRS
from artisan.execution.environments.observed_sources import (
    observed_editable_owners,
    observed_editable_sources,
)
from artisan.execution.environments.source import (
    resolve_overlay_roots,
    source_entry,
)
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.schemas.artifact.registry import ArtifactTypeDef
from artisan.schemas.execution.prepared_environment import (
    PreparedNativeEnvironment,
    is_overlay_root,
)
from artisan.schemas.execution.worker_transport import TRANSPORT_PACKAGES
from artisan.schemas.operation_config.environment import Environment
from artisan.utils.application_modules import validate_application_modules

_REAL_OBSERVED_EDITABLE_SOURCES = observed_editable_sources


def observed_controller_sources(
    plan: CompiledPlan,
    provider_types: Sequence[type],
    *,
    application_modules: Sequence[str] = (),
    worker_environment: Environment | None = None,
    allow_unpackaged: bool = False,
) -> tuple[tuple[str, ...], dict[str, dict[str, Path]]]:
    """Qualify current installed ownership without a canonical source declaration."""
    return observed_definition_sources(
        _plan_definitions(plan, worker_environment=worker_environment),
        provider_types,
        application_modules=application_modules,
        worker_environment=worker_environment,
        allow_unpackaged=allow_unpackaged,
    )


def observed_definition_sources(
    definitions: Sequence[type[OperationDefinition] | type[CompositeDefinition]],
    provider_types: Sequence[type],
    *,
    application_modules: Sequence[str] = (),
    worker_environment: Environment | None = None,
    allow_unpackaged: bool = False,
) -> tuple[tuple[str, ...], dict[str, dict[str, Path]]]:
    """Collect observed import ownership for trusted live definition roots."""
    owners = installed_packages_distributions()
    candidates = set(TRANSPORT_PACKAGES)
    modules = _required_modules(definitions, provider_types, application_modules)
    for module in modules:
        candidates.update(owners.get(module.partition(".")[0], ()))
    candidates.update(
        observed_editable_owners(
            tuple(
                sys.modules[name]
                for name in modules
                if name in sys.modules
                and not owners.get(name.partition(".")[0])
                and not _standard_library(sys.modules[name])
            )
        )
    )
    candidate_names = tuple(sorted(candidates))
    if observed_editable_sources is _REAL_OBSERVED_EDITABLE_SOURCES:
        sources = observed_editable_sources(candidate_names, owners=owners)
    else:
        sources = observed_editable_sources(candidate_names)
    if worker_environment is not None and worker_environment.extra_packages:
        for overlay_name, overlay_files in _declared_overlay_sources(
            worker_environment.extra_packages
        ).items():
            if overlay_name in sources:
                msg = f"Overlay package {overlay_name!r} collides with an installed editable distribution"
                raise ValueError(msg)
            sources[overlay_name] = overlay_files
    names = collect_definition_packages(
        definitions,
        provider_types,
        editable_sources=sources,
        application_modules=application_modules,
        owners=owners,
        allow_unpackaged=allow_unpackaged,
    )
    return names, {name: paths for name, paths in sources.items() if name in names}


def collect_worker_packages(
    plan: CompiledPlan,
    provider_types: Sequence[type],
    *,
    editable_sources: Mapping[str, Mapping[str, Path]] | None = None,
    application_modules: Sequence[str] = (),
    worker_environment: Environment | None = None,
) -> tuple[str, ...]:
    """Collect a frozen creator plan's imported code and schema dependencies."""
    return collect_definition_packages(
        _plan_definitions(plan, worker_environment=worker_environment),
        provider_types,
        editable_sources=editable_sources,
        application_modules=application_modules,
    )


def collect_definition_packages(
    definitions: Sequence[type[OperationDefinition] | type[CompositeDefinition]],
    provider_types: Sequence[type],
    *,
    editable_sources: Mapping[str, Mapping[str, Path]] | None = None,
    application_modules: Sequence[str] = (),
    owners: Mapping[str, Sequence[str]] | None = None,
    allow_unpackaged: bool = False,
) -> tuple[str, ...]:
    """Derive required code packages without importing recorded names.

    Definitions, their parameter models, the active artifact registry and the
    selected provider and SDK roots are caller-authorized live code. Registry coverage is
    conservative because input configuration references can name any registered
    type. Installed metadata identifies distributions; the loaded module must
    actually belong to that distribution's files or qualified editable selection.
    Runtime compatibility subsequently checks the selected package versions.

    When ``allow_unpackaged=True`` (used only for non-cacheable bare
    ``LocalRunner()`` runs), live filesystem-backed modules and namespace packages
    that do not shadow any installed distribution are permitted without a
    ``.dist-info`` owner. Otherwise unpackaged definitions fail before transport.
    """
    modules = _required_modules(definitions, provider_types, application_modules)
    distribution_owners = (
        installed_packages_distributions() if owners is None else owners
    )
    selections: dict[str, Mapping[str, Path]] = {
        canonicalize_name(name): files
        for name, files in (editable_sources or {}).items()
    }
    selection_paths: dict[str, frozenset[Path]] = {
        name: frozenset(source.resolve() for source in files.values())
        for name, files in selections.items()
    }
    selection_top_levels = _selection_top_levels(selections)
    distribution_paths: dict[str, frozenset[Path]] = {}
    packages = set(TRANSPORT_PACKAGES)
    for name in sorted(modules):
        module = sys.modules.get(name)
        if name == "__main__":
            msg = (
                "Worker code '__main__' cannot be imported in a worker subprocess; "
                "place custom operations and artifact types in a .py module on "
                "sys.path or PYTHONPATH for bare LocalRunner(), or package them "
                "via Environment.from_pixi(..., extra_packages=[...]) for "
                "prepared, Modal, and Slurm runners"
            )
            raise ValueError(msg)
        if module is None:
            msg = f"Worker code {name!r} must come from an imported installed package"
            raise ValueError(msg)
        if _standard_library(module):
            continue
        filename = getattr(module, "__file__", None)
        resolved = None if filename is None else Path(filename).resolve()
        top = name.partition(".")[0]
        top_owners = distribution_owners.get(top, ())
        candidates = {*top_owners, *selections}
        matches = {
            canonicalize_name(candidate)
            for candidate in candidates
            if resolved is not None
            and resolved in _owned_paths(candidate, selection_paths, distribution_paths)
        }
        if len(matches) == 1:
            packages.update(matches)
            continue
        if len(matches) == 0 and allow_unpackaged:
            if top_owners or top in selection_top_levels:
                msg = (
                    f"Worker module {name!r} shadows an installed distribution; "
                    "remove the shadowing file from sys.path or PYTHONPATH"
                )
                raise ValueError(msg)
            if _has_live_filesystem_backing(module, resolved):
                continue
        msg = (
            f"Worker module {name!r} has no unique qualified distribution owner; "
            "use bare LocalRunner() for quick local prototyping with modules on "
            "sys.path or PYTHONPATH, or install the package into the active "
            "environment / declare it via "
            "Environment.from_pixi(..., extra_packages=[...]) for prepared, "
            "Modal, and Slurm runners"
        )
        raise ValueError(msg)
    return tuple(sorted(packages))


def unpackaged_controller_search_roots(
    plan: CompiledPlan,
    provider_types: Sequence[type],
    *,
    application_modules: Sequence[str] = (),
    worker_environment: Environment | None = None,
) -> tuple[Path, ...]:
    """Return filesystem search roots for unpackaged modules required by ``plan``."""
    return unpackaged_definition_search_roots(
        _plan_definitions(plan, worker_environment=worker_environment),
        provider_types,
        application_modules=application_modules,
    )


def unpackaged_definition_search_roots(
    definitions: Sequence[type[OperationDefinition] | type[CompositeDefinition]],
    provider_types: Sequence[type],
    *,
    application_modules: Sequence[str] = (),
) -> tuple[Path, ...]:
    """Return filesystem search roots for unpackaged modules required by ``definitions``."""
    modules = _required_modules(
        definitions, provider_types, application_modules, require_imported=False
    )
    owners = installed_packages_distributions()
    roots: list[Path] = []
    seen: set[Path] = set()
    for name in sorted(modules):
        module = sys.modules.get(name)
        if module is None or _standard_library(module):
            continue
        top = name.partition(".")[0]
        if owners.get(top):
            continue
        top_module = sys.modules.get(top) or module
        for root in _module_search_roots(top_module):
            if root not in seen:
                seen.add(root)
                roots.append(root)
    return tuple(roots)


def qualified_controller_sources(
    declaration: Environment, target: PreparedNativeEnvironment
) -> dict[str, dict[str, Path]]:
    """Bind controller editables and overlays to the prepared worker's packages.

    Environment resolution has already checked the declared source fingerprint.
    This maps each package's built-wheel top-level modules to controller source
    paths without hashing source bytes or assuming a specific build backend.
    """
    root = cast("Path | Traversable", getattr(declaration.manifest, "parent", None))
    overlay_roots = (
        resolve_overlay_roots(declaration) if declaration.extra_packages else {}
    )
    sources: dict[str, dict[str, Path]] = {}
    for package in target.source.packages:
        if is_overlay_root(package.root):
            overlay_dir = overlay_roots.get(package.root)
            if overlay_dir is None:
                msg = (
                    f"Prepared overlay package {package.name!r} is not declared on "
                    "the worker environment"
                )
                raise ValueError(msg)
            sources[package.name] = _package_module_files(
                overlay_dir, package.top_level_modules
            )
            continue
        try:
            distribution = importlib.metadata.distribution(package.name)
        except importlib.metadata.PackageNotFoundError:
            continue
        metadata = json.loads(distribution.read_text("direct_url.json") or "{}")
        if not metadata.get("dir_info", {}).get("editable", False):
            continue
        pkg_root = root if package.root == "." else source_entry(root, package.root)
        if not isinstance(pkg_root, Path):
            msg = "Editable worker code requires a filesystem source package"
            raise ValueError(msg)
        sources[package.name] = _package_module_files(
            pkg_root, package.top_level_modules
        )
    return sources


def _package_module_files(
    pkg_root: Path, top_level_modules: tuple[str, ...]
) -> dict[str, Path]:
    """Locate controller source files for a package's wheel top-level modules."""
    layout_roots: list[Path] = []
    resolved_pkg_root = pkg_root.resolve()
    for mod_name in top_level_modules:
        loaded = sys.modules.get(mod_name)
        filename = getattr(loaded, "__file__", None) if loaded is not None else None
        if filename is None:
            continue
        file_path = Path(filename).resolve()
        if not file_path.is_relative_to(resolved_pkg_root):
            continue
        parent = (
            file_path.parent.parent
            if file_path.stem == "__init__"
            else file_path.parent
        )
        if parent.is_dir() and parent not in layout_roots:
            layout_roots.append(parent)
    for candidate in (pkg_root / "src", pkg_root):
        if candidate.is_dir() and candidate not in layout_roots:
            layout_roots.append(candidate)
    files: dict[str, Path] = {}
    suffixes = importlib.machinery.all_suffixes()
    for mod_name in top_level_modules:
        for layout_root in layout_roots:
            mod_dir = layout_root / mod_name
            if mod_dir.is_dir() and not mod_dir.is_symlink():
                _scan_overlay_directory(mod_dir, mod_name, files)
                break
            matched_file = False
            for suffix in suffixes:
                mod_file = layout_root / f"{mod_name}{suffix}"
                if mod_file.is_file() and not mod_file.is_symlink():
                    files[f"{mod_name}{suffix}"] = mod_file
                    matched_file = True
            if matched_file:
                break
    return files


def _declared_overlay_sources(
    extra_packages: tuple[Path, ...],
) -> dict[str, dict[str, Path]]:
    """Map driver-imported files inside declared overlay packages to their owners."""
    sources: dict[str, dict[str, Path]] = {}
    for overlay_dir in extra_packages:
        if not overlay_dir.is_dir() or overlay_dir.resolve() != overlay_dir:
            msg = f"Overlay package root must be a resolved directory without symbolic links: {overlay_dir}"
            raise ValueError(msg)
        pyproject = source_entry(overlay_dir, "pyproject.toml")
        if not pyproject.is_file():
            msg = f"Overlay package requires a pyproject.toml: {overlay_dir}"
            raise ValueError(msg)
        document = tomllib.loads(pyproject.read_bytes().decode("utf-8"))
        project = document.get("project", {})
        raw_name = project.get("name") if isinstance(project, dict) else None
        if not isinstance(raw_name, str) or not raw_name:
            msg = f"Overlay package requires a non-empty [project].name: {overlay_dir}"
            raise ValueError(msg)
        canonical = canonicalize_name(raw_name)
        if canonical in sources:
            msg = f"Duplicate overlay package name: {canonical!r}"
            raise ValueError(msg)
        files: dict[str, Path] = {}
        _scan_overlay_directory(overlay_dir, "", files)
        sources[canonical] = files
    return sources


def _scan_overlay_directory(
    directory: Path, prefix: str, files: dict[str, Path]
) -> None:
    with os.scandir(directory) as entries:
        ordered = sorted(entries, key=lambda item: item.name)
    for item in ordered:
        if item.name in IGNORED_SOURCE_DIRS or item.name.endswith(
            (".egg-info", ".dist-info")
        ):
            continue
        if item.is_symlink():
            msg = "Overlay package source trees cannot contain symbolic links"
            raise ValueError(msg)
        rel = f"{prefix}/{item.name}" if prefix else item.name
        path = Path(item.path)
        if item.is_dir(follow_symlinks=False):
            _scan_overlay_directory(path, rel, files)
        elif item.is_file(follow_symlinks=False):
            files[rel] = path


def _required_modules(
    definitions: Sequence[type[OperationDefinition] | type[CompositeDefinition]],
    provider_types: Sequence[type],
    application_modules: Sequence[str],
    *,
    require_imported: bool = True,
) -> set[str]:
    if not provider_types:
        msg = "Worker coverage requires trusted provider code roots"
        raise ValueError(msg)
    if require_imported:
        for provider in provider_types:
            _require_imported_definition(provider)
    classes = list(provider_types)
    for definition in definitions:
        if require_imported:
            _require_imported_definition(definition)
        classes.append(definition)
        params = parameter_class(definition)
        if params is not None:
            classes.append(params)
    modules = {
        ".".join(name.split(".")[:count])
        for name in validate_application_modules(application_modules)
        for count in range(1, len(name.split(".")) + 1)
    }
    for artifact_definition in ArtifactTypeDef.get_all().values():
        classes.extend((artifact_definition, artifact_definition.model))
        policy = artifact_definition.reference_policy()
        if policy is not None:
            modules.add(policy.__module__)
    seen: set[type] = set()
    while classes:
        selected = classes.pop()
        if selected in seen:
            continue
        seen.add(selected)
        classes.extend(selected.__bases__)
        modules.add(selected.__module__)
        if issubclass(selected, BaseModel):
            for field in selected.model_fields.values():
                classes.extend(_annotation_classes(field.annotation))
    return modules


def _plan_definitions(
    plan: CompiledPlan,
    *,
    worker_environment: Environment | None = None,
) -> tuple[type[OperationDefinition] | type[CompositeDefinition], ...]:
    definitions = []
    for node in _plans(plan):
        node.instantiate()
        definitions.append(node.definition)
        definitions.extend(in_process_called_definitions(node, worker_environment))
    return tuple(definitions)


def _plans(plan: CompiledPlan) -> Iterator[CompiledPlan]:
    yield plan
    for call in plan.calls:
        yield from _plans(call.plan)


def _annotation_classes(annotation: object) -> Iterator[type]:
    if isinstance(annotation, type):
        yield annotation
    for argument in get_args(annotation):
        yield from _annotation_classes(argument)


def _require_imported_definition(definition: type) -> None:
    value: object = sys.modules.get(definition.__module__)
    for part in definition.__qualname__.split("."):
        value = getattr(value, part, None)
    if value is not definition:
        msg = "Prepared workers require importable packaged definitions"
        raise ValueError(msg)


def _standard_library(module: ModuleType) -> bool:
    if module.__name__.partition(".")[0] not in sys.stdlib_module_names:
        return module.__name__ == "builtins"
    if getattr(module.__spec__, "origin", None) in {"built-in", "frozen"}:
        return True
    filename = getattr(module, "__file__", None)
    if filename is None:
        return False
    path = Path(filename).resolve()
    return path.is_relative_to(sysconfig.get_path("stdlib")) and not any(
        path.is_relative_to(sysconfig.get_path(key)) for key in ("purelib", "platlib")
    )


def _owned_paths(
    name: str,
    selection_paths: Mapping[str, frozenset[Path]],
    distribution_paths: dict[str, frozenset[Path]],
) -> frozenset[Path]:
    canonical = canonicalize_name(name)
    selected = selection_paths.get(canonical)
    if selected is not None:
        return selected
    cached = distribution_paths.get(canonical)
    if cached is not None:
        return cached
    distribution = importlib.metadata.distribution(name)
    paths = frozenset(
        Path(str(distribution.locate_file(item))).resolve()
        for item in distribution.files or ()
        if ".." not in item.parts
    )
    distribution_paths[canonical] = paths
    return paths


def _selection_top_levels(
    selections: Mapping[str, Mapping[str, Path]],
) -> set[str]:
    tops: set[str] = set()
    for files in selections.values():
        for rel in files:
            head = rel.replace("\\", "/").split("/", 1)[0]
            if head.endswith(".py"):
                head = head.removesuffix(".py")
            if head.isidentifier():
                tops.add(head)
    return tops


def _has_live_filesystem_backing(module: ModuleType, resolved: Path | None) -> bool:
    if resolved is not None:
        return resolved.is_file()
    raw_path = getattr(module, "__path__", None)
    if raw_path is None:
        return False
    entries = list(raw_path)
    return bool(entries) and all(Path(entry).is_dir() for entry in entries)


def _module_search_roots(module: ModuleType) -> tuple[Path, ...]:
    filename = getattr(module, "__file__", None)
    if filename is not None:
        resolved = Path(filename).resolve()
        if not resolved.is_file():
            return ()
        root = (
            resolved.parent.parent if resolved.stem == "__init__" else resolved.parent
        )
        return (root,) if root.is_dir() else ()
    raw_path = getattr(module, "__path__", None)
    if raw_path is None:
        return ()
    roots: list[Path] = []
    for entry in raw_path:
        path = Path(entry).resolve()
        if path.is_dir() and path.parent.is_dir() and path.parent not in roots:
            roots.append(path.parent)
    return tuple(roots)
