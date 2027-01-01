"""Register caller-authorized applications from qualified worker import payloads."""

from __future__ import annotations

import importlib.machinery
import importlib.metadata
import sys
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType, ModuleType

from packaging.utils import canonicalize_name

from artisan.execution.environments._distribution_index import (
    distribution_metadata_is_unpatched,
    distribution_top_levels,
    installed_packages_distributions,
)
from artisan.execution.environments.observed_sources import observed_editable_sources
from artisan.execution.worker_requirements import (
    _owned_paths,
    _selection_top_levels,
    _standard_library,
)
from artisan.registry import bootstrap_applications
from artisan.schemas.execution.worker_transport import (
    DistributionMetadata,
    RuntimeCompatibility,
)
from artisan.utils.application_modules import validate_application_modules


@dataclass(frozen=True)
class _VerifiedBootstrap:
    """Live interpreter state proven during initial worker application verification."""

    modules: tuple[str, ...]
    compatibility: RuntimeCompatibility
    sys_path: tuple[str, ...]
    checked_modules: tuple[str, ...]
    origins: Mapping[str, str]
    package_paths: Mapping[str, tuple[str, ...]]
    allow_unpackaged: bool = False


_live_applications: ContextVar[tuple[str, ...] | None] = ContextVar(
    "artisan_live_applications", default=None
)
_verified_bootstrap: ContextVar[_VerifiedBootstrap | None] = ContextVar(
    "artisan_verified_bootstrap", default=None
)


@contextmanager
def worker_application_scope(
    modules: tuple[str, ...],
    *,
    verified: _VerifiedBootstrap | None = None,
) -> Iterator[None]:
    """Bind the verified live preamble to the subsequent admitted entry."""
    token = _live_applications.set(modules)
    verified_token = _verified_bootstrap.set(verified)
    try:
        yield
    finally:
        _verified_bootstrap.reset(verified_token)
        _live_applications.reset(token)


def validate_worker_applications(
    modules: Sequence[str],
    *,
    qualified_modules: Sequence[str],
) -> tuple[str, ...]:
    """Check the resolved application selection without reopening controller code."""
    selected = validate_application_modules(modules)
    live = _live_applications.get()
    if live is not None and selected != live:
        msg = "Application bootstrap differs from the live call selection"
        raise ValueError(msg)
    if selected != validate_application_modules(qualified_modules):
        msg = "Application bootstrap differs from the qualified software selection"
        raise ValueError(msg)
    return selected


def bootstrap_worker_applications(
    modules: Sequence[str],
    *,
    qualified_modules: Sequence[str],
    compatibility: RuntimeCompatibility | None,
    allow_unpackaged: bool = False,
) -> None:
    """Check worker import coverage before unpickling or durable row hydration.

    Names come from the live dispatch, never stored artifacts, replay metadata,
    or environment. Resolving parent packages without executing them prevents an
    unrelated shadow package from gaining import authority through a valid name.
    """
    _bootstrap_worker_applications_with_proof(
        modules,
        qualified_modules=qualified_modules,
        compatibility=compatibility,
        allow_unpackaged=allow_unpackaged,
    )


def _bootstrap_worker_applications_with_proof(
    modules: Sequence[str],
    *,
    qualified_modules: Sequence[str],
    compatibility: RuntimeCompatibility | None,
    allow_unpackaged: bool = False,
) -> _VerifiedBootstrap | None:
    selected = validate_worker_applications(
        modules, qualified_modules=qualified_modules
    )
    if not selected:
        return None
    if compatibility is None:
        msg = "Application bootstrap requires qualified worker code"
        raise ValueError(msg)
    verified = _verified_bootstrap.get()
    if not _matches_verified_bootstrap(
        verified, selected, compatibility, allow_unpackaged=allow_unpackaged
    ):
        verified = _verify_imports(
            selected, compatibility, allow_unpackaged=allow_unpackaged
        )
    bootstrap_applications(selected, purpose="qualified worker")
    return verified


def _matches_verified_bootstrap(
    verified: _VerifiedBootstrap | None,
    selected: tuple[str, ...],
    compatibility: RuntimeCompatibility,
    *,
    allow_unpackaged: bool = False,
) -> bool:
    if (
        verified is None
        or (verified.allow_unpackaged and not allow_unpackaged)
        or verified.modules != selected
        or verified.compatibility != compatibility
        or tuple(sys.path) != verified.sys_path
    ):
        return False
    for name in verified.checked_modules:
        loaded = sys.modules.get(name)
        if loaded is None:
            return False
        origin = verified.origins.get(name)
        if origin is not None and getattr(loaded, "__file__", None) != origin:
            return False
        paths = verified.package_paths.get(name)
        if paths is not None and tuple(getattr(loaded, "__path__", ())) != paths:
            return False
    return True


def _package_owners(
    packages: Mapping[str, DistributionMetadata],
    sources: Mapping[str, Mapping[str, Path]],
) -> Mapping[str, Sequence[str]]:
    if not distribution_metadata_is_unpatched():
        return importlib.metadata.packages_distributions()
    owners: dict[str, list[str]] = {}
    for name in packages:
        if name in sources:
            continue
        try:
            distribution = importlib.metadata.distribution(name)
        except importlib.metadata.PackageNotFoundError:
            continue
        for top in distribution_top_levels(distribution):
            owners.setdefault(top, []).append(name)
    return owners


def _find_spec_without_importing(
    name: str, search: Sequence[str] | None
) -> importlib.machinery.ModuleSpec | None:
    """Find a module or nested PEP 420 namespace package without importing parents."""
    builtin = importlib.machinery.BuiltinImporter.find_spec(
        name
    ) or importlib.machinery.FrozenImporter.find_spec(name)
    if builtin is not None:
        return builtin
    try:
        return importlib.machinery.PathFinder.find_spec(name, search)
    except KeyError as exc:
        # CPython's _NamespacePath.__init__ looks up sys.modules[parent] for nested
        # namespace packages; synthesize the namespace spec directly when pre-checking.
        parent, dot, tail = name.rpartition(".")
        if not dot or search is None or exc.args != (parent,) or parent in sys.modules:
            raise
        locations = [
            str(Path(entry) / tail) for entry in search if (Path(entry) / tail).is_dir()
        ]
        if not locations:
            return None
        spec = importlib.machinery.ModuleSpec(name, None, is_package=True)
        spec.submodule_search_locations = locations
        return spec


def _verify_imports(
    selected: tuple[str, ...],
    compatibility: RuntimeCompatibility,
    *,
    allow_unpackaged: bool = False,
) -> _VerifiedBootstrap:
    packages = {package.name: package for package in compatibility.packages}
    sources = observed_editable_sources(tuple(packages))
    owners = _package_owners(packages, sources)
    installed_owners = installed_packages_distributions() if allow_unpackaged else {}
    selection_paths: dict[str, frozenset[Path]] = {
        canonicalize_name(name): frozenset(
            source.resolve() for source in files.values()
        )
        for name, files in sources.items()
    }
    selection_top_levels = _selection_top_levels(sources) if allow_unpackaged else set()
    distribution_paths: dict[str, frozenset[Path]] = {}
    checked: set[str] = set()
    checked_modules: list[str] = []
    seen_modules: set[str] = set()
    origins: dict[str, str] = {}
    package_paths: dict[str, tuple[str, ...]] = {}
    for application in selected:
        search: Sequence[str] | None = None
        for count in range(1, len(application.split(".")) + 1):
            name = ".".join(application.split(".")[:count])
            spec = _find_spec_without_importing(name, search)
            if spec is None:
                msg = f"Application module {name!r} has no qualified import payload"
                raise ValueError(msg)
            top = name.partition(".")[0]
            if spec.origin is None:
                ns_locations = spec.submodule_search_locations
                if (
                    not allow_unpackaged
                    or not ns_locations
                    or not all(Path(loc).is_dir() for loc in ns_locations)
                ):
                    msg = f"Application module {name!r} has no qualified import payload"
                    raise ValueError(msg)
                ns_paths = tuple(ns_locations)
                if (
                    installed_owners.get(top)
                    or owners.get(top)
                    or top in selection_top_levels
                ):
                    msg = (
                        f"Application module {name!r} is outside qualified worker code"
                    )
                    raise ValueError(msg)
                loaded = sys.modules.get(name)
                if loaded is not None and (
                    getattr(loaded, "__file__", None) is not None
                    or tuple(getattr(loaded, "__path__", ())) != ns_paths
                ):
                    msg = f"Application package {name!r} changed its qualified import path"
                    raise ValueError(msg)
                search = ns_paths
                if name not in seen_modules:
                    seen_modules.add(name)
                    checked_modules.append(name)
                    package_paths[name] = ns_paths
                checked.add(name)
                continue
            module = ModuleType(name)
            module.__file__, module.__spec__ = spec.origin, spec
            loaded = sys.modules.get(name)
            is_stdlib = _standard_library(module)
            if (
                loaded is not None
                and not is_stdlib
                and getattr(loaded, "__file__", None) != spec.origin
            ):
                msg = f"Application module {name!r} differs from its import path"
                raise ValueError(msg)
            search = spec.submodule_search_locations
            if (
                loaded is not None
                and search is not None
                and tuple(getattr(loaded, "__path__", ())) != tuple(search)
            ):
                msg = f"Application package {name!r} changed its qualified import path"
                raise ValueError(msg)
            if name not in seen_modules:
                seen_modules.add(name)
                checked_modules.append(name)
                if not is_stdlib:
                    origins[name] = spec.origin
                if search is not None:
                    package_paths[name] = tuple(search)
            if name in checked or is_stdlib:
                continue
            claimed_owners = owners.get(top, ())
            all_installed = installed_owners.get(top, ())
            if (
                allow_unpackaged
                and not all_installed
                and not claimed_owners
                and top not in selection_top_levels
            ):
                resolved = Path(spec.origin).resolve()
                if not resolved.is_file():
                    msg = f"Application module {name!r} has no qualified import payload"
                    raise ValueError(msg)
            else:
                _verify_payload(
                    module,
                    (*claimed_owners, *all_installed),
                    packages,
                    selection_paths,
                    distribution_paths,
                )
            checked.add(name)
    return _VerifiedBootstrap(
        modules=selected,
        compatibility=compatibility,
        sys_path=tuple(sys.path),
        checked_modules=tuple(checked_modules),
        origins=MappingProxyType(origins),
        package_paths=MappingProxyType(package_paths),
        allow_unpackaged=allow_unpackaged,
    )


def _verify_payload(
    module: ModuleType,
    owners: Sequence[str],
    packages: Mapping[str, DistributionMetadata],
    selection_paths: Mapping[str, frozenset[Path]],
    distribution_paths: dict[str, frozenset[Path]],
) -> None:
    filename = getattr(module, "__file__", None)
    resolved = None if filename is None else Path(filename).resolve()
    matches = [
        owner
        for owner in sorted(
            {canonicalize_name(name) for name in (*owners, *selection_paths)}
        )
        if owner in packages
        and importlib.metadata.version(owner) == packages[owner].version
        and resolved is not None
        and resolved in _owned_paths(owner, selection_paths, distribution_paths)
    ]
    if len(matches) != 1:
        msg = f"Application module {module.__name__!r} is outside qualified worker code"
        raise ValueError(msg)
