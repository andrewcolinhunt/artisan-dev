"""Operation discovery and strict application bootstrap.

``discover()`` imports built-in and caller-authorized modules, expanding any
``__artisan_operations__`` module declarations within each authorized package
namespace. ``bootstrap_applications()`` imports only the authorized root
modules (without expanding operation catalogs) so workers and store readers can
register domain artifact types cheaply and strictly.

The underlying ``OperationDefinition._registry`` self-populates as a side
effect of importing a subclass (via ``__pydantic_init_subclass__``).
``discover()`` adds attribution, cycle-safe expansion, and error isolation.
"""

from __future__ import annotations

import importlib
import sys
from collections.abc import Sequence
from typing import Literal

from artisan._registration import (
    _commit_lock,
    concurrent_registration_modules,
    pending_registrations,
    register,
    registration_view,
)
from artisan.composites.base.composite_definition import CompositeDefinition
from artisan.errors import ApplicationRegistrationError
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.registry.models import (
    DiscoveryError,
    DiscoveryReport,
    DiscoverySource,
    NameCollision,
)
from artisan.utils.application_modules import (
    module_is_within,
    resolve_application_modules,
    validate_application_modules,
)

type _SourceKind = Literal["builtin", "manual", "application"]

_BUILTIN_MODULES = ("artisan.operations.curator",)
_OPERATIONS_ATTR = "__artisan_operations__"
_bootstrapped_modules: list[str] = []
_expanded_catalogs: set[str] = set()
_failed_imports: dict[str, str] = {}
_rolled_back_modules: set[str] = set()
_import_collisions: dict[str, list[tuple[str, str, str]]] = {}


def discover(
    extra_modules: Sequence[str] | None = None, *, include_environment: bool = True
) -> DiscoveryReport:
    """Import built-in + authorized modules and expand declared operation catalogs.

    Idempotent: re-importing already-loaded modules is a no-op (Python's
    module cache) and ``__pydantic_init_subclass__`` does not re-fire for
    classes already defined. Any imported module defining
    ``__artisan_operations__`` has its declared in-scope operation modules
    imported individually and attributed as ``kind="application"`` (or
    ``"builtin"`` for built-in modules).

    Args:
        extra_modules: Additional dotted module paths to import. Merged
            with the comma-separated list in ``ARTISAN_LOAD_MODULES`` and
            deduplicated.
        include_environment: Merge operator environment only at trusted entry
            points. Set false when the received module list is already resolved.

    Returns:
        ``DiscoveryReport`` with one ``DiscoverySource`` per imported
        module, ``DiscoveryError`` per failed import or invalid declaration
        (not raised), and ``NameCollision`` per duplicate-name registration.
    """
    modules = (
        resolve_application_modules(extra_modules)
        if include_environment
        else validate_application_modules(
            () if extra_modules is None else extra_modules
        )
    )
    return _run_discovery(
        builtins=_BUILTIN_MODULES, manual=modules, expand_operations=True
    )


def _run_discovery(
    *,
    builtins: Sequence[str],
    manual: Sequence[str],
    expand_operations: bool,
) -> DiscoveryReport:
    collisions: list[NameCollision] = []
    sources: list[DiscoverySource] = []
    errors: list[DiscoveryError] = []
    visited: set[str] = set()
    unattributed: dict[str, type[OperationDefinition] | type[CompositeDefinition]] = {}

    def visit(module_path: str, kind: _SourceKind) -> None:
        if module_path in visited:
            return
        visited.add(module_path)
        source = _import_and_attribute(
            module_path, kind, errors, collisions, unattributed
        )
        if source is None:
            return
        sources.append(source)
        if not expand_operations:
            return
        declared = getattr(sys.modules.get(module_path), _OPERATIONS_ATTR, None)
        if declared is None:
            return
        child_kind: _SourceKind = "builtin" if kind == "builtin" else "application"
        for child in _resolve_declared_operations(module_path, declared, errors):
            visit(child, child_kind)

    for module_path in builtins:
        visit(module_path, "builtin")
    for module_path in manual:
        visit(module_path, "manual")

    public_ops = sum(
        1 for cls in OperationDefinition.get_all().values() if not cls.internal
    )
    public_composites = sum(
        1 for cls in CompositeDefinition.get_all().values() if not cls.internal
    )
    return DiscoveryReport(
        operations_count=public_ops + public_composites,
        composites_count=public_composites,
        sources=sources,
        errors=errors,
        name_collisions=collisions,
    )


def _resolve_declared_operations(
    module_path: str,
    declared: object,
    errors: list[DiscoveryError],
) -> tuple[str, ...]:
    """Validate an authorized module's ``__artisan_operations__`` declaration."""
    try:
        candidates = validate_application_modules(declared)
    except ApplicationRegistrationError as exc:
        errors.append(
            DiscoveryError(
                module=module_path,
                error_type=type(exc).__name__,
                error_message=str(exc),
            )
        )
        return ()

    allowed: list[str] = []
    for child in candidates:
        if not module_is_within(child, module_path):
            errors.append(
                DiscoveryError(
                    module=module_path,
                    error_type=ApplicationRegistrationError.__name__,
                    error_message=(
                        f"Declared operation module {child!r} is outside {module_path!r}"
                    ),
                )
            )
            continue
        allowed.append(child)
    return tuple(allowed)


def _import_and_attribute(
    module_path: str,
    kind: _SourceKind,
    errors: list[DiscoveryError],
    collisions: list[NameCollision],
    unattributed: dict[str, type[OperationDefinition] | type[CompositeDefinition]],
) -> DiscoverySource | None:
    """Import one module, capturing failures and attributing new registrations.

    Attribution credits any op newly registered during this import (or
    transitively registered earlier in the same discovery pass) whose
    ``__module__`` is ``module_path`` or a submodule of it.
    """
    with pending_registrations() as pending:
        try:
            importlib.import_module(module_path)
            committed = pending.commit()
        except BaseException as exc:
            _rolled_back_modules.update(
                name for name in pending.modules if name in sys.modules
            )
            if not isinstance(exc, Exception):
                raise
            _failed_imports[module_path] = type(exc).__name__
            errors.append(
                DiscoveryError(
                    module=module_path,
                    error_type=type(exc).__name__,
                    error_message=str(exc),
                )
            )
            return None

    new_collisions: list[tuple[str, str, str]] = []
    for collision_list in (
        OperationDefinition._name_collisions,
        CompositeDefinition._name_collisions,
    ):
        new_collisions.extend(
            committed.view(collision_list)[len(committed.before(collision_list)) :]
        )
    if new_collisions:

        def record_collisions() -> bool:
            attribution = registration_view(_import_collisions)
            attribution[module_path] = [
                *attribution.get(module_path, ()),
                *new_collisions,
            ]
            return True

        register(None, record_collisions)
        collisions.extend(
            NameCollision(name=name, first_module=first, second_module=second)
            for name, first, second in new_collisions
        )
    for registry in (OperationDefinition._registry, CompositeDefinition._registry):
        registry_before = committed.before(registry)
        for name, cls in committed.view(registry).items():
            if name not in registry_before:
                unattributed[name] = cls

    matched = [
        name
        for name, cls in unattributed.items()
        if module_is_within(cls.__module__, module_path)
    ]
    for name in matched:
        unattributed.pop(name, None)

    return DiscoverySource(
        kind=kind,
        module=module_path,
        classes_registered=sorted(matched),
    )


def bootstrap_applications(modules: Sequence[str], *, purpose: str = "runtime") -> None:
    """Load already resolved trusted applications strictly, without catalog expansion.

    Imports only built-in curators and the explicitly authorized modules so
    workers and store readers can register domain artifact types without
    importing operation catalogs.

    Args:
        modules: Installed dotted module names explicitly authorized by the caller.
        purpose: Runtime boundary used in configuration diagnostics.

    Raises:
        ApplicationRegistrationError: An import fails, a relevant registration
            collides, or an overlapping import is unfinished or needs a restart.
    """
    resolved = validate_application_modules(modules)
    selected = (*_BUILTIN_MODULES, *resolved)
    _check_startup_state(selected, purpose)
    report = _run_discovery(
        builtins=_BUILTIN_MODULES, manual=resolved, expand_operations=False
    )
    if report.errors:
        failure = report.errors[0]
        msg = f"Application {failure.module} failed to load for {purpose} ({failure.error_type}); restart the interpreter"
        raise ApplicationRegistrationError(msg) from None
    _check_startup_state(selected, purpose)
    if any(
        module_is_within(imported, name) or module_is_within(name, imported)
        for imported in registration_view(_import_collisions)
        for name in selected
    ):
        msg = f"Conflicting operation registrations in authorized applications prevent {purpose}"
        raise ApplicationRegistrationError(msg)
    for collision_list in (
        OperationDefinition._name_collisions,
        CompositeDefinition._name_collisions,
    ):
        for _, _, rejected_module in registration_view(collision_list):
            if any(module_is_within(rejected_module, name) for name in selected):
                msg = f"Conflicting operation registrations in authorized applications prevent {purpose}"
                raise ApplicationRegistrationError(msg)
    if resolved:

        def record_bootstrapped() -> bool:
            recorded = registration_view(_bootstrapped_modules)
            added = False
            for name in resolved:
                if name not in recorded:
                    recorded.append(name)
                    added = True
            return added

        register(None, record_bootstrapped)


def bootstrapped_applications() -> tuple[str, ...]:
    """Return active trusted application modules for the current execution scope.

    Inside ``worker_application_scope``, returns strictly that worker's
    qualified ``application_modules`` tuple without widening it with
    process-wide bootstrapped modules. Outside a worker scope, returns the
    deduplicated modules loaded via ``bootstrap_applications()`` in
    registration order.
    """
    from artisan.execution.application_bootstrap import _live_applications

    live = _live_applications.get()
    if live is not None:
        return live
    with _commit_lock:
        return tuple(dict.fromkeys(registration_view(_bootstrapped_modules)))


def _reset_bootstrapped_applications(
    modules: Sequence[str] = (),
) -> tuple[str, ...]:
    """Replace process-wide bootstrapped modules for test isolation."""
    validated = validate_application_modules(modules)
    with _commit_lock:
        previous = tuple(_bootstrapped_modules)
        _bootstrapped_modules.clear()
        _bootstrapped_modules.extend(validated)
        _expanded_catalogs.clear()
        return previous


def _ensure_discovered_catalogs(
    load_modules: Sequence[str] | None = None,
) -> None:
    """Lazily expand declared operation catalogs for bootstrapped and explicit modules."""
    explicit = (
        validate_application_modules(load_modules) if load_modules is not None else ()
    )
    if explicit:
        _check_discovery_state(explicit, purpose="operation discovery")
    bootstrapped = bootstrapped_applications()
    candidates = tuple(dict.fromkeys((*bootstrapped, *explicit)))
    with _commit_lock:
        to_expand = tuple(
            module
            for module in candidates
            if module not in _expanded_catalogs or module not in sys.modules
        )
    if not to_expand:
        return
    report = _run_discovery(
        builtins=_BUILTIN_MODULES,
        manual=to_expand,
        expand_operations=True,
    )
    root_error_modules = {
        error.module for error in report.errors if error.module in to_expand
    }
    loaded_roots = {source.module for source in report.sources}
    completed = tuple(
        module
        for module in to_expand
        if module in loaded_roots and module not in root_error_modules
    )
    if completed:
        with _commit_lock:
            _expanded_catalogs.update(completed)
    for error in report.errors:
        if error.module in explicit and error.module in root_error_modules:
            msg = (
                f"Module {error.module!r} failed to load during operation "
                f"discovery ({error.error_type})"
            )
            raise ApplicationRegistrationError(msg) from None


def _check_discovery_state(selected: Sequence[str], purpose: str) -> None:
    """Check pending registrations and failed/rolled-back root or ancestor modules."""
    pending = concurrent_registration_modules()
    for name in selected:
        if any(
            module_is_within(module, name) or module_is_within(name, module)
            for module in pending
        ):
            msg = f"Application {name} still has pending registrations for {purpose}"
            error = ApplicationRegistrationError(msg)
            error.envelope.hint = "Retry after the other application import finishes."
            raise error
    for failed in _failed_imports.copy():
        if any(module_is_within(name, failed) for name in selected):
            msg = f"Application {failed} previously failed during import; restart the interpreter before {purpose}"
            raise ApplicationRegistrationError(msg)
    for affected in sorted(_rolled_back_modules.copy()):
        if any(module_is_within(name, affected) for name in selected):
            msg = f"Application {affected} had registrations rolled back; restart the interpreter before {purpose}"
            raise ApplicationRegistrationError(msg)


def _check_startup_state(selected: Sequence[str], purpose: str) -> None:
    pending = concurrent_registration_modules()
    for name in selected:
        if any(
            module_is_within(module, name) or module_is_within(name, module)
            for module in pending
        ):
            msg = f"Application {name} still has pending registrations for {purpose}"
            error = ApplicationRegistrationError(msg)
            error.envelope.hint = "Retry after the other application import finishes."
            raise error
    for failed in _failed_imports.copy():
        if any(
            module_is_within(failed, name) or module_is_within(name, failed)
            for name in selected
        ):
            msg = f"Application {failed} previously failed during import; restart the interpreter before {purpose}"
            raise ApplicationRegistrationError(msg)
    for affected in sorted(_rolled_back_modules.copy()):
        if any(
            module_is_within(affected, name) or module_is_within(name, affected)
            for name in selected
        ):
            msg = f"Application {affected} had registrations rolled back; restart the interpreter before {purpose}"
            raise ApplicationRegistrationError(msg)
