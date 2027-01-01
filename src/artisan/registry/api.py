"""Public registry surface: ``list_operations``, ``describe``, ``examples``.

The registry self-populates as a side effect of importing op modules; callers
may invoke ``artisan.registry.discover()`` for explicit module loading and
attribution.
"""

from __future__ import annotations

import sys
from collections.abc import Mapping, Sequence
from enum import Enum
from typing import Any

from pydantic import BaseModel
from pydantic_core import PydanticUndefined

from artisan.composites.base.composite_definition import CompositeDefinition
from artisan.errors import ArtisanError, ErrorCode, suggest
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.operations.base.operation_example import OperationExample
from artisan.registry.discovery import _ensure_discovered_catalogs
from artisan.registry.models import (
    DefinitionKind,
    OperationMetadata,
    OperationSummary,
)

type RegisteredDefinition = type[OperationDefinition] | type[CompositeDefinition]

_EXAMPLE_OPERATION_NAMES = frozenset(
    {
        "appendable_generator",
        "AppendableGenerator",
        "configured_generator",
        "ConfiguredGenerator",
        "csv_head",
        "CsvHead",
        "csv_pair",
        "CsvPair",
        "data_generator",
        "DataGenerator",
        "data_generator_with_metrics",
        "DataGeneratorWithMetrics",
        "data_transformer",
        "DataTransformer",
        "data_transformer_config",
        "DataTransformerConfig",
        "data_transformer_script",
        "DataTransformerScript",
        "file_generator",
        "FileGenerator",
        "metric_calculator",
        "MetricCalculator",
        "sequential_data_transformer",
        "SequentialDataTransformer",
        "sequential_slow_transformer",
        "SequentialSlowTransformer",
        "slow_transformer",
        "SlowTransformer",
        "streaming_echo",
        "StreamingEcho",
        "wait",
        "Wait",
        "wait_tool",
        "WaitTool",
    }
)

_LOAD_MODULE_HINT = (
    "If this operation lives in an unloaded module, pass --load-module <module> "
    "or load_modules=[<module>] (or call artisan.registry.discover([<module>]))."
)
_LOAD_MODULE_EXAMPLES_HINT = (
    "If this operation lives in an unloaded module, pass --load-module <module> "
    "or load_modules=[<module>] (e.g. --load-module artisan.operations.examples "
    "for built-in examples)."
)


def list_operations(
    kind: DefinitionKind | None = None,
    query: str | None = None,
    tag: str | None = None,
    *,
    include_internal: bool = False,
    load_modules: Sequence[str] | None = None,
) -> list[OperationSummary]:
    """Return summaries of registered operations and composites, sorted by name.

    Automatically expands declared operation catalogs (``__artisan_operations__``)
    for already-bootstrapped applications and any supplied ``load_modules``.
    Filters AND together: a definition must match every provided filter.

    Args:
        kind: When set, restrict to creator, curator, or composite definitions.
        query: When set, restrict to definitions whose name or description
            contains the (case-insensitive) substring.
        tag: When set, restrict to definitions declaring this exact tag in
            their ``tags``.
        include_internal: When False (default), omit definitions marked
            ``internal = True``.
        load_modules: Optional dotted module paths to import and expand for
            this discovery query without adding them to
            ``bootstrapped_applications()``.

    Returns:
        Sorted list of ``OperationSummary``.

    Raises:
        ApplicationRegistrationError: If ``load_modules`` is malformed or an
            explicitly requested root module fails to load.
    """
    _ensure_discovered_catalogs(load_modules)
    definitions: list[RegisteredDefinition] = [
        *OperationDefinition.get_all().values(),
        *CompositeDefinition.get_all().values(),
    ]
    if not include_internal:
        definitions = [cls for cls in definitions if not cls.internal]
    summaries = [cls.to_summary() for cls in definitions]
    if kind is not None:
        summaries = [s for s in summaries if s.kind == kind]
    if query is not None:
        needle = query.lower()
        summaries = [
            s
            for s in summaries
            if needle in s.name.lower() or needle in s.description.lower()
        ]
    if tag is not None:
        summaries = [s for s in summaries if tag in s.tags]
    summaries.sort(key=lambda s: s.name)
    return summaries


def describe(
    name: str,
    *,
    params: BaseModel | Mapping[str, object] | None = None,
    load_modules: Sequence[str] | None = None,
) -> OperationMetadata:
    """Return full metadata for one registered operation or composite.

    Automatically expands declared operation catalogs for already-bootstrapped
    applications and any supplied ``load_modules``.

    Args:
        name: The operation or composite's registry name, or its unique Python
            class name (e.g. ``"DataGenerator"``).
        params: Optional parameters used to compile a composite's internal
            structure. Rejected for non-composite operations.
        load_modules: Optional dotted module paths to import and expand for
            this discovery query without adding them to
            ``bootstrapped_applications()``.

    Returns:
        ``OperationMetadata`` with inputs, outputs, params_schema, examples,
        class metadata, and (for composites) compiled ``composition``.

    Raises:
        ApplicationRegistrationError: If ``load_modules`` is malformed or an
            explicitly requested root module fails to load.
        ArtisanError: With ``code=UNKNOWN_OPERATION`` and ``suggestions``
            populated from the combined registry name set when ``name`` is not
            registered (or matches multiple classes), or
            ``code=PARAM_TYPE_MISMATCH`` when ``params`` is supplied for a
            non-composite operation.
    """
    _ensure_discovered_catalogs(load_modules)
    cls = _lookup_definition(name)
    if params is not None:
        if not issubclass(cls, CompositeDefinition):
            raise ArtisanError(
                code=ErrorCode.PARAM_TYPE_MISMATCH,
                error_type="validation",
                operation_name=cls.name,
                field="params",
                message=(
                    f"Operation {cls.name!r} is a {cls._kind()}, not a composite; "
                    "params compilation applies only to composites in describe()"
                ),
            )
        metadata = cls.to_metadata(params=params)
    else:
        metadata = cls.to_metadata()
    return metadata.model_copy(update=_definition_metadata_extras(cls))


def examples(
    name: str,
    *,
    load_modules: Sequence[str] | None = None,
) -> list[OperationExample]:
    """Return declared examples for an operation or composite.

    Automatically expands declared operation catalogs for already-bootstrapped
    applications and any supplied ``load_modules``.

    Args:
        name: The operation or composite's registry name, or its unique Python
            class name.
        load_modules: Optional dotted module paths to import and expand for
            this discovery query without adding them to
            ``bootstrapped_applications()``.

    Returns:
        The definition's ``examples`` ClassVar as a new list.

    Raises:
        ApplicationRegistrationError: If ``load_modules`` is malformed or an
            explicitly requested root module fails to load.
        ArtisanError: With ``code=UNKNOWN_OPERATION`` when ``name`` is not
            registered.
    """
    _ensure_discovered_catalogs(load_modules)
    return _lookup_definition(name)._copy_examples()


def _lookup_definition(name: str) -> RegisteredDefinition:
    """Resolve a registry name or unique Python class name across definitions."""
    operations = OperationDefinition.get_all()
    cls: RegisteredDefinition | None = operations.get(name)
    if cls is not None:
        return cls
    composites = CompositeDefinition.get_all()
    cls = composites.get(name)
    if cls is not None:
        return cls

    all_defs: list[RegisteredDefinition] = [*operations.values(), *composites.values()]
    class_matches = [defn for defn in all_defs if defn.__name__ == name]
    if len(class_matches) == 1:
        return class_matches[0]
    if len(class_matches) > 1:
        matched_names = sorted(defn.name for defn in class_matches)
        raise ArtisanError(
            code=ErrorCode.UNKNOWN_OPERATION,
            error_type="validation",
            message=(
                f"Ambiguous operation class name {name!r}; "
                f"matches {', '.join(matched_names)}"
            ),
            field="name",
            suggestions=matched_names,
            hint="Pass the registered snake_case operation name instead of the class name.",
        )

    raise ArtisanError(
        code=ErrorCode.UNKNOWN_OPERATION,
        error_type="validation",
        message=f"Unknown operation: {name!r}",
        field="name",
        suggestions=_suggest_operations(name, all_defs),
        hint=_unknown_operation_hint(name),
    )


def _definition_metadata_extras(cls: RegisteredDefinition) -> dict[str, Any]:
    """Extract additive class-level metadata without instantiating required params."""
    group_by = _field_default(cls, "group_by")
    environment = _field_default(cls, "environment")
    return {
        "class_name": cls.__name__,
        "import_path": _canonical_import_path(cls),
        "group_by": (
            group_by.value
            if isinstance(group_by, Enum)
            else str(group_by)
            if group_by is not None
            else None
        ),
        "independent_input_streams": bool(cls.independent_input_streams),
        "has_command_environment": environment is not None,
    }


def _field_default(cls: RegisteredDefinition, field_name: str) -> Any:
    """Read a Pydantic field's default value from the class without instantiation."""
    field = cls.model_fields.get(field_name)
    if field is None:
        return None
    default = field.get_default(call_default_factory=True)
    return None if default is PydanticUndefined else default


def _canonical_import_path(cls: RegisteredDefinition) -> str:
    """Return a canonical ``module:Qualname`` path, preferring loaded re-exports."""
    if cls.__qualname__ == cls.__name__:
        parts = cls.__module__.split(".")
        for end in range(1, len(parts)):
            package_name = ".".join(parts[:end])
            module = sys.modules.get(package_name)
            if module is None:
                continue
            exported = getattr(module, "__all__", None)
            if exported is not None and cls.__name__ not in exported:
                continue
            if getattr(module, cls.__name__, None) is cls:
                return f"{package_name}:{cls.__name__}"
    return f"{cls.__module__}:{cls.__qualname__}"


def _suggest_operations(
    name: str, all_defs: Sequence[RegisteredDefinition]
) -> list[str]:
    """Suggest close registered operation names from registry and class names."""
    registered_names = {defn.name for defn in all_defs}
    matches = list(suggest(name, registered_names))
    if len(matches) < 3:
        by_class_name: dict[str, list[str]] = {}
        for defn in all_defs:
            by_class_name.setdefault(defn.__name__, []).append(defn.name)
        for class_match in suggest(name, set(by_class_name)):
            for reg_name in sorted(by_class_name[class_match]):
                if reg_name not in matches:
                    matches.append(reg_name)
                if len(matches) >= 3:
                    return matches
    return matches


def _unknown_operation_hint(name: str) -> str:
    """Suggest ``--load-module`` and highlight built-in examples when appropriate."""
    if (
        name in _EXAMPLE_OPERATION_NAMES
        or "artisan.operations.examples" not in sys.modules
    ):
        return _LOAD_MODULE_EXAMPLES_HINT
    return _LOAD_MODULE_HINT
