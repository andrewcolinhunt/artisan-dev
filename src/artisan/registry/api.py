"""Public registry surface: ``list_operations``, ``describe``, ``examples``.

These three calls back the MCP server's
``artisan_list_operations`` / ``artisan_describe_operation`` /
``artisan_examples`` tools. The registry self-populates as a side effect
of importing op modules; callers may invoke
``artisan.registry.discover()`` for explicit module loading and attribution.
"""

from __future__ import annotations

from collections.abc import Mapping

from pydantic import BaseModel

from artisan.composites.base.composite_definition import CompositeDefinition
from artisan.errors import ArtisanError, ErrorCode, suggest
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.operations.base.operation_example import OperationExample
from artisan.registry.models import (
    DefinitionKind,
    OperationMetadata,
    OperationSummary,
)

type RegisteredDefinition = type[OperationDefinition] | type[CompositeDefinition]


def list_operations(
    kind: DefinitionKind | None = None,
    query: str | None = None,
    tag: str | None = None,
    *,
    include_internal: bool = False,
) -> list[OperationSummary]:
    """Return summaries of registered operations and composites, sorted by name.

    Filters AND together: a definition must match every provided filter.

    Args:
        kind: When set, restrict to creator, curator, or composite definitions.
        query: When set, restrict to definitions whose name or description
            contains the (case-insensitive) substring.
        tag: When set, restrict to definitions declaring this exact tag in
            their ``tags``.
        include_internal: When False (default), omit definitions marked
            ``internal = True``.

    Returns:
        Sorted list of ``OperationSummary``.
    """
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
) -> OperationMetadata:
    """Return full metadata for one registered operation or composite.

    Args:
        name: The operation or composite's registry name.
        params: Optional parameters used to compile a composite's internal
            structure. Rejected for non-composite operations.

    Returns:
        ``OperationMetadata`` with inputs, outputs, params_schema, examples,
        and (for composites) compiled ``composition``.

    Raises:
        ArtisanError: With ``code=UNKNOWN_OPERATION`` and ``suggestions``
            populated from the combined registry name set when ``name`` is not
            registered, or ``code=PARAM_TYPE_MISMATCH`` when ``params`` is
            supplied for a non-composite operation.
    """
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
                hint="Use describe_retention() or --retention with --params to validate parameters for non-composite operations.",
                recovery_hint="CHECK_INPUT",
            )
        return cls.to_metadata(params=params)
    return cls.to_metadata()


def examples(name: str) -> list[OperationExample]:
    """Return declared examples for an operation or composite.

    Args:
        name: The operation or composite's registry name.

    Returns:
        The definition's ``examples`` ClassVar as a new list.

    Raises:
        ArtisanError: With ``code=UNKNOWN_OPERATION`` when ``name`` is not
            registered.
    """
    return _lookup_definition(name)._copy_examples()


def _lookup_definition(name: str) -> RegisteredDefinition:
    """Resolve a registry name across operations and composites."""
    operations = OperationDefinition.get_all()
    cls: RegisteredDefinition | None = operations.get(name)
    if cls is not None:
        return cls
    composites = CompositeDefinition.get_all()
    cls = composites.get(name)
    if cls is not None:
        return cls
    registered = set(operations) | set(composites)
    raise ArtisanError(
        code=ErrorCode.UNKNOWN_OPERATION,
        error_type="validation",
        message=f"Unknown operation: {name!r}",
        field="name",
        suggestions=suggest(name, registered),
        recovery_hint="CHECK_INPUT",
    )
