"""Resolve explicitly declared operation classes and capture their code identity."""

from __future__ import annotations

import importlib
from typing import TYPE_CHECKING, Any

from artisan.operations.base.operation_definition import OperationDefinition

if TYPE_CHECKING:
    from artisan.composites.base.composite_definition import CompositeDefinition


def resolve_operation(target: str) -> type[OperationDefinition]:
    """Import a module:qualname and require an OperationDefinition subclass."""
    value = _resolve_target(target)
    if not isinstance(value, type) or not issubclass(value, OperationDefinition):
        msg = "Operation target must be an OperationDefinition subclass"
        raise TypeError(msg)
    return value


def resolve_definition(
    target: str,
) -> type[OperationDefinition] | type[CompositeDefinition]:
    """Resolve a caller-supplied operation or composite, never a persisted name."""
    from artisan.composites.base.composite_definition import CompositeDefinition

    value = _resolve_target(target)
    if not isinstance(value, type) or not issubclass(
        value, (OperationDefinition, CompositeDefinition)
    ):
        msg = "Definition target must be an operation or composite subclass"
        raise TypeError(msg)
    return value


def _resolve_target(target: str) -> object:
    module_name, separator, qualname = target.partition(":")
    if not separator or not module_name or not qualname:
        msg = "Operation target must be module:qualname"
        raise ValueError(msg)
    value: Any = importlib.import_module(module_name)
    for component in qualname.split("."):
        value = getattr(value, component)
    return value
