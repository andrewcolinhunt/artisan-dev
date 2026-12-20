"""JSON Schema generation for an operation's ``Params`` class.

Pydantic's ``model_json_schema()`` is the structural source of truth;
``_extract_arg_descriptions`` from ``operations.base._param_docs`` provides
the docstring-derived description merge. ``Field(description=...)``
descriptions are written by Pydantic and take precedence — the docstring
extractor only fills gaps.

The "what are this op's params?" lookup is centralized in
``_params_class``. Parameter-less ops receive the empty ``Params`` shape;
there is no flat-form branch in any consumer.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from artisan.operations.base._param_docs import (
    _extract_arg_descriptions,
    _params_class,
)
from artisan.registry.models import InputSpecMetadata, OutputSpecMetadata

if TYPE_CHECKING:
    from artisan.composites.base.composite_definition import CompositeDefinition
    from artisan.operations.base.operation_definition import OperationDefinition
    from artisan.schemas.specs.input_spec import InputSpec
    from artisan.schemas.specs.output_spec import OutputSpec


def params_schema_for(
    op_cls: type[OperationDefinition] | type[CompositeDefinition],
) -> dict[str, Any]:
    """JSON Schema for an op or composite's ``Params``, with docstrings merged.

    Args:
        op_cls: The ``OperationDefinition`` or ``CompositeDefinition`` subclass
            to inspect.

    Returns:
        JSON Schema dict. For parameter-less definitions (no ``params`` field
        declared, or annotation is not a ``BaseModel``), returns the empty
        closed empty-object shape: ``{"type": "object", "title": "Params",
        "properties": {}, "additionalProperties": false}``.
    """
    params_cls = _params_class(op_cls)
    if params_cls is None:
        return {
            "type": "object",
            "title": "Params",
            "properties": {},
            "additionalProperties": False,
        }
    base = params_cls.model_json_schema()
    descriptions = _extract_arg_descriptions(params_cls)
    for prop_name, schema in base.get("properties", {}).items():
        if "description" not in schema and prop_name in descriptions:
            schema["description"] = descriptions[prop_name]
    return base


def input_spec_metadata(spec: InputSpec) -> InputSpecMetadata:
    """Convert a declared ``InputSpec`` to its v1 registry metadata shape."""
    return InputSpecMetadata(
        artifact_type=spec.artifact_type,
        required=spec.required,
        description=spec.description,
        materialize=spec.materialize,
        hydrate=spec.hydrate,
        with_associated=list(spec.with_associated),
        resolve_references=spec.resolve_references,
        has_default=spec.default is not None,
    )


def output_spec_metadata(spec: OutputSpec) -> OutputSpecMetadata:
    """Convert a declared ``OutputSpec`` to its v1 registry metadata shape."""
    return OutputSpecMetadata(
        artifact_type=spec.artifact_type,
        required=spec.required,
        description=spec.description,
        derives_from=(
            {kind: list(roles) for kind, roles in spec.derives_from.items()}
            if spec.derives_from is not None
            else None
        ),
        optional_parent_roles=list(spec.optional_parent_roles),
    )
