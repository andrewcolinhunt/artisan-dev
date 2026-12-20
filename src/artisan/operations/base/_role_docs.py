"""Shared role-doc generation, enum validation, and registry lookup.

Used by both OperationDefinition and CompositeDefinition to avoid
duplicating the same regex, docstring builder, and validation logic.
"""

from __future__ import annotations

import re
from typing import Any

from artisan.operations.base.operation_example import OperationExample
from artisan.schemas.specs.input_spec import InputSpec
from artisan.schemas.specs.output_spec import OutputSpec

_ROLE_SECTION_RE = re.compile(
    r"\n?\s*(Input Roles|Output Roles):.*?(?=\n\s*\S|\n\s*\n|\Z)",
    re.DOTALL,
)


def build_role_docs(cls: type) -> str:
    """Generate Input/Output Roles docstring sections from class specs."""
    sections: list[str] = []

    inputs = cls.inputs  # type: ignore[attr-defined]
    outputs = cls.outputs  # type: ignore[attr-defined]

    if inputs:
        lines = ["    Input Roles:"]
        for role, spec in inputs.items():
            type_label = spec.artifact_type if spec.artifact_type else "any"
            desc = f" -- {spec.description}" if spec.description else ""
            lines.append(f"        {role} ({type_label}){desc}")
        sections.append("\n".join(lines))

    if outputs:
        lines = ["    Output Roles:"]
        for role, spec in outputs.items():
            type_label = spec.artifact_type if spec.artifact_type else "any"
            desc = f" -- {spec.description}" if spec.description else ""
            lines.append(f"        {role} ({type_label}){desc}")
        sections.append("\n".join(lines))

    return "\n\n".join(sections)


def append_role_docs(cls: type) -> None:
    """Replace role sections in the class docstring with freshly generated ones."""
    doc = cls.__doc__ or ""
    doc = _ROLE_SECTION_RE.sub("", doc).rstrip()

    role_docs = build_role_docs(cls)
    if role_docs:
        cls.__doc__ = f"{doc}\n\n{role_docs}\n"
    else:
        cls.__doc__ = doc


def validate_role_enums(cls: type) -> None:
    """Validate that OutputRole/InputRole enums match outputs/inputs dicts."""
    inputs = cls.inputs  # type: ignore[attr-defined]
    outputs = cls.outputs  # type: ignore[attr-defined]

    if outputs:
        out_enum = getattr(cls, "OutputRole", None)
        if out_enum is None:
            msg = (
                f"{cls.__name__} must define OutputRole(StrEnum) matching outputs keys"
            )
            raise TypeError(msg)
        if set(out_enum) != set(outputs):
            msg = (
                f"{cls.__name__}.OutputRole values {set(out_enum)} "
                f"don't match outputs keys {set(outputs)}"
            )
            raise TypeError(msg)

    if inputs:
        in_enum = getattr(cls, "InputRole", None)
        if in_enum is None:
            msg = f"{cls.__name__} must define InputRole(StrEnum) matching inputs keys"
            raise TypeError(msg)
        if set(in_enum) != set(inputs):
            msg = (
                f"{cls.__name__}.InputRole values {set(in_enum)} "
                f"don't match inputs keys {set(inputs)}"
            )
            raise TypeError(msg)


def get_registered(
    name: str,
    registry: dict[str, Any],
    label: str,
) -> Any:
    """Look up a definition class by name from a registry dict.

    Args:
        name: Definition name to look up.
        registry: The registry dict mapping names to classes.
        label: Human-readable label for error messages (e.g. "operation").

    Returns:
        The registered class.

    Raises:
        KeyError: If name is not registered.
    """
    if name not in registry:
        msg = f"Unknown {label}: {name!r}. Registered: {list(registry.keys())}"
        raise KeyError(msg)
    return registry[name]


def validate_registry_metadata(cls: type) -> None:
    """Validate metadata consumed by registry serialization and discovery."""
    for field_name in ("name", "version"):
        value = getattr(cls, field_name)
        if not isinstance(value, str) or not value.strip():
            msg = f"{cls.__name__}.{field_name} must be a non-empty string (got {value!r})"
            raise TypeError(msg)
    description: object = cls.description  # type: ignore[attr-defined]
    if not isinstance(description, str):
        msg = f"{cls.__name__}.description must be a string (got {description!r})"
        raise TypeError(msg)
    internal: object = cls.internal  # type: ignore[attr-defined]
    if not isinstance(internal, bool):
        msg = f"{cls.__name__}.internal must be a bool (got {internal!r})"
        raise TypeError(msg)
    tags: object = cls.tags  # type: ignore[attr-defined]
    if not isinstance(tags, list) or not all(
        isinstance(tag, str) and bool(tag.strip()) for tag in tags
    ):
        msg = f"{cls.__name__}.tags must be a list of non-empty strings (got {tags!r})"
        raise TypeError(msg)
    examples: object = cls.examples  # type: ignore[attr-defined]
    if not isinstance(examples, list) or not all(
        isinstance(example, OperationExample) for example in examples
    ):
        msg = (
            f"{cls.__name__}.examples must be a list of OperationExample instances "
            f"(got {examples!r})"
        )
        raise TypeError(msg)
    validate_spec_mapping(cls, "inputs", cls.inputs, InputSpec)  # type: ignore[attr-defined]
    validate_spec_mapping(cls, "outputs", cls.outputs, OutputSpec)  # type: ignore[attr-defined]


def validate_spec_mapping(
    cls: type,
    field_name: str,
    value: Any,
    spec_type: type[InputSpec] | type[OutputSpec],
) -> None:
    """Validate a role-to-spec mapping used by registry payloads."""
    if not isinstance(value, dict) or not all(
        isinstance(role, str) and isinstance(spec, spec_type)
        for role, spec in value.items()
    ):
        msg = (
            f"{cls.__name__}.{field_name} must be a dict mapping strings to "
            f"{spec_type.__name__} instances (got {value!r})"
        )
        raise TypeError(msg)
