"""Introspection helpers for ``OperationDefinition.Params``.

Two related helpers:

- ``_params_class(op_cls)`` — the single resolution rule for "what is
  this op's ``Params`` class?". Returns the Pydantic ``BaseModel``
  subclass, or ``None`` for parameter-less ops. Used by registry schema
  generation and pipeline-side validation.
- ``_extract_arg_descriptions(model_cls)`` — pulls
  ``{field_name: description}`` from a Pydantic class's Google-style
  ``Attributes:`` / ``Args:`` docstring sections using only the stdlib.
"""

from __future__ import annotations

import inspect
import re

from pydantic import BaseModel

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*")
_ARG_HEADERS = frozenset({"Args:", "Arguments:", "Parameters:"})
_ATTR_HEADERS = frozenset({"Attributes:"})
_STOP_HEADERS = frozenset(
    {
        "Returns:",
        "Raises:",
        "Note:",
        "Notes:",
        "Example:",
        "Examples:",
        "Yields:",
        "References:",
    }
)


def _params_class(op_cls: type[BaseModel]) -> type[BaseModel] | None:
    """Resolve the op's ``Params`` class via the single lookup rule.

    Args:
        op_cls: The operation or composite ``BaseModel`` subclass to inspect.

    Returns:
        The ``Params`` ``BaseModel`` subclass, or ``None`` for
        parameter-less ops (no ``params`` field, ``None`` annotation, or
        annotation that isn't a ``BaseModel`` subclass).
    """
    field = op_cls.model_fields.get("params")
    if field is None:
        return None
    annotation = field.annotation
    if annotation is None:
        return None
    try:
        if not issubclass(annotation, BaseModel):
            return None
    except TypeError:
        return None
    return annotation


def _parse_entry(text: str) -> tuple[str, str] | None:
    """Parse ``name [(balanced type)]: description`` from a stripped entry line."""
    match = _IDENT_RE.match(text)
    if match is None:
        return None
    name = match.group(0)
    pos = match.end()
    while pos < len(text) and text[pos] == " ":
        pos += 1
    if pos < len(text) and text[pos] == "(":
        depth = 0
        while pos < len(text):
            if text[pos] == "(":
                depth += 1
            elif text[pos] == ")":
                depth -= 1
                if depth == 0:
                    pos += 1
                    break
            pos += 1
        else:
            return None
        while pos < len(text) and text[pos] == " ":
            pos += 1
    if pos >= len(text) or text[pos] != ":":
        return None
    return name, text[pos + 1 :].strip()


def _extract_arg_descriptions(model_cls: type[BaseModel]) -> dict[str, str]:
    """Return ``{field_name: description}`` from a model's class docstring.

    Args:
        model_cls: A Pydantic ``BaseModel`` subclass whose ``__doc__`` may
            contain Google-style ``Attributes:`` and/or ``Args:`` sections.

    Returns:
        Mapping from field name to description text. Empty when the class
        has no docstring or no recognized sections. On collision for the
        same name, the ``Attributes:`` entry wins.
    """
    docstring = model_cls.__doc__
    if not docstring:
        return {}

    args: dict[str, list[str]] = {}
    attrs: dict[str, list[str]] = {}
    target: dict[str, list[str]] | None = None
    section_indent = 0
    entry_indent: int | None = None
    current_name: str | None = None

    for raw_line in inspect.cleandoc(docstring).splitlines():
        stripped = raw_line.strip()
        if not stripped:
            if target is not None and current_name is not None:
                lines = target[current_name]
                if lines and lines[-1] != "":
                    lines.append("")
            continue
        indent = len(raw_line) - len(raw_line.lstrip())
        if target is not None and indent <= section_indent:
            target, entry_indent, current_name = None, None, None
        if stripped in _ATTR_HEADERS:
            target, section_indent, entry_indent, current_name = (
                attrs,
                indent,
                None,
                None,
            )
            continue
        if stripped in _ARG_HEADERS:
            target, section_indent, entry_indent, current_name = (
                args,
                indent,
                None,
                None,
            )
            continue
        if stripped in _STOP_HEADERS and (
            target is None or entry_indent is None or indent <= entry_indent
        ):
            target, entry_indent, current_name = None, None, None
            continue
        if target is None:
            continue
        if entry_indent is None:
            entry_indent = indent
        if indent <= entry_indent:
            parsed = _parse_entry(stripped)
            if parsed is not None:
                current_name, desc = parsed
                target[current_name] = [desc] if desc else []
            else:
                current_name = None
        elif current_name is not None:
            target[current_name].append(stripped)

    return {**_finalize_section(args), **_finalize_section(attrs)}


def _finalize_section(entries: dict[str, list[str]]) -> dict[str, str]:
    """Join collected description lines and drop empty entries."""
    result: dict[str, str] = {}
    for name, lines in entries.items():
        text = "\n".join(lines).strip()
        if text:
            result[name] = text
    return result


def validate_params_documented(
    cls: type[BaseModel], *, label: str = "Operation"
) -> None:
    """No-op hook retained for subclass initialization callers.

    Undocumented ``Params`` fields are allowed and simply leave ``description``
    absent from generated schema metadata.
    """
    _ = (cls, label)
