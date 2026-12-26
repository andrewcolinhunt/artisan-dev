"""Refuse credentials in step settings, which a store keeps permanently."""

from __future__ import annotations

import json
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from typing import Any

from artisan.execution.recording.commands import CommandRecorder
from artisan.schemas.composites.plan import (
    CalledOperationContract,
    ExecutionContract,
    ExecutionRecipe,
)
from artisan.utils.configuration_secrets import guessed_credential, safe_text

_ADVICE = (
    "Settings are stored permanently, so a credential must not be part of them. "
    "With a plain LocalRunner(), set the credential as an environment variable and "
    "read it in the operation's Python code. Prepared and remote workers do not "
    "receive your environment variables. If the value is not a credential, unset the "
    "matching environment variable, rename the parameter, or remove those parts of "
    "the URL."
)


_SCHEMA_VALUES = {
    "const": "Allowed value of parameter",
    "default": "Default parameter",
    "description": "Description of parameter",
    "enum": "Allowed value of parameter",
    "examples": "Example of parameter",
}
_SCHEMA_NAMES = ("$defs", "patternProperties", "properties")


@dataclass(frozen=True)
class StepSettings:
    """JSON settings, with the words that locate them in an error.

    ``path`` names a single value. It is empty for an object of named settings.
    """

    kind: str
    owner: str
    values: Any
    path: str = ""


def parameter_settings(operation: str, params_json: str) -> StepSettings:
    """Describe the parameters of one submitted operation."""
    return StepSettings("Parameter", f"`{operation}`", json.loads(params_json))


def recipe_settings(recipe: ExecutionRecipe) -> Iterator[StepSettings]:
    """Yield the author's settings in a recipe, without Artisan's own field names."""
    yield parameter_settings(recipe.definition.name, recipe.params_json)
    yield from _tool_settings(f"`{recipe.definition.name}`", recipe.execution)
    for call in recipe.calls:
        yield from recipe_settings(call.recipe)
    for called in recipe.called_operations:
        yield from _called_operation_settings(called)


def refuse_credentials(
    settings: Iterable[StepSettings], recorder: CommandRecorder
) -> None:
    """Refuse settings that redaction would change.

    Raises:
        ValueError: If a setting contains a credential. The message names every
            affected setting and its cause, never the value.
    """
    problems = dict.fromkeys(
        f"{problem}." for group in settings for problem in _problems(group, recorder)
    )
    if problems:
        msg = " ".join((*problems, _ADVICE))
        raise ValueError(msg)


def _tool_settings(owner: str, execution: ExecutionContract) -> Iterator[StepSettings]:
    if execution.tool is not None:
        yield StepSettings("Tool field", owner, execution.tool.model_dump(mode="json"))


def _called_operation_settings(
    called: CalledOperationContract,
) -> Iterator[StepSettings]:
    owner = f"configured call `{called.key}`"
    yield StepSettings("Parameter", owner, json.loads(called.fixed_params_json))
    yield StepSettings("Default parameter", owner, json.loads(called.defaults_json))
    yield from _schema_settings(
        owner, "Params", json.loads(called.parameter_schema_json)
    )
    yield from _tool_settings(owner, called.execution)
    if called.composite_recipe is not None:
        yield from recipe_settings(called.composite_recipe)


def _schema_settings(owner: str, name: str, schema: Any) -> Iterator[StepSettings]:
    """Yield the values an author wrote in a schema, but not its keywords or names.

    ``name`` is the parameter that holds a value, or the class of a shared type.
    """
    if isinstance(schema, list):
        for item in schema:
            yield from _schema_settings(owner, name, item)
    elif isinstance(schema, dict):
        for keyword, content in schema.items():
            if keyword in _SCHEMA_VALUES:
                yield StepSettings(_SCHEMA_VALUES[keyword], owner, content, name)
            elif keyword in _SCHEMA_NAMES and isinstance(content, dict):
                for child_name, child in content.items():
                    yield from _schema_settings(owner, child_name, child)
            else:
                yield from _schema_settings(owner, name, content)


def _problems(group: StepSettings, recorder: CommandRecorder) -> Iterator[str]:
    """Describe each value or mapping key that redaction would change."""

    def visit(value: Any, path: str, names: tuple[str, ...]) -> Iterator[str]:
        subject = f"{group.kind} `{safe_text(path)}` of {group.owner}"
        if isinstance(value, dict):
            for key, item in value.items():
                if recorder.sanitize(key) != key:
                    place = (
                        f"{subject} has a key"
                        if path
                        else f"{group.owner} has a {group.kind.lower()} name"
                    )
                    yield f"{place} that {_cause(key, (), recorder)}"
                else:
                    yield from visit(
                        item, f"{path}.{key}" if path else key, (*names, key)
                    )
        elif isinstance(value, list):
            for index, item in enumerate(value):
                yield from visit(item, f"{path}[{index}]", names)
        elif recorder.sanitize_data(value) != value:
            yield f"{subject} {_cause(value, names, recorder)}"

    return visit(group.values, recorder.sanitize(group.path), (group.path,))


def _cause(value: Any, names: tuple[str, ...], recorder: CommandRecorder) -> str:
    """Explain why a value counts as sensitive without repeating it."""
    variables = recorder.environment_names(value)
    if variables:
        noun = "variable" if len(variables) == 1 else "variables"
        listed = ", ".join(f"`{name}`" for name in variables)
        return f"contains the value of environment {noun} {listed}"
    if any(guessed_credential(name, value) for name in names):
        return "has a name that looks like a credential"
    if isinstance(value, str) and "://" in value:
        return "contains a URL with a username, password, query or fragment"
    return "contains a value that this or another setting marks as secret"
