"""Submissions refuse credentials in stored settings and name the cause."""

from __future__ import annotations

import json
import os
from collections.abc import Callable
from enum import StrEnum
from typing import Any, ClassVar, Literal

import pytest
from pydantic import BaseModel, Field, RootModel, SecretStr

from artisan.composites import CompositeContext, CompositeDefinition
from artisan.execution import CalledOperation
from artisan.operations.examples import (
    ConfiguredGenerator,
    DataGenerator,
    DataTransformer,
    WaitTool,
)
from artisan.orchestration.engine.pipeline_submission import freeze_submission
from artisan.schemas import OutputSpec

_TOKEN = "synthetic-private-token-0001"


class _Settings(DataGenerator):
    name = "stored_settings"

    class Params(DataGenerator.Params):
        endpoint: dict[str, Any] = Field(default={}, description="Endpoint.")
        prompt: str = Field(default="", description="Ordinary text.")
        max_tokens: int = Field(default=8, description="Token limit.")
        tokenizer: str = Field(default="", description="Model name.")
        secretion_signal: str = Field(default="", description="Protein sequence.")
        pad_token: str = Field(default="", description="Padding text.")

    params: Params = Params()


class _Parent(CompositeDefinition):
    name = "stored_settings_parent"
    inputs: ClassVar = {}
    outputs: ClassVar = {"datasets": OutputSpec(artifact_type="csv")}

    class OutputRole(StrEnum):
        datasets = "datasets"

    def compose(self, ctx: CompositeContext) -> None:
        call = ctx.call(
            _Settings,
            name="child",
            params={"prompt": os.environ["MODAL_TOKEN_SECRET"]},
            inputs={},
        )
        ctx.output("datasets", call.output("datasets"))


def _refusal(submit: Callable[[], object]) -> str:
    with pytest.raises(ValueError, match="stored permanently") as error:
        submit()
    assert _TOKEN not in str(error.value)
    return str(error.value)


@pytest.fixture
def _environment_token(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MODAL_TOKEN_SECRET", _TOKEN)


@pytest.mark.usefixtures("_environment_token")
@pytest.mark.parametrize(
    ("params", "place"),
    [
        ({"prompt": f"use {_TOKEN} here"}, "Parameter `prompt` of `stored_settings`"),
        (
            {"endpoint": {"options": [{"key": _TOKEN}]}},
            "Parameter `endpoint.options[0].key` of `stored_settings`",
        ),
        (
            {"endpoint": {"options": {_TOKEN: 1}}},
            "Parameter `endpoint.options` of `stored_settings` has a key that",
        ),
    ],
)
def test_environment_credential_in_a_parameter_is_refused(params, place) -> None:
    message = _refusal(lambda: freeze_submission(_Settings, params=params))
    assert message.startswith(place)
    assert "contains the value of environment variable `MODAL_TOKEN_SECRET`" in message


@pytest.mark.usefixtures("_environment_token")
def test_every_affected_parameter_is_named_once() -> None:
    message = _refusal(
        lambda: freeze_submission(
            _Settings, params={"prompt": _TOKEN, "endpoint": {"a": _TOKEN, "b": 1}}
        )
    )
    assert message.count("`prompt`") == message.count("`endpoint.a`") == 1
    assert "endpoint.b" not in message


@pytest.mark.usefixtures("_environment_token")
def test_environment_credential_in_a_tool_field_is_refused() -> None:
    request = freeze_submission(WaitTool, tool={"subcommand": _TOKEN})
    assert _refusal(request.compile).startswith(
        "Tool field `subcommand` of `wait_tool` contains the value of environment "
        "variable `MODAL_TOKEN_SECRET`."
    )


@pytest.mark.usefixtures("_environment_token")
def test_environment_credential_in_a_composite_child_is_refused() -> None:
    assert _refusal(freeze_submission(_Parent).compile).startswith(
        "Parameter `prompt` of `stored_settings` contains the value"
    )


@pytest.mark.usefixtures("_environment_token")
def test_environment_credential_in_a_configured_call_is_refused() -> None:
    class Defaults(DataGenerator):
        name = "stored_settings_defaults"

        class Params(DataGenerator.Params):
            prompt: str = Field(default=_TOKEN, description="Ordinary text.")

        params: Params = Params()

    def compile_with(selected: CalledOperation) -> str:
        request = freeze_submission(
            ConfiguredGenerator, called_operations={"generator": selected}
        )
        return _refusal(request.compile)

    place = "parameter `prompt` of configured call `generator` contains the value"
    assert place.capitalize() in compile_with(
        CalledOperation(_Settings, {"prompt": _TOKEN})
    )
    default = f"Default {place}"
    assert default in compile_with(CalledOperation(Defaults))
    # The recipe stores the parameter schema, which repeats overridden defaults.
    assert default in compile_with(CalledOperation(Defaults, {"prompt": "public"}))
    assert "Parameter `prompt` of `stored_settings` contains the value" in compile_with(
        CalledOperation(_Parent)
    )


class _Label(RootModel[str]):
    """Label type."""

    root: str = _TOKEN


class _Item(BaseModel):
    mode: Literal["a", "synthetic-private-token-0001"] = "a"
    only: Literal["synthetic-private-token-0001"]
    shown: str = Field(examples=["a", {"nested": _TOKEN}])


class _SchemaValues(DataGenerator):
    name = "stored_settings_schema"

    class Params(DataGenerator.Params):
        label: _Label = Field(default=_Label("public"), description="Label.")
        items: list[_Item] = Field(default=[], description="Items.")

    params: Params = Params()


@pytest.mark.usefixtures("_environment_token")
def test_environment_credential_in_a_configured_call_schema_is_refused() -> None:
    request = freeze_submission(
        ConfiguredGenerator,
        called_operations={"generator": CalledOperation(_SchemaValues)},
    )
    message = _refusal(request.compile)
    cause = (
        "of configured call `generator` contains the value of environment variable "
        "`MODAL_TOKEN_SECRET`."
    )
    for place in (
        "Default parameter `_Label`",
        "Allowed value of parameter `mode[1]`",
        "Allowed value of parameter `only`",
        "Example of parameter `shown[1].nested`",
    ):
        assert message.count(f"{place} {cause}") == 1
    assert message.count(cause) == 4


class _Secrets(DataGenerator):
    name = "stored_settings_secrets"

    class Params(DataGenerator.Params):
        key: SecretStr = Field(default=SecretStr(""), description="Declared secret.")
        api_token: str = Field(default="", description="Named secret.")

    params: Params = Params()


class _SecretParent(CompositeDefinition):
    name = "stored_settings_secret_parent"
    inputs: ClassVar = {}
    outputs: ClassVar = {"datasets": OutputSpec(artifact_type="csv")}

    class OutputRole(StrEnum):
        datasets = "datasets"

    def compose(self, ctx: CompositeContext) -> None:
        call = ctx.call(_Secrets, name="child", params={"api_token": _TOKEN}, inputs={})
        ctx.output("datasets", call.output("datasets"))


@pytest.mark.parametrize(
    ("selected", "problem"),
    [
        (
            CalledOperation(_Secrets, {"key": "kS1!"}),
            "Parameter `key` of configured call `generator` contains a value that this "
            "or another setting marks as secret.",
        ),
        (
            CalledOperation(_Secrets, {"key": SecretStr("kS1!")}),
            "Parameter `key` of configured call `generator` contains a value that this "
            "or another setting marks as secret.",
        ),
        (
            CalledOperation(_Secrets, {"api_token": _TOKEN}),
            "Parameter `api_token` of configured call `generator` has a name that looks "
            "like a credential.",
        ),
        (
            CalledOperation(_SecretParent),
            "Parameter `api_token` of `stored_settings_secrets` has a name that looks "
            "like a credential.",
        ),
    ],
)
def test_declared_and_named_secrets_in_a_configured_call_are_refused(
    selected: CalledOperation, problem: str
) -> None:
    request = freeze_submission(
        ConfiguredGenerator, called_operations={"generator": selected}
    )
    message = _refusal(request.compile)
    assert message.startswith(problem)
    assert "kS1!" not in message


def test_configured_call_without_secrets_is_accepted() -> None:
    params = {"key": "", "api_token": "short"}
    request = freeze_submission(
        ConfiguredGenerator,
        called_operations={"generator": CalledOperation(_Secrets, params)},
    )
    (called,) = request.compile().recipe.called_operations
    assert json.loads(called.fixed_params_json) == params


@pytest.mark.parametrize(
    "keyword", ["description", "examples", "properties", "required"]
)
def test_schema_keywords_and_prose_are_not_mistaken_for_a_credential(
    monkeypatch: pytest.MonkeyPatch, keyword: str
) -> None:
    class Required(DataGenerator):
        name = "stored_settings_required"

        class Params(DataGenerator.Params):
            label: str = Field(
                description="A required description with examples and properties.",
                examples=["a"],
            )

        params: Params

    monkeypatch.setenv("SMTP_AUTH", keyword)
    request = freeze_submission(
        ConfiguredGenerator, called_operations={"generator": CalledOperation(Required)}
    )
    (called,) = request.compile().recipe.called_operations
    assert f'"{keyword}":' in called.parameter_schema_json


@pytest.mark.parametrize(
    ("params", "expected"),
    [
        (
            {"pad_token": "<|endoftext|>"},
            "Parameter `pad_token` of `stored_settings` has a name that looks like a "
            "credential.",
        ),
        (
            {"prompt": "https://user:password@example.invalid/data"},
            "Parameter `prompt` of `stored_settings` contains a URL with a username, "
            "password, query or fragment.",
        ),
        (
            {"pad_token": "<|endoftext|>", "prompt": "end with <|endoftext|>"},
            "Parameter `prompt` of `stored_settings` contains a value that this or "
            "another setting marks as secret.",
        ),
    ],
)
def test_other_causes_are_explained_without_an_environment_variable(
    params, expected
) -> None:
    message = _refusal(lambda: freeze_submission(_Settings, params=params))
    assert expected in message
    assert "endoftext" not in message
    assert "user:password" not in message


def test_ordinary_parameters_with_credential_words_are_accepted() -> None:
    params = {
        "max_tokens": 8,
        "tokenizer": "example-lab/protein_language_model_650M",
        "secretion_signal": "MKWVTFISLLFLFSSAYS",
    }
    plan = freeze_submission(_Settings, params=params).compile()
    assert plan.recipe.params_json.count("example-lab") == 1


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("TOKENIZERS_PARALLELISM", "false"),
        ("CLAUDE_CODE_SDK_HAS_HOST_AUTH_REFRESH", "1"),
        ("SMTP_AUTH", "required"),
        ("MAX_TOKENS", "8"),
    ],
)
def test_ordinary_variables_do_not_change_a_recipe(
    monkeypatch: pytest.MonkeyPatch, name: str, value: str
) -> None:
    def digests() -> list[str]:
        return [
            freeze_submission(definition, **arguments).compile().recipe.digest
            for definition, arguments in (
                (DataGenerator, {"params": {"count": 8, "seed": 1}}),
                (DataTransformer, {}),
                (WaitTool, {}),
                (
                    ConfiguredGenerator,
                    {
                        "called_operations": {
                            "generator": CalledOperation(DataGenerator)
                        }
                    },
                ),
            )
        ]

    monkeypatch.delenv(name, raising=False)
    expected = digests()
    monkeypatch.setenv(name, value)
    assert digests() == expected
