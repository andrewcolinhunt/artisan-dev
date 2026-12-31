"""Durable configuration copies use the scoped command redaction policy."""

from __future__ import annotations

from pathlib import Path

import pytest
from fixtures.commands import IdentityCommandEnvironment
from pydantic import BaseModel, Field, SecretBytes, SecretStr, field_validator

from artisan.execution.recording.commands import CommandRecorder
from artisan.execution.recording.durable import (
    configuration_recorder,
    sanitize_metadata,
)
from artisan.operations.examples.data_generator import DataGenerator
from artisan.utils.external_tools import redact_values


class NestedValues(BaseModel):
    value: SecretStr
    raw_bytes: SecretBytes
    label: str = "visible"


class DurableSecretGenerator(DataGenerator):
    name = "durable_secret_generator"

    class Params(DataGenerator.Params):
        nested: NestedValues = Field(description="Nested typed credential input.")
        token: int = Field(default=47, description="Ordinary number.")
        password: bool = Field(default=True, description="Ordinary flag.")
        token_path: Path = Field(
            default=Path("/private/default"), description="Credential path."
        )
        label: str = Field(default="public label", description="Ordinary public value.")

    params: Params


def test_schema_learning_preserves_public_fields_and_skips_user_code():
    calls = []

    class Values(BaseModel):
        nested: NestedValues
        generated: str = Field(
            default_factory=lambda: calls.append("factory") or "value"
        )

        @field_validator("nested")
        @classmethod
        def validate_nested(cls, value):
            calls.append("validator")
            return value

    supplied = {
        "nested": {
            "value": "nested-raw-secret",
            "raw_bytes": b"byte-secret",
            "label": "visible",
        }
    }
    recorder = CommandRecorder()
    recorder.add_schema_data(Values, supplied)
    clean = recorder.sanitize_json(supplied)
    assert clean == {
        "nested": {
            "value": "<redacted>",
            "raw_bytes": "<redacted>",
            "label": "visible",
        }
    }
    assert calls == []
    assert supplied["nested"]["value"] == "nested-raw-secret"


def test_configuration_classifies_defaults_and_environment_aliases():
    params = {
        "nested": {
            "value": "nested-raw-secret",
            "raw_bytes": b"byte-secret",
            "label": "visible",
        }
    }
    environment = IdentityCommandEnvironment(
        env={"PUBLIC": "/public", "ALIAS": "/private/default", "HIDDEN": "opaque-env"},
        public_env=("PUBLIC", "ALIAS"),
    )
    recorder = configuration_recorder(DurableSecretGenerator, params=params)
    recorder.prepare(environment, ["tool"], ())
    assert recorder.sanitize_json(environment.env) == {
        "PUBLIC": "/public",
        "ALIAS": "<redacted>",
        "HIDDEN": "<redacted>",
    }
    assert recorder.sanitize_json({"value": 47, "flag": True}) == {
        "value": 47,
        "flag": True,
    }


@pytest.mark.parametrize("value", ["red", "<", "acted", "<redacted>", "<redacted>tail"])
def test_repeated_redaction_preserves_markers_and_remaining_raw_values(value):
    once = redact_values(f"prefix {value} suffix", (value,))
    assert once == "prefix <redacted> suffix"
    assert redact_values(once, (value,)) == once
    recorder = CommandRecorder()
    recorder.add_sensitive_data(value)
    metadata = sanitize_metadata(recorder, {"alias": value, "timings": {"total": 1}})
    assert sanitize_metadata(recorder, metadata) == metadata


def test_marker_composition_is_bounded_and_idempotent():
    values = ("b", "a<redacted>")
    assert redact_values("ab", values) == "<redacted>"
    assert redact_values("a" * 100_000 + "b", values) == "<redacted>"
    assert redact_values("<redacted>", values) == "<redacted>"


def test_error_envelope_preserves_machine_fields_under_secret_collisions():
    from artisan.errors import ArtisanErrorEnvelope
    from artisan.execution.recording.durable import sanitize_error_envelope

    recorder = CommandRecorder()
    recorder.add_sensitive_data(["io", "message"])
    original = {
        "error_type": "io",
        "code": "io",
        "message": "message",
        "cause": {"type": "RuntimeError", "message": "message"},
    }
    clean = sanitize_error_envelope(recorder, original)
    assert ArtisanErrorEnvelope.model_validate(clean).error_type == "io"
    assert clean["code"] == "io"
    assert clean["message"] == "<redacted>"
    assert clean["cause"] == {"type": "RuntimeError", "message": "<redacted>"}
    assert original["message"] == "message"


def test_unparameterized_collections_keep_value_based_classification():
    class Values(BaseModel):
        mapping: dict
        sequence: list
        choices: set
        pair: tuple

    raw = {
        "mapping": {"token": "bare-container-secret", "public": "visible"},
        "sequence": ["bare-container-secret", "visible"],
        "choices": {"bare-container-secret", "visible"},
        "pair": ("bare-container-secret", "visible"),
    }
    Values.model_validate(raw)
    recorder = CommandRecorder()
    recorder.add_schema_data(Values, raw)
    clean = recorder.sanitize_json(raw)
    assert "bare-container-secret" not in str(clean)
    assert clean["mapping"]["public"] == "visible"
    assert clean["sequence"][1] == clean["pair"][1] == "visible"
