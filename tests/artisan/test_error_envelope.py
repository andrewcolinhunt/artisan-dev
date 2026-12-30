"""Tests for the ArtisanError envelope."""

from __future__ import annotations

import json

import pytest
from pydantic import ValidationError

from artisan.errors import (
    ArtisanError,
    ArtisanErrorEnvelope,
    ErrorCode,
    suggest,
)


class TestArtisanErrorEnvelope:
    """Construction and shape of the envelope."""

    def test_envelope_round_trips_through_json(self) -> None:
        err = ArtisanError(
            code=ErrorCode.PARAM_TYPE_MISMATCH,
            error_type="validation",
            message="Unknown params for op: ['multiplyer']",
            operation_name="data_transformer",
            field="params.multiplyer",
            suggestions=["multiplier"],
        )

        as_dict = err.to_dict()
        round_tripped = json.loads(json.dumps(as_dict))
        assert round_tripped == as_dict
        assert round_tripped["code"] == "param_type_mismatch"
        assert round_tripped["error_type"] == "validation"
        assert round_tripped["suggestions"] == ["multiplier"]
        assert "recovery_hint" not in round_tripped
        assert "doc_uri" not in round_tripped

    def test_envelope_ignores_legacy_recovery_hint_and_doc_uri_fields(self) -> None:
        legacy_payload = {
            "error_type": "runtime",
            "code": "op_execute_failed",
            "message": "Operation failed",
            "operation_name": "data_transformer",
            "step_name": "transform",
            "field": None,
            "hint": "Check the logs",
            "suggestions": [],
            "recovery_hint": "REPORT_TO_USER",
            "doc_uri": "https://artisan.dev/docs/errors/op_execute_failed",
        }
        envelope = ArtisanErrorEnvelope.model_validate(legacy_payload)
        assert envelope.code == "op_execute_failed"
        assert envelope.error_type == "runtime"
        assert envelope.operation_name == "data_transformer"
        assert envelope.hint == "Check the logs"
        dumped = envelope.model_dump()
        assert "recovery_hint" not in dumped
        assert "doc_uri" not in dumped

    def test_properties_proxy_envelope(self) -> None:
        err = ArtisanError(
            code=ErrorCode.PARAM_TYPE_MISMATCH,
            error_type="validation",
            message="x",
        )
        assert err.code == "param_type_mismatch"
        assert err.error_type == "validation"


class TestErrorTypeRequired:
    """``error_type`` has no default — every raise site must declare one."""

    def test_envelope_rejects_missing_error_type(self) -> None:
        with pytest.raises(ValidationError):
            ArtisanErrorEnvelope(code="x", message="y")  # type: ignore[call-arg]

    def test_artisan_error_signature_requires_error_type(self) -> None:
        with pytest.raises(TypeError):
            ArtisanError(code="x", message="y")  # type: ignore[call-arg]


class TestCauseChain:
    """``raise X from Y`` should serialize the cause one level deep."""

    def test_cause_chain_included_in_to_dict(self) -> None:
        cause_msg = "multiplier must be positive"
        try:
            try:
                raise ValueError(cause_msg)
            except ValueError as exc:
                raise ArtisanError(
                    code=ErrorCode.OP_EXECUTE_FAILED,
                    error_type="runtime",
                    message="Operation failed during execute().",
                ) from exc
        except ArtisanError as err:
            payload = err.to_dict()

        assert "cause" in payload
        assert payload["cause"]["type"] == "ValueError"
        assert payload["cause"]["message"] == "multiplier must be positive"
        assert (
            "Traceback" in payload["cause"]["traceback"]
            or "ValueError" in payload["cause"]["traceback"]
        )

    def test_to_dict_omits_cause_when_no_chain(self) -> None:
        err = ArtisanError(
            code=ErrorCode.PARAM_TYPE_MISMATCH,
            error_type="validation",
            message="x",
        )
        assert "cause" not in err.to_dict()

    def test_include_cause_false_drops_cause(self) -> None:
        inner_msg = "inner"
        try:
            try:
                raise RuntimeError(inner_msg)
            except RuntimeError as exc:
                raise ArtisanError(
                    code=ErrorCode.OP_EXECUTE_FAILED,
                    error_type="runtime",
                    message="outer",
                ) from exc
        except ArtisanError as err:
            assert "cause" not in err.to_dict(include_cause=False)


class TestSuggest:
    """``suggest`` provides did-you-mean candidates."""

    def test_returns_close_match(self) -> None:
        assert suggest("multiplyer", ["multiplier", "scale", "seed"]) == ["multiplier"]

    def test_respects_n(self) -> None:
        result = suggest("cat", ["cats", "cut", "bar"], n=1, cutoff=0.4)
        assert len(result) == 1

    def test_returns_empty_when_no_match_above_cutoff(self) -> None:
        assert suggest("xyz", ["alpha", "beta"]) == []

    def test_accepts_set_input(self) -> None:
        assert suggest("multiplyer", {"multiplier", "scale"}) == ["multiplier"]
