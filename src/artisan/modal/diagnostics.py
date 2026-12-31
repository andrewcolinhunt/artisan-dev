"""Bounded diagnostic redaction helpers for Modal transport messages."""

from __future__ import annotations

import json

from artisan.orchestration.runner_api import CommandRecorder


def redacted_message(message: str, sensitive_values: tuple[str, ...]) -> str:
    """Apply captured literal/escaped-value redaction before bounding diagnostics."""
    recorder = CommandRecorder()
    recorder.add_sensitive_data(
        tuple(
            encoding
            for value in sensitive_values
            if value
            for encoding in (value, json.dumps(value)[1:-1], repr(value)[1:-1])
        )
    )
    return recorder.sanitize(message)[:1024]


def sensitive_strings(value: object) -> tuple[str, ...]:
    """Capture explicit nested injected values before bounded redaction."""
    if isinstance(value, str):
        return (value,)
    if isinstance(value, dict):
        return tuple(
            item for child in value.values() for item in sensitive_strings(child)
        )
    if isinstance(value, (tuple, list)):
        return tuple(item for child in value for item in sensitive_strings(child))
    return ()
