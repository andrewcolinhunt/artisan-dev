"""Explicit operational redactions for immutable publication exports."""

from __future__ import annotations

import json
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any, cast

from artisan.schemas.enums import TablePath


@dataclass(frozen=True)
class PublicationPolicy:
    """Match explicit private values without changing scientific semantics."""

    redact: tuple[str, ...]

    @classmethod
    def create(cls, values: Sequence[str]) -> PublicationPolicy:
        """Reject empty needles and ambiguous single-string policies."""
        msg = "redact must contain nonempty strings"
        if isinstance(values, str):
            raise ValueError(msg)
        needles: tuple[object, ...] = tuple(values)
        if any(not isinstance(value, str) or not value for value in needles):
            raise ValueError(msg)
        validated = cast(tuple[str, ...], needles)
        return cls(tuple(sorted(set(validated), key=len, reverse=True)))

    def matches(self, value: object) -> bool:
        """Check exact substrings, including binary scientific payloads."""
        if isinstance(value, str):
            if any(needle in value for needle in self.redact):
                return True
            if value.lstrip()[:1] in {"{", "[", '"'}:
                try:
                    decoded = json.loads(value)
                except json.JSONDecodeError:
                    return False
                return self.matches(decoded)
            return False
        if isinstance(value, bytes):
            if any(needle.encode() in value for needle in self.redact):
                return True
            if value.lstrip()[:1] in {b"{", b"[", b'"'}:
                try:
                    return self.matches(value.decode())
                except UnicodeDecodeError:
                    return False
            return False
        if isinstance(value, dict):
            return any(
                self.matches(key) or self.matches(item) for key, item in value.items()
            )
        if isinstance(value, (list, tuple)):
            return any(self.matches(item) for item in value)
        return False

    def protected(self, value: object, field: str) -> None:
        """Fail without echoing the private value from protected evidence."""
        if self.matches(value):
            msg = f"Publication redaction overlaps protected evidence: {field}"
            raise ValueError(msg)

    def text(self, value: str) -> str:
        """Redact a diagnostic string whose value does not define identity."""
        for needle in self.redact:
            value = value.replace(needle, "[redacted]")
        return value

    def diagnostic(self, value: Any) -> Any:
        """Preserve JSON structure and keys while redacting diagnostic values."""
        if isinstance(value, str):
            return self.text(value)
        if isinstance(value, dict):
            self.protected(list(value), "diagnostic keys")
            return {key: self.diagnostic(item) for key, item in value.items()}
        if isinstance(value, list):
            return [self.diagnostic(item) for item in value]
        return value

    def row(
        self, table: str, row: dict[str, Any], locations: dict[str, str]
    ) -> dict[str, Any]:
        """Transform only explicitly classified operational fields."""
        result = dict(row)
        if table == TablePath.ARTIFACT_LOCATIONS:
            result["uri"] = locations[row["artifact_id"]]
        elif table == TablePath.STEPS:
            self._step(result)
        self.protected(result, table)
        return result

    def _step(self, row: dict[str, Any]) -> None:
        if row["error"] is not None:
            row["error"] = self.text(row["error"])
        inputs = json.loads(row["input_refs_json"])
        if (
            isinstance(inputs, dict)
            and set(inputs) == {"raw_paths"}
            and isinstance(inputs["raw_paths"], list)
            and all(isinstance(value, str) for value in inputs["raw_paths"])
        ):
            inputs["raw_paths"] = [self.text(value) for value in inputs["raw_paths"]]
        entries = inputs.values() if isinstance(inputs, dict) else inputs or []
        for entry in entries:
            if isinstance(entry, dict) and entry.get("type") == "literal":
                entry["value"] = self.diagnostic(entry["value"])
        row["input_refs_json"] = json.dumps(inputs, separators=(",", ":"))
