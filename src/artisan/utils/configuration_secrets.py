"""Shared classification for explicit environment configuration and evidence."""

from __future__ import annotations

import ipaddress
import re
import unicodedata
from collections.abc import Mapping, Sequence, Set
from enum import Enum
from typing import Any
from urllib.parse import urlsplit, urlunsplit

from pydantic import BaseModel, SecretBytes, SecretStr

from artisan.utils._attachment_env import COMMAND_ATTACHMENT_ENV

__all__ = [
    "COMMAND_ATTACHMENT_ENV",
    "credential_url",
    "guessed_credential",
    "possible_credential",
    "safe_text",
    "safe_uri_display",
    "sensitive_environment",
    "strip_command_attachment",
    "validate_public_env",
]


def strip_command_attachment(value: Any) -> Any:
    """Exclude transient command metadata from an authored environment mapping."""
    if isinstance(value, Mapping):
        return {
            key: item
            for key, item in value.items()
            if key not in COMMAND_ATTACHMENT_ENV
        }
    return value


_CREDENTIAL = re.compile(r"TOKEN|SECRET|PASSWORD|PASSWD|CREDENTIAL|API_KEY", re.I)
_AUTHENTICATION = re.compile(
    r"(?:^|[^a-z0-9])(?:auth|authentication|authori[sz]ation|oauth|basicauth)\d*"
    r"(?:codes?|keys?|headers?)?\d*(?:$|[^a-z0-9])",
    re.I,
)


_ORDINARY_WORD = re.compile(
    r"[Tt]okeniz(?!ation[_-]?[Kk]ey)|TOKENIZ(?!ATION[_-]?KEY)"
    r"|(?:secret|Secret)(?:ed|ions?|ory|omes?|ary)(?![a-z0-9])"
    r"|SECRET(?:ED|IONS?|ORY|OMES?|ARY)(?![A-Z0-9])"
)
_FLAG_OR_NUMBER = re.compile(
    r"true|false|yes|no|on|off|enabled|disabled"
    r"|[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:e[+-]\d+)?",
    re.I,
)
_MIN_CREDENTIAL_LENGTH = 8


def _credential_name(name: str) -> bool:
    """Recognize the documented credential variable/key names."""
    words = re.sub(r"([A-Z]+)([A-Z][a-z])", r"\1_\2", name)
    words = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", words)
    return (
        bool(_CREDENTIAL.search(_ORDINARY_WORD.sub(" ", name).replace("-", "_")))
        or bool(_AUTHENTICATION.search(words))
        or name.upper() in {"AWS_ACCESS_KEY_ID", "XAUTHORITY"}
    )


def possible_credential(value: object) -> bool:
    """Return whether a value is long and irregular enough to be a credential.

    Text qualifies when it has at least eight characters and is neither a number
    nor a flag word such as ``disabled``. Numbers and booleans never qualify. A
    container qualifies when any of its keys or items does.
    """
    if isinstance(value, (SecretStr, SecretBytes)):
        return True
    if isinstance(value, BaseModel):
        return any(
            possible_credential(getattr(value, name))
            for name in type(value).model_fields
        )
    if isinstance(value, Mapping):
        return any(map(possible_credential, (*value.keys(), *value.values())))
    if isinstance(value, (list, tuple, Set)):
        return any(map(possible_credential, value))
    if isinstance(value, Enum):
        return possible_credential(value.value)
    if value is None or isinstance(value, (bool, int, float)):
        return False
    text = value.decode(errors="replace") if isinstance(value, bytes) else str(value)
    text = text.strip()
    return len(text) >= _MIN_CREDENTIAL_LENGTH and not _FLAG_OR_NUMBER.fullmatch(text)


def guessed_credential(name: str, value: object) -> bool:
    """Guess whether a named variable or setting holds a credential.

    The name must look like a credential name and the value must be a
    ``possible_credential``. Values declared secret need no guess: redaction
    protects them at any length.
    """
    return _credential_name(name) and possible_credential(value)


def credential_url(value: object) -> bool:
    """Recognize URI credentials and capabilities without exposing their values."""
    if not isinstance(value, str) or "://" not in value:
        return False
    try:
        parsed = urlsplit(value)
    except ValueError:
        return True
    return bool(parsed.username or parsed.password or parsed.query or parsed.fragment)


def validate_public_env(env: Mapping[str, str], public_env: object) -> None:
    """Validate a local declaration, including unvalidated model-copy updates.

    A name that looks like a credential may be public only when its value is a
    flag or a number. A short password is therefore never made public by mistake.

    Raises:
        ValueError: If names are invalid, missing, duplicated, or sensitive.
    """
    if isinstance(public_env, str) or not isinstance(public_env, Sequence):
        msg = "public_env must be a sequence of nonempty environment names"
        raise ValueError(msg)
    seen: set[str] = set()
    for name in public_env:
        if not isinstance(name, str) or not name.strip() or name in seen:
            msg = "public_env names must be nonempty strings without duplicates"
            raise ValueError(msg)
        if name not in env:
            msg = "public_env names must exist in the same env mapping"
            raise ValueError(msg)
        if credential_url(env[name]) or (
            _credential_name(name) and not _FLAG_OR_NUMBER.fullmatch(env[name].strip())
        ):
            msg = "public_env cannot declare a recognized credential public"
            raise ValueError(msg)
        seen.add(name)


def sensitive_environment(
    env: Mapping[str, str], public_env: tuple[str, ...] = ()
) -> dict[str, str]:
    """Select conservative env sensitivity; known redactor values remain intact."""
    validate_public_env(env, public_env)
    return {name: value for name, value in env.items() if name not in public_env}


_DEFAULT_PORTS = {"http": 80, "https": 443}
_MAX_SAFE_URI_DISPLAY = 256
_DNS_LABEL = re.compile(r"^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$")


def _normalize_host(host: str | None) -> str:
    """Normalize a DNS name or literal IP for exact-origin comparisons."""
    if not host:
        return ""
    if "%" in host or any(char.isspace() for char in host):
        msg = "URI host contains invalid characters"
        raise ValueError(msg)
    try:
        return ipaddress.ip_address(host).compressed.lower()
    except ValueError:
        pass
    try:
        normalized = host.encode("idna").decode("ascii").lower()
    except UnicodeError as exc:
        msg = "URI host is invalid"
        raise ValueError(msg) from exc
    if normalized.endswith("."):
        normalized = normalized[:-1]
    if (
        not normalized
        or len(normalized) > 253
        or not all(_DNS_LABEL.fullmatch(label) for label in normalized.split("."))
    ):
        msg = "URI host is invalid"
        raise ValueError(msg)
    return normalized


def _format_authority(host: str, port: int | None) -> str:
    """Format a normalized host and optional port as a URL authority."""
    display_host = f"[{host}]" if ":" in host else host
    return display_host if port is None else f"{display_host}:{port}"


_ANSI = re.compile(r"\x1b(?:\[[0-?]*[ -/]*[@-~]|\][^\x07\x1b]*(?:\x07|\x1b\\))")
_URI = re.compile(r"[a-zA-Z][a-zA-Z0-9+.-]*://[^\s'\"<>]+")


def safe_text(text: str) -> str:
    """Normalize untrusted labels before sending them to a terminal or notebook."""
    return "".join(
        c
        for c in _URI.sub(lambda m: safe_uri_display(m[0]), _ANSI.sub("", text))
        if c.isprintable()
    )


def safe_uri_display(uri: object) -> str:
    """Remove credentials, query data, and fragments from a URI diagnostic."""
    if not isinstance(uri, str):
        return "<invalid URI>"
    raw = uri.split("#", 1)[0].split("?", 1)[0]
    if _has_control(raw):
        return "<invalid URI>"
    try:
        parts = urlsplit(raw)
        scheme = parts.scheme.lower()
        host = _normalize_host(parts.hostname)
        port = parts.port
    except (TypeError, ValueError):
        return "<invalid URI>"
    if not scheme:
        return "<invalid URI>"
    normalized_port = None if port == _DEFAULT_PORTS.get(scheme) else port
    authority = _format_authority(host, normalized_port) if host else "<invalid>"
    return _bounded_display(urlunsplit((scheme, authority, parts.path, "", "")))


def _bounded_display(value: str) -> str:
    """Bound one already-sanitized URI display for returned diagnostics."""
    if len(value) <= _MAX_SAFE_URI_DISPLAY:
        return value
    return f"{value[: _MAX_SAFE_URI_DISPLAY - 3]}..."


def _has_control(value: str) -> bool:
    """Return whether a URI component contains a control character."""
    return any(unicodedata.category(char) in {"Cc", "Cf"} for char in value)
