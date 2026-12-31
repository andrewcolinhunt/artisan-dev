"""Conservative classification shared by declarations and command evidence."""

from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import SecretStr

from artisan.utils.configuration_secrets import (
    credential_url,
    guessed_credential,
    possible_credential,
    safe_uri_display,
    sensitive_environment,
    validate_public_env,
)


@pytest.mark.parametrize(
    "name",
    [
        "api-key",
        "TOKEN",
        "TOKENID",
        "TOKENISSUER",
        "API_TOKENS",
        "TOKENIZER_AUTH_TOKEN",
        "TOKENIZATION_KEY",
        "PAYMENT_TOKENIZATION_KEY",
        "tokenizationKey",
        "db_password",
        "AWS_ACCESS_KEY_ID",
        "Auth",
        "clientSecretEditor",
        "SECRETEDGE",
        "secretEd25519",
        "secretOryKey",
        "secretion_secret",
    ],
)
def test_credential_names_keep_existing_recognition(name):
    assert guessed_credential(name, "opaque-credential-value")


@pytest.mark.parametrize(
    "name",
    [
        "TOKENIZERS_PARALLELISM",
        "tokenizer",
        "tokenizerPath",
        "tokenize",
        "tokenization_model",
        "tokenization_method",
        "TOKENIZATION_METHOD",
        "secreted",
        "SECRETION_SIGNAL",
        "secretionSignal",
        "secretory-pathway",
        "secretome",
        "secretary",
    ],
)
def test_ordinary_words_containing_credential_words_are_not_credentials(name):
    assert not guessed_credential(name, "opaque-credential-value")
    validate_public_env({name: "opaque-credential-value"}, (name,))


@pytest.mark.parametrize(
    "value",
    [
        "",
        "1",
        "false",
        "disabled",
        "Disabled",
        " disabled ",
        "short",
        "7-chars",
        "12345678",
        "-1234567.5",
        "1.25e-0010",
        12345678,
        1234567.125,
        True,
        None,
        b"short",
        [1, "short", {"count": 8}],
    ],
)
def test_flags_numbers_and_short_values_are_not_credentials(value):
    assert not possible_credential(value)
    assert not guessed_credential("API_TOKEN", value)


@pytest.mark.parametrize(
    "value",
    [
        "8-chars!",
        "required",
        "12345e67",
        "0x12345678",
        b"8-chars!",
        Path("/private/token"),
        SecretStr("xyz"),
        ["short", {"nested": "8-chars!"}],
        {"8-chars!": 1},
    ],
)
def test_other_values_of_at_least_eight_characters_can_be_credentials(value):
    assert guessed_credential("API_TOKEN", value)


@pytest.mark.parametrize(
    "name",
    [
        "auth",
        "AUTHENTICATION",
        "authorization",
        "authorisation",
        "AuthorisationHeader",
        "http_auth",
        "HTTP-AUTHORIZATION",
        "service.authentication",
        "apiAuthorization",
        "AuthorizationHeader",
        "authHeader",
        "HTTPAuthorization",
        "basicAuth",
        "BASICAUTH",
        "OAuth",
        "oauth",
        "OAuth2",
        "OAuth2Client",
        "AUTHCODE",
        "AUTHCODE2",
        "AUTHKEY",
        "AUTHHEADER",
        "AUTHHEADERS",
        "AUTHORIZATIONHEADER",
        "XAUTHORITY",
    ],
)
def test_authentication_words_and_compounds_remain_sensitive(name):
    assert guessed_credential(name, "opaque-credential-value")
    with pytest.raises(ValueError, match="recognized credential"):
        validate_public_env({name: "opaque-credential-value"}, (name,))


def test_a_credential_name_is_public_only_with_a_flag_or_number():
    with pytest.raises(ValueError, match="recognized credential"):
        validate_public_env({"API_TOKEN": "xyz"}, ("API_TOKEN",))
    env = {"MAX_TOKENS": "8", "OAUTH": "false", "HF_HUB_DISABLE_IMPLICIT_TOKEN": "1"}
    assert sensitive_environment(env, tuple(env)) == {}


@pytest.mark.parametrize(
    "name",
    [
        "author",
        "authors",
        "authored",
        "AUTHOR",
        "AUTHORS",
        "AUTHORED",
        "authorName",
        "author_id",
        "book.author",
        "coauthors",
        "authorship",
        "authoredMetadata",
        "metadata_authored",
        "inauthentic",
        "unauthorized",
    ],
)
def test_auth_substrings_in_ordinary_words_remain_public(name):
    assert not guessed_credential(name, "ordinary value")
    assert sensitive_environment({name: "ordinary value"}, (name,)) == {}


def test_authored_metadata_stays_public_while_real_auth_aliases_are_redacted():
    from artisan.execution.recording.commands import CommandRecorder
    from artisan.execution.recording.durable import sanitize_metadata

    metadata = {
        "authored": {"selection": ["exact-source"]},
        "author": "ordinary author",
        "authors": ["ordinary author"],
        "basicAuth": "actual-auth-value",
        "alias": "actual-auth-value",
    }
    clean = sanitize_metadata(CommandRecorder(), metadata)
    assert clean["authored"] == metadata["authored"]
    assert clean["author"] == metadata["author"]
    assert clean["authors"] == metadata["authors"]
    assert clean["basicAuth"] == clean["alias"] == "<redacted>"
    assert metadata["basicAuth"] == "actual-auth-value"


@pytest.mark.parametrize(
    "value",
    [
        "https://user:pass@host/path",
        "https://:password-only@host/path",
        "s3://bucket/key?sig=capability",
        "https://host/#fragment",
        "https://[invalid",
    ],
)
def test_credential_url_recognizes_capabilities(value):
    assert credential_url(value)


def test_public_environment_is_explicit_and_does_not_discard_secrets():
    env = {"ROOT": "/opt/application", "MODE": "private-mode"}
    assert sensitive_environment(env) == env
    assert sensitive_environment(env, ("ROOT",)) == {"MODE": "private-mode"}
    assert not credential_url("/opt/application")
    assert not guessed_credential("ROOT", "/opt/application")


@pytest.mark.parametrize(
    ("uri", "expected"),
    [
        (
            "https://user:secret@Example.COM:443/a/b?sig=1#frag",
            "https://example.com/a/b",
        ),
        ("http://EXAMPLE.COM.:80/path", "http://example.com/path"),
        ("https://example.com:8443/v1", "https://example.com:8443/v1"),
        ("https://münchen.de/data?token=secret", "https://xn--mnchen-3ya.de/data"),
        ("http://127.0.0.1:8080/health?x=1", "http://127.0.0.1:8080/health"),
        ("http://[2001:0db8::1]:8080/v1?x=1", "http://[2001:db8::1]:8080/v1"),
    ],
)
def test_safe_uri_display_normalizes_valid_uris_and_strips_secrets(
    uri: str, expected: str
) -> None:
    assert safe_uri_display(uri) == expected


@pytest.mark.parametrize(
    "uri",
    [
        123,
        "",
        "no-scheme/path",
        "http://[a:b]/path",
        "http://bad..example.com/path",
        "http://-leading.example.com/path",
        "http://trailing-.example.com/path",
        "http://bad_host.example.com/path",
        "http://host%20name/path",
        "http://host\nname/path",
        "http://./path",
        "http://example.com../path",
        "http://" + ("a" * 64) + ".example.com/path",
    ],
)
def test_safe_uri_display_rejects_invalid_hosts_and_uris(uri: object) -> None:
    assert safe_uri_display(uri) == "<invalid URI>"


def test_normalize_host_rejects_colon_and_invalid_idna() -> None:
    from artisan.utils.configuration_secrets import _normalize_host

    for bad in ("a:b", "example..com", ".", "-bad.com", "bad-.com", "bad_label.com"):
        with pytest.raises(ValueError, match="URI host"):
            _normalize_host(bad)
