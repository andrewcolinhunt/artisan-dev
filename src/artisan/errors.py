"""Structured error identity for failures.

``ArtisanError`` + ``ErrorCode`` is the single source of truth for error
*identity*; ``ArtisanErrorEnvelope`` is its *serialization*, consumed at
machine-readable boundaries including CLI responses, curator failure
records, and optional scientific delivery diagnostics. The envelope is not a field bolted onto
every string-carrying result: a new ``ErrorCode`` or envelope field ships only
together with a raise site **and** a reader that consumes it.
"""

from __future__ import annotations

from difflib import get_close_matches
from typing import Any, Literal

from pydantic import BaseModel

ErrorType = Literal["validation", "runtime", "io", "compute", "config"]


class ArtisanErrorEnvelope(BaseModel):
    """JSON-serializable payload for any Artisan-raised error.

    Returned by ``ArtisanError.to_dict()`` and emitted by CLI ``--json``
    commands. Fields are optional where not every raise site can populate
    them honestly.

    Attributes:
        error_type: Coarse category. Required at every raise site.
        code: Stable recognizable identifier (e.g. ``"op_execute_failed"``).
        message: Human-readable failure summary.
        operation_name: The operation whose validation/execution raised.
        step_name: The pipeline step name, when known.
        field: Dotted path locating the offending field
            (e.g. ``"params.multiplyer"``).
        hint: Free-form note about what to do next.
        suggestions: ``difflib`` close matches for typo'd identifiers.
    """

    error_type: ErrorType
    code: str
    message: str

    operation_name: str | None = None
    step_name: str | None = None
    field: str | None = None

    hint: str | None = None
    suggestions: list[str] = []


class ArtisanError(Exception):
    """Structured exception carrying an ``ArtisanErrorEnvelope``.

    Extends ``Exception`` (not ``ValueError``) to avoid MRO surprises when
    callers catch ``ValueError`` for unrelated reasons. Use
    ``raise ArtisanError(...) from caught_exc`` to chain causes; ``to_dict``
    walks ``__cause__`` one level and serializes it under the ``cause`` key.

    Domain-specific subclasses (e.g. ``ArtifactValidationError``) inherit
    from this and supply their own ``code`` in ``__init__``.
    """

    def __init__(
        self,
        code: str,
        message: str,
        *,
        error_type: ErrorType,
        operation_name: str | None = None,
        step_name: str | None = None,
        field: str | None = None,
        hint: str | None = None,
        suggestions: list[str] | None = None,
    ) -> None:
        """Build the envelope and forward ``message`` to ``Exception``.

        Args:
            code: Stable identifier from ``ErrorCode``.
            message: Human-readable summary.
            error_type: Coarse category (required, no default).
            operation_name: The operation whose validation/execution raised.
            step_name: The pipeline step name, when known.
            field: Dotted path locating the offending field.
            hint: Free-form note about what to do next.
            suggestions: ``difflib`` close matches for typo'd identifiers.
        """
        self.envelope = ArtisanErrorEnvelope(
            error_type=error_type,
            code=code,
            message=message,
            operation_name=operation_name,
            step_name=step_name,
            field=field,
            hint=hint,
            suggestions=suggestions or [],
        )
        super().__init__(message)

    @property
    def code(self) -> str:
        """The stable error code identifier."""
        return self.envelope.code

    @property
    def error_type(self) -> ErrorType:
        """The coarse error category."""
        return self.envelope.error_type

    def to_dict(self, include_cause: bool = True) -> dict[str, Any]:
        """Serialize the envelope (and optional cause) to a plain dict.

        Args:
            include_cause: When True and ``__cause__`` is set, include the
                cause type, message, and traceback under the ``cause`` key.

        Returns:
            A dict shaped like the envelope, with an optional ``cause`` key.
        """
        from artisan.utils.traceback import format_error

        data = self.envelope.model_dump(exclude_none=False)
        if include_cause and self.__cause__ is not None:
            data["cause"] = {
                "type": type(self.__cause__).__name__,
                "message": str(self.__cause__),
                "traceback": format_error(self.__cause__),
            }
        return data


class ErrorCode:
    """Stable recognizable identifiers used at raise sites.

    Stringly-typed namespace (not an ``Enum``) so a typo surfaces at the
    raise site. Codes are added on demand — a new one ships only with a
    raise site and a reader that consumes it.
    """

    UNKNOWN_OPERATION = "unknown_operation"
    OP_EXECUTE_FAILED = "op_execute_failed"
    PARAM_TYPE_MISMATCH = "param_type_mismatch"

    OUTCOME_SELECTION_INVALID = "outcome_selection_invalid"
    UNKNOWN_SKILL_TOPIC = "unknown_skill_topic"
    SKILL_UNAVAILABLE = "skill_unavailable"
    SKILL_NAME_COLLISION = "skill_name_collision"
    UNKNOWN_SKILL = "unknown_skill"
    SKILL_SYNC_FAILED = "skill_sync_failed"

    REPLAY_EXECUTION_NOT_FOUND = "replay_execution_not_found"
    REPLAY_EVIDENCE_UNAVAILABLE = "replay_evidence_unavailable"
    REPLAY_DEPENDENCY_UNAVAILABLE = "replay_dependency_unavailable"
    REPLAY_CODE_CHANGED = "replay_code_changed"
    REPLAY_REPLACEMENT_REQUIRED = "replay_replacement_required"
    REPLAY_CONFIGURATION_INVALID = "replay_configuration_invalid"

    ENVIRONMENT_PRUNE_FAILED = "environment_prune_failed"

    DELTA_ROOT_UNSET = "delta_root_unset"
    STORE_NOT_FOUND = "store_not_found"
    ARTIFACT_INTEGRITY_FAILED = "artifact_integrity_failed"
    PERSISTENCE_INTEGRITY_FAILED = "persistence_integrity_failed"
    STORE_INTEGRITY_FAILED = "store_integrity_failed"
    INCOMPATIBLE_STORE = "incompatible_store"
    STORE_IN_USE = "store_in_use"
    APPLICATION_REGISTRATION_FAILED = "application_registration_failed"

    ARTIFACT_VALIDATION_FAILED = "artifact_validation_failed"
    LINEAGE_AMBIGUOUS = "lineage_ambiguous"
    LINEAGE_INCOMPLETE = "lineage_incomplete"
    LINEAGE_INTEGRITY_FAILED = "lineage_integrity_failed"
    PASSTHROUGH_VALIDATION_FAILED = "passthrough_validation_failed"


class ApplicationRegistrationError(ArtisanError):
    """Trusted application configuration cannot interpret or execute the request."""

    def __init__(self, message: str) -> None:
        """Report missing definitions or rejected startup without secret causes."""
        super().__init__(
            ErrorCode.APPLICATION_REGISTRATION_FAILED,
            message,
            error_type="config",
            hint="Install the matching application package and configure application_modules or --load-module.",
        )


class StoreIntegrityError(ArtisanError):
    """Raised when plan, control, staged, or persisted evidence conflicts."""

    def __init__(self, message: str) -> None:
        """Create a fail-closed store integrity error."""
        super().__init__(
            code=ErrorCode.STORE_INTEGRITY_FAILED,
            message=message,
            error_type="io",
        )


class ArtifactIntegrityError(ArtisanError):
    """Raised when persisted or externally backed artifact bytes drift."""

    def __init__(self, message: str) -> None:
        """Create a fail-closed artifact integrity error."""
        super().__init__(
            code=ErrorCode.ARTIFACT_INTEGRITY_FAILED,
            message=message,
            error_type="io",
        )


class OutcomeSelectionError(ArtisanError):
    """A requested attempt or output role cannot define the observation population."""

    def __init__(
        self,
        message: str,
        *,
        field: str | None = None,
        hint: str | None = None,
    ) -> None:
        """Identify an invalid outcome selection."""
        super().__init__(
            code=ErrorCode.OUTCOME_SELECTION_INVALID,
            message=message,
            error_type="validation",
            field=field,
            hint=hint,
        )


class IncompatibleStoreError(ArtisanError):
    """Raised when a Delta root is not the required Artisan store format."""

    def __init__(self, message: str) -> None:
        """Create a store-format compatibility error."""
        super().__init__(
            code=ErrorCode.INCOMPATIBLE_STORE,
            message=message,
            error_type="config",
        )


class StoreInUseError(ArtisanError):
    """Raised when another process is writing to the store."""

    def __init__(self, message: str) -> None:
        """Refuse a second writing process with a description of the first."""
        super().__init__(
            code=ErrorCode.STORE_IN_USE,
            message=message,
            error_type="runtime",
            hint=(
                "Reading the store still works. If that process no longer responds, "
                "stop it, which frees the store. If you cannot reach it and it will "
                "never continue, end its step with "
                "`artisan store abandon-step --take-over`."
            ),
        )


class PersistenceIntegrityError(ArtisanError):
    """Raised when persisted framework relations are inconsistent."""

    def __init__(self, message: str) -> None:
        """Create a fail-closed persistence integrity error."""
        super().__init__(
            code=ErrorCode.PERSISTENCE_INTEGRITY_FAILED,
            message=message,
            error_type="io",
        )


class LineageAmbiguityError(ArtisanError):
    """Raised when a scalar lineage lookup resolves to multiple conflicting artifacts."""

    def __init__(
        self,
        message: str,
        *,
        field: str | None = None,
        hint: str | None = None,
    ) -> None:
        """Identify ambiguous multi-target lineage matches."""
        super().__init__(
            code=ErrorCode.LINEAGE_AMBIGUOUS,
            message=message,
            error_type="validation",
            field=field,
            hint=hint,
        )


def suggest(
    value: str,
    candidates: list[str] | set[str],
    n: int = 3,
    cutoff: float = 0.6,
) -> list[str]:
    """Top-N did-you-mean candidates by string similarity.

    Args:
        value: The (possibly typo'd) user-supplied identifier.
        candidates: The set of valid identifiers to match against.
        n: Maximum number of suggestions to return.
        cutoff: Minimum similarity ratio (0.0-1.0).

    Returns:
        Up to ``n`` close matches sorted by descending similarity.
    """
    return get_close_matches(value, list(candidates), n=n, cutoff=cutoff)
