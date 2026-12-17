"""Idempotent bounded re-polling for Modal FunctionCall.get() transport hiccups."""

from __future__ import annotations

import math
import threading
import time
from collections.abc import Callable
from typing import Any

POLL_RETRY_BUDGET_SECONDS = 120.0
POLL_INITIAL_BACKOFF_SECONDS = 1.0
POLL_MAX_BACKOFF_SECONDS = 15.0


def _transient_poll_errors() -> tuple[type[BaseException], ...]:
    """Resolve transient Modal/gRPC transport error types lazily."""
    errors: list[type[BaseException]] = []
    try:
        import modal.exception

        errors.extend(
            (
                modal.exception.ConnectionError,
                modal.exception.ServiceError,
                modal.exception.InternalError,
            )
        )
    except ImportError:
        pass
    try:
        import grpclib.exceptions

        errors.append(grpclib.exceptions.StreamTerminatedError)
    except ImportError:
        pass
    return tuple(errors)


def _is_transient_poll_error(error: BaseException) -> bool:
    """Return True only for client/network errors where re-polling is idempotent."""
    transient = _transient_poll_errors()
    return bool(transient) and isinstance(error, transient)


def _poll_call_result(
    call: Any,
    *,
    stop_event: threading.Event | None = None,
    deadline_fn: Callable[[], float | None] | None = None,
    observe: Callable[[BaseException], None] | None = None,
    budget_seconds: float | None = None,
    initial_backoff_seconds: float | None = None,
    max_backoff_seconds: float | None = None,
) -> object:
    """Poll ``call.get()`` idempotently across bounded transient transport errors.

    Modal's ``FunctionCall.get()`` polls outputs with ``clear_on_success=False``,
    so re-polling an already-spawned call after a transient client or network
    error never re-executes the remote input. Backoff sleeps are interruptible
    via ``stop_event`` and capped by any active close deadline returned by
    ``deadline_fn``.

    Args:
        call: Spawned Modal function call exposing ``get()``.
        stop_event: Optional event set when cancellation starts so backoff wakes
            immediately.
        deadline_fn: Optional callable returning a monotonic close deadline.
        observe: Optional callback invoked with each transient error before
            sleeping to retry.
        budget_seconds: Optional single total retry window starting at the first
            transient error (non-resetting to remain strictly bounded against
            flapping connections). Defaults to ``POLL_RETRY_BUDGET_SECONDS``.
        initial_backoff_seconds: Optional starting backoff delay (must be
            strictly positive). Defaults to ``POLL_INITIAL_BACKOFF_SECONDS``.
        max_backoff_seconds: Optional cap on exponential backoff delay (must be
            at least ``initial_backoff_seconds``). Defaults to
            ``POLL_MAX_BACKOFF_SECONDS``.

    Returns:
        The decoded value returned by ``call.get()``.

    Raises:
        ValueError: If backoff or retry budget arguments are non-finite or out
            of bounds.
    """
    budget = POLL_RETRY_BUDGET_SECONDS if budget_seconds is None else budget_seconds
    delay = (
        POLL_INITIAL_BACKOFF_SECONDS
        if initial_backoff_seconds is None
        else initial_backoff_seconds
    )
    max_delay = (
        POLL_MAX_BACKOFF_SECONDS if max_backoff_seconds is None else max_backoff_seconds
    )
    if not math.isfinite(budget) or budget < 0:
        msg = "Poll retry budget must be a finite non-negative number"
        raise ValueError(msg)
    if not math.isfinite(delay) or delay <= 0:
        msg = "Poll initial backoff must be a finite positive number"
        raise ValueError(msg)
    if not math.isfinite(max_delay) or max_delay < delay:
        msg = "Poll max backoff must be finite and at least initial_backoff_seconds"
        raise ValueError(msg)
    retry_deadline: float | None = None
    while True:
        try:
            return call.get()
        except BaseException as error:
            if not _is_transient_poll_error(error):
                raise
            now = time.monotonic()
            if retry_deadline is None:
                retry_deadline = now + budget
            effective_deadline = retry_deadline
            close_deadline = deadline_fn() if deadline_fn is not None else None
            if close_deadline is not None:
                effective_deadline = min(effective_deadline, close_deadline)
            remaining = effective_deadline - now
            if remaining <= 0 or (stop_event is not None and stop_event.is_set()):
                raise
            if observe is not None:
                observe(error)
            sleep_seconds = min(delay, remaining)
            if stop_event is not None:
                if stop_event.wait(sleep_seconds):
                    raise
            else:
                time.sleep(sleep_seconds)
            close_deadline = deadline_fn() if deadline_fn is not None else None
            if close_deadline is not None and time.monotonic() >= close_deadline:
                raise
            delay = min(delay * 2, max_delay)
