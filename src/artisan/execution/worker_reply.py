"""Execute closed worker reply domains without importing stored code names."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager, nullcontext
from contextvars import ContextVar
from pathlib import Path

from artisan.execution.assignment_reply import (
    AssignmentReply,
    AssignmentReplyContext,
    matching_failure_diagnostics,
)
from artisan.execution.worker_bootstrap import PreparedProcessCall, execute_worker_call
from artisan.schemas.execution.assignment import StagedDelivery
from artisan.schemas.execution.delivery_diagnostics import DeliveryDiagnostics
from artisan.schemas.execution.worker_transport import WorkerTransportHeader
from artisan.utils.command_supervisor import (
    CommandScope,
    attached_worker_unit,
)

_DELIVERY_DIAGNOSTICS: ContextVar[list[DeliveryDiagnostics] | None] = ContextVar(
    "_DELIVERY_DIAGNOSTICS", default=None
)


@contextmanager
def capture_delivery_diagnostics_slot() -> Iterator[list[DeliveryDiagnostics]]:
    """Bind a single-call capture slot for inline worker delivery diagnostics."""
    slot: list[DeliveryDiagnostics] = []
    token = _DELIVERY_DIAGNOSTICS.set(slot)
    try:
        yield slot
    finally:
        _DELIVERY_DIAGNOSTICS.reset(token)


def record_worker_diagnostics(diagnostics: DeliveryDiagnostics) -> None:
    """Record inline delivery diagnostics in the active worker reply slot."""
    slot = _DELIVERY_DIAGNOSTICS.get()
    if slot is None:
        return
    validated = DeliveryDiagnostics.model_validate(diagnostics)
    if slot:
        slot[0] = validated
    else:
        slot.append(validated)


def execute_call_directory(
    directory: Path,
    *,
    scope: CommandScope | None = None,
    allow_unpackaged_applications: bool = False,
) -> bytes:
    """Verify context, scope, and header before loading an authorized live call."""
    context = AssignmentReplyContext.model_validate_json(
        (directory / "reply-context.json").read_bytes()
    )
    with capture_delivery_diagnostics_slot() as diagnostic_slot:
        try:
            with attached_worker_unit(scope) if scope is not None else nullcontext():
                header = WorkerTransportHeader.model_validate_json(
                    (directory / "header.json").read_bytes()
                )
                context.verify(header)
                prepared_call: PreparedProcessCall[object] = PreparedProcessCall(
                    header, (directory / "payload.bin").read_bytes()
                )
                result: object = (
                    execute_worker_call(
                        prepared_call, allow_unpackaged_applications=True
                    )
                    if allow_unpackaged_applications
                    else execute_worker_call(prepared_call)
                )
            captured_diagnostics = diagnostic_slot[0] if diagnostic_slot else None
            receipt = StagedDelivery.model_validate(result)
            reply = AssignmentReply(
                attempt=context.attempt,
                kind="success",
                receipt=receipt,
                diagnostics=_select_success_diagnostics(captured_diagnostics, receipt),
            )
        except Exception as error:
            reply = AssignmentReply.failed(
                context.attempt,
                error,
                sensitive_values=context.sensitive_values,
                diagnostics=matching_failure_diagnostics(
                    diagnostic_slot[0] if diagnostic_slot else None,
                    context.attempt,
                    error,
                ),
            )
    return reply.model_dump_json().encode()


def _select_success_diagnostics(
    diagnostics: DeliveryDiagnostics | None, receipt: StagedDelivery
) -> DeliveryDiagnostics | None:
    if (
        diagnostics is not None
        and diagnostics.delivery == receipt.delivery
        and diagnostics.outcome == "success"
    ):
        return diagnostics
    return None
