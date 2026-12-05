"""Execute closed worker reply domains without importing stored code names."""

from __future__ import annotations

import json
from collections.abc import Iterator
from contextlib import contextmanager, nullcontext
from contextvars import ContextVar
from pathlib import Path

from artisan.execution.assignment_reply import AssignmentReply, AssignmentReplyContext
from artisan.execution.curator_reply import CuratorReply, CuratorReplyContext
from artisan.execution.exceptions import AssignmentExecutionError
from artisan.execution.recording.parquet_writer import StagingResult
from artisan.execution.worker_bootstrap import PreparedProcessCall, execute_worker_call
from artisan.schemas.execution.assignment import AssignmentAttempt, SealedDelivery
from artisan.schemas.execution.delivery_diagnostics import DeliveryDiagnostics
from artisan.schemas.execution.worker_transport import WorkerTransportHeader
from artisan.utils.command_supervisor import (
    CommandGate,
    CommandOwnershipError,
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


def parse_reply_context(encoded: bytes) -> AssignmentReplyContext | CuratorReplyContext:
    """Parse only registered framework domains before any live object is loaded."""
    domain = json.loads(encoded).get("domain")
    if domain == "assignment":
        return AssignmentReplyContext.model_validate_json(encoded)
    if domain == "curator":
        return CuratorReplyContext.model_validate_json(encoded)
    msg = "Unknown worker reply domain"
    raise ValueError(msg)


def validate_reply(
    encoded: bytes,
    context: AssignmentReplyContext | CuratorReplyContext,
    *,
    sensitive_values: tuple[str, ...] = (),
) -> None:
    """Verify the complete typed reply and owner before a transport returns bytes."""
    if isinstance(context, AssignmentReplyContext):
        AssignmentReply.model_validate_json(encoded).result(
            context.attempt, sensitive_values=sensitive_values
        )
    else:
        CuratorReply.model_validate_json(encoded).result(
            context.admission, sensitive_values=sensitive_values
        )


def execute_call_directory(
    directory: Path, *, attachment: dict[str, str] | CommandGate | None = None
) -> bytes:
    """Verify context, attachment and header before loading an authorized live call."""
    context = parse_reply_context((directory / "reply-context.json").read_bytes())
    with capture_delivery_diagnostics_slot() as diagnostic_slot:
        try:
            with (
                attached_worker_unit(attachment)
                if attachment is not None
                else nullcontext()
            ):
                header = WorkerTransportHeader.model_validate_json(
                    (directory / "header.json").read_bytes()
                )
                context.verify(header)
                result: object = execute_worker_call(
                    PreparedProcessCall(
                        header, (directory / "payload.bin").read_bytes()
                    ),
                )
            captured_diagnostics = diagnostic_slot[0] if diagnostic_slot else None
            reply: AssignmentReply | CuratorReply
            if isinstance(context, AssignmentReplyContext):
                receipt = SealedDelivery.model_validate(result)
                reply = AssignmentReply(
                    attempt=context.attempt,
                    kind="success",
                    receipt=receipt,
                    diagnostics=_select_success_diagnostics(
                        captured_diagnostics, receipt
                    ),
                )
            else:
                if not isinstance(result, StagingResult):
                    msg = "Curator worker returned an invalid staging result"
                    raise TypeError(msg)
                reply = CuratorReply.staged(context, result)
        except Exception as error:
            captured_diagnostics = diagnostic_slot[0] if diagnostic_slot else None
            reply = (
                AssignmentReply.failed(
                    context.attempt,
                    error,
                    sensitive_values=context.sensitive_values,
                    diagnostics=_select_failure_diagnostics(
                        captured_diagnostics, context.attempt, error
                    ),
                )
                if isinstance(context, AssignmentReplyContext)
                else CuratorReply.failed(context, error)
            )
    return reply.model_dump_json().encode()


def _select_success_diagnostics(
    diagnostics: DeliveryDiagnostics | None, receipt: SealedDelivery
) -> DeliveryDiagnostics | None:
    if (
        diagnostics is not None
        and diagnostics.delivery == receipt.delivery
        and diagnostics.outcome == "success"
        and diagnostics.seal_digest == receipt.seal_digest
    ):
        return diagnostics
    return None


def _select_failure_diagnostics(
    diagnostics: DeliveryDiagnostics | None,
    attempt: AssignmentAttempt,
    error: Exception,
) -> DeliveryDiagnostics | None:
    if diagnostics is None or diagnostics.delivery.attempt != attempt:
        return None
    if isinstance(error, AssignmentExecutionError):
        if (
            error.delivery is not None
            and diagnostics.delivery == error.delivery
            and diagnostics.outcome == "science"
        ):
            return diagnostics
        return None
    if isinstance(error, CommandOwnershipError):
        if diagnostics.outcome == "ownership" and diagnostics.cleanup == "unknown":
            return diagnostics
        return None
    if diagnostics.outcome in {"infrastructure", "cancelled"}:
        return diagnostics
    return None
