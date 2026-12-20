"""Creator-specific preparation and reply binding over shared supervised calls."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path
from typing import TYPE_CHECKING, Self

from artisan.execution.assignment_reply import AssignmentReply, AssignmentReplyContext
from artisan.execution.assignment_transport import AdmittedAssignment
from artisan.execution.local_call import InertWorkerCall, LocalCallHandle
from artisan.execution.runtime_compatibility import overlay_package_versions
from artisan.execution.unit_command_gate import PackedUnitGate
from artisan.execution.worker_bootstrap import serialize_worker_call
from artisan.schemas.execution.assignment import AssignmentAttempt, SealedDelivery
from artisan.schemas.execution.delivery_diagnostics import DeliveryDiagnostics
from artisan.schemas.execution.worker_ownership import WorkerOwner
from artisan.utils.command_supervisor import reject_nested_native_scope

if TYPE_CHECKING:
    from artisan.execution.assignment import Assignment, RetainedResultSealer
    from artisan.execution.local_assignment import PreparedLocalBindings


@dataclass(frozen=True)
class LocalAssignmentRequest:
    """The selected worker call and the local settings for one creator unit."""

    assignment: Assignment | AdmittedAssignment
    bindings: PreparedLocalBindings
    worker_call: partial[SealedDelivery] = field(repr=False)
    runtime_env: Mapping[str, str] = field(repr=False)
    preserve_working: bool = False

    @classmethod
    def for_live_assignment(
        cls,
        assignment: Assignment,
        bindings: PreparedLocalBindings,
        sealer: RetainedResultSealer,
        runtime_env: Mapping[str, str] | None = None,
    ) -> Self:
        """Run a live assignment with its supplied inputs and result sealer."""
        from artisan.execution.assignment import execute_assignment

        if isinstance(assignment, AdmittedAssignment) or sealer is None:
            msg = "Live assignments require a live input and an explicit result sealer"
            raise ValueError(msg)
        environment = dict(runtime_env or {})
        return cls(
            assignment=assignment,
            bindings=bindings,
            worker_call=partial(
                execute_assignment,
                assignment,
                bindings,
                sealer,
                runtime_env=environment,
            ),
            runtime_env=environment,
        )


class LocalAssignmentHandle(LocalCallHandle[SealedDelivery]):
    """Bind one admitted creator attempt to its shared supervised call owner."""

    def __init__(
        self,
        request: LocalAssignmentRequest,
        *,
        working_root: Path,
        dispatch: Callable[[LocalCallHandle[SealedDelivery], Path], SealedDelivery]
        | None = None,
        worker_owner: WorkerOwner | None = None,
        gate: PackedUnitGate | None = None,
    ) -> None:
        self._request = request
        self._diagnostics: DeliveryDiagnostics | None = None
        super().__init__(
            request.bindings.worker_profile,
            working_root=working_root,
            runtime_env=request.runtime_env,
            preserve_working=request.preserve_working,
            dispatch=dispatch,
            worker_owner=worker_owner,
            gate=gate,
        )

    @property
    def attempt(self) -> AssignmentAttempt:
        """Expose the exact admitted unit for provider-neutral controller ownership."""
        return self._request.assignment.attempt

    def delivery_diagnostics(self) -> DeliveryDiagnostics | None:
        """Return inline worker diagnostics captured from the decoded reply."""
        return self._diagnostics

    def progress_file_path(self) -> Path | None:
        """Return the active unit's local progress file path, or None if unavailable."""
        with self._lock:
            directory = self._call_directory
        if directory is None:
            return None
        return directory / "worker" / "command-runtime" / "progress.json"

    def _preflight(self) -> None:
        from artisan.execution.assignment import verify_assignment

        verify_assignment(self._request.assignment, self._request.bindings)

    def _decode_reply(self, encoded: bytes) -> SealedDelivery:
        reply = AssignmentReply.model_validate_json(encoded)
        if reply.attempt == self.attempt:
            self._diagnostics = reply.diagnostics
        return reply.result(self.attempt, sensitive_values=self.sensitive_values)

    def _write_payload(self, directory: Path) -> None:
        request = self._request
        call = serialize_worker_call(
            request.worker_call,
            compatibility=request.bindings.compatibility,
            kwargs={"working_root": directory / "worker"},
            application_modules=request.bindings.application_modules,
            overlay_packages=overlay_package_versions(request.bindings.worker),
        )
        self._check_cancelled()
        context = AssignmentReplyContext(
            attempt=self.attempt,
            payload_sha256=call.header.payload_sha256,
            sensitive_values=(
                *request.bindings.diagnostic_sensitive_values,
                *self._runtime_env.values(),
                *self.owner_sensitive_values,
            ),
        )
        InertWorkerCall(
            call.header, call.payload, context.model_dump_json().encode()
        ).write(directory)


def launch_local_assignment(
    assignment: Assignment,
    bindings: PreparedLocalBindings,
    sealer: RetainedResultSealer,
    *,
    working_root: Path,
    runtime_env: Mapping[str, str] | None = None,
    units_per_worker: int = 1,
) -> LocalAssignmentHandle:
    """Start one independently owned worker; batch packing has a separate entry.

    Software must already exist. This private entry does not activate public
    runner submission, promise CPU/memory reservations, or accept durable output.
    """
    if units_per_worker != 1:
        msg = "Single-assignment launch requires units_per_worker=1"
        raise ValueError(msg)
    reject_nested_native_scope()
    if not working_root.is_absolute():
        msg = "Local assignment working root must be an absolute owned path"
        raise ValueError(msg)
    working_root.mkdir(parents=True, exist_ok=True)
    return LocalAssignmentHandle(
        LocalAssignmentRequest.for_live_assignment(
            assignment, bindings, sealer, runtime_env
        ),
        working_root=working_root,
    )
