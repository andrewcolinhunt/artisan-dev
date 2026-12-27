"""Pack sequential calls into one qualified interpreter with separate unit owners."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import signal
import sys
import tempfile
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import CancelledError, Future
from concurrent.futures import TimeoutError as FutureTimeout
from datetime import timedelta
from functools import partial
from pathlib import Path
from typing import Protocol, cast

from pydantic import BaseModel, ConfigDict

from artisan.execution.compute.prepared import freeze_runtime_injections
from artisan.execution.exceptions import WorkerExitError
from artisan.execution.local_call import (
    InertLocalCallHandle,
    InertWorkerCall,
    LocalCallHandle,
    LocalCallStartupError,
    _write_private,
)
from artisan.execution.local_profile import LocalWorkerProfile
from artisan.execution.local_worker import LocalAssignmentHandle, LocalAssignmentRequest
from artisan.execution.unit_command_gate import (
    PackedUnitGate,
    PackGateServer,
    RemoteUnitGate,
)
from artisan.execution.worker_reply import execute_call_directory
from artisan.schemas.execution.assignment import SealedDelivery
from artisan.schemas.execution.worker_ownership import OwnershipState, WorkerOwner
from artisan.schemas.orchestration.step_lifecycle import CancellationStatus
from artisan.utils._command_supervisor import CLEANUP_SECONDS
from artisan.utils.command_supervisor import (
    CommandOwnershipError,
    CommandSupervisor,
    ManagedCommand,
    OwnershipOutcome,
    reject_nested_native_scope,
    validate_worker_attachment,
)
from artisan.utils.configuration_secrets import (
    COMMAND_ATTACHMENT_ENV,
    validate_public_env,
)
from artisan.utils.external_tools import redact_values

_OUTPUT_LINES = 20
_OUTPUT_CHARACTERS = 2000


class _UnitEntry(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)
    directory: Path
    attachment: dict[str, str]


class LocalPackStartupError[ResultT](RuntimeError):
    """Keep unit handles and transport evidence after partially started submission."""

    def __init__(
        self,
        handles: tuple[LocalCallHandle[ResultT], ...],
        transport_outcomes: tuple[OwnershipOutcome, ...],
        worker_owners: tuple[WorkerOwner, ...] = (),
    ) -> None:
        super().__init__(
            "Local pack startup failed; affected unit handles are retained"
        )
        self.handles = handles
        self.transport_outcomes = transport_outcomes
        self.worker_owners = worker_owners


class _CallFactory[ResultT](Protocol):
    def __call__(
        self,
        *,
        dispatch: Callable[[LocalCallHandle[ResultT], Path], ResultT],
        worker_owner: WorkerOwner,
        gate: PackedUnitGate,
    ) -> LocalCallHandle[ResultT]: ...


class _LocalPack[ResultT]:
    """Own only the shared transport; each handle owns one unit's commands."""

    def __init__(
        self,
        profile: LocalWorkerProfile,
        factories: Sequence[_CallFactory[ResultT]],
        working_root: Path,
        runtime_env: Mapping[str, str],
        time_limit_seconds: int | None,
    ) -> None:
        self.profile = profile
        self.runtime_env = runtime_env
        self.time_limit_seconds = time_limit_seconds
        self.directory = Path(
            tempfile.mkdtemp(prefix="artisan-pack-", dir=working_root)
        )
        try:
            self.owner = CommandSupervisor.start()
        except BaseException:
            shutil.rmtree(self.directory)
            raise
        self.ready: dict[LocalCallHandle[ResultT], tuple[Path, Future[ResultT]]] = {}
        self.condition = threading.Condition()
        self.cleanup_lock = threading.Lock()
        self.handles: list[LocalCallHandle[ResultT]] = []
        self.failed: BaseException | None = None
        self.outcome: OwnershipOutcome | None = None
        self.current_unit: LocalCallHandle[ResultT] | None = None
        self.unit_timer: threading.Timer | None = None
        self.timed_out = False
        self._thread: threading.Thread | None = None
        self._finished = threading.Event()
        self._stop = threading.Event()
        self.gate_endpoint = str(Path(self.owner.root) / "units.sock")
        try:
            for factory in factories:
                self.handles.append(
                    factory(
                        dispatch=self.dispatch,
                        worker_owner=self,
                        gate=PackedUnitGate(self.gate_endpoint, self.start_unit),
                    )
                )
            self._thread = threading.Thread(target=self.run, name="artisan-local-pack")
            self._thread.start()
        except BaseException as error:
            if isinstance(error, LocalCallStartupError):
                self.handles.append(cast(LocalCallHandle[ResultT], error.handle))
            outcome = self.abort(error, time.monotonic() + CLEANUP_SECONDS)
            outcomes: tuple[OwnershipOutcome, ...] = (outcome,)
            if isinstance(error, CommandOwnershipError):
                outcomes += (error.cleanup_outcome,)
            raise LocalPackStartupError(
                tuple(self.handles), outcomes, (self,)
            ) from error

    def ownership_state(self) -> OwnershipState:
        """Keep the transport pending after individual unit replies arrive."""
        with self.condition:
            if self.outcome is not None and self.outcome.state == "unknown":
                return OwnershipState.UNKNOWN
            if not self._finished.is_set():
                return OwnershipState.PENDING
            return (
                OwnershipState(self.outcome.state)
                if self.outcome is not None
                else OwnershipState.PENDING
            )

    def record_outcome(self, outcome: OwnershipOutcome) -> OwnershipOutcome:
        with self.condition:
            if self.outcome is None or self.outcome.state != "unknown":
                self.outcome = outcome
            return self.outcome

    def request_close(self, deadline: float) -> None:
        """Close the whole worker only when its controller cancels the pack."""
        self._stop.set()
        if self.ownership_state() != OwnershipState.CLOSED:
            self.owner.request_close(deadline)

    def abort(self, error: BaseException, deadline: float) -> OwnershipOutcome:
        """Close owned work within one deadline, retaining unsettled unit handles."""
        self._stop.set()
        failed = False
        for handle in self.handles:
            try:
                failed |= handle.cancel().status == CancellationStatus.UNKNOWN
            except BaseException:
                failed = True
        self.fail_pending(error)
        try:
            self.owner.request_close(deadline)
            outcome = self.owner.finish(deadline)
        except BaseException:
            outcome = OwnershipOutcome("unknown", reason="Pack startup cleanup failed")
        for handle in self.handles:
            try:
                handle.result(timeout=max(0, deadline - time.monotonic()))
            except FutureTimeout:
                break
            except BaseException:
                pass
        running = self._thread is not None and self._thread.ident is not None
        if running and not self._finished.wait(max(0, deadline - time.monotonic())):
            failed = True
        if failed:
            outcome = OwnershipOutcome(
                "unknown", reason="Pack startup cleanup unsettled"
            )
        if outcome.state == "closed" and not running:
            try:
                self.remove_directory()
            except OSError:
                outcome = OwnershipOutcome(
                    "unknown", reason="Pack scratch cleanup failed"
                )
        outcome = self.record_outcome(outcome)
        if not running:
            self._finished.set()
        return outcome

    def remove_directory(self) -> None:
        with self.cleanup_lock:
            if self.directory.exists():
                shutil.rmtree(self.directory)

    def dispatch(self, handle: LocalCallHandle[ResultT], directory: Path) -> ResultT:
        reply: Future[ResultT] = Future()
        with self.condition:
            if self.failed is not None:
                raise self.failed
            self.ready[handle] = directory, reply
            self.condition.notify_all()
        return reply.result()

    def fail_pending(self, error: BaseException) -> None:
        with self.condition:
            self.failed = error
            for _directory, reply in self.ready.values():
                if not reply.done():
                    reply.set_exception(error)
            self.condition.notify_all()

    def start_unit(self, gate: PackedUnitGate) -> None:
        """Time the unit that the worker is about to load."""
        with self.condition:
            if self.timed_out:
                raise CancelledError()
            self.current_unit = next(item for item in self.handles if item.gate is gate)
            self.start_timer(self.current_unit)

    def start_timer(self, handle: LocalCallHandle[ResultT]) -> None:
        self.stop_timer()
        if self.time_limit_seconds is not None:
            self.unit_timer = threading.Timer(
                self.time_limit_seconds, self.time_out, (handle,)
            )
            self.unit_timer.start()

    def stop_timer(self) -> None:
        with self.condition:
            if self.unit_timer is not None:
                self.unit_timer.cancel()

    def time_out(self, handle: LocalCallHandle[ResultT]) -> None:
        """Close a worker whose unit is over the limit, or that outlives its last unit.

        An operation can leave a thread behind that keeps the worker alive after every
        unit has replied. Those units keep their results. A worker that is between two
        units continues, and is checked again if it does not start the next one.
        """
        with self.condition:
            if handle is not self.current_unit:
                return
            self.collect()
            waiting = [
                item
                for item, (_directory, reply) in self.ready.items()
                if not reply.done()
            ]
            if waiting and handle not in waiting:
                self.start_timer(handle)
                return
            self.timed_out = bool(waiting)
        self.owner.request_close(time.monotonic() + CLEANUP_SECONDS)

    def fail_lost_units(self, returncode: int, error_output: str) -> None:
        """Tell each unit without a reply why, and whether its work had begun."""
        cause = (
            f"time_limit exceeded ({timedelta(seconds=self.time_limit_seconds)})"
            if self.timed_out and self.time_limit_seconds is not None
            else _exit_cause(returncode)
        )
        sensitive_values = (
            self.owner.attachment["secret"],
            *(value for handle in self.handles for value in handle.sensitive_values),
        )
        lines = redact_values(error_output, sensitive_values).splitlines()
        output = "\n".join(lines[-_OUTPUT_LINES:])[-_OUTPUT_CHARACTERS:]
        with self.condition:
            for handle, (_directory, reply) in self.ready.items():
                if not reply.done():
                    assert handle.gate is not None
                    reply.set_exception(
                        WorkerExitError(
                            cause, output=output, started=handle.gate.started
                        )
                    )

    def collect(self, _line: str = "") -> None:
        """Read finished replies. After a time-out, a late reply no longer counts."""
        with self.condition:
            if self.timed_out:
                return
            for handle, (directory, reply) in self.ready.items():
                path = directory / "reply.json"
                if reply.done() or not path.exists():
                    continue
                try:
                    reply.set_result(handle._decode_reply(path.read_bytes()))
                except Exception as error:
                    reply.set_exception(error)

    def run(self) -> None:
        process: ManagedCommand | None = None
        gates: PackGateServer | None = None
        try:
            with self.condition:
                while any(
                    handle not in self.ready and not handle.done()
                    for handle in self.handles
                ):
                    self.condition.wait(0.05)
            entries = []
            for handle in self.handles:
                if handle not in self.ready:
                    continue
                directory, reply = self.ready[handle]
                try:
                    handle._check_cancelled()
                except CancelledError as error:
                    reply.set_exception(error)
                    continue
                assert handle.gate is not None
                entries.append(
                    _UnitEntry(directory=directory, attachment=handle.gate.attachment)
                )
            if not entries:
                return
            gates = PackGateServer(
                self.gate_endpoint, [h.gate for h in self.handles if h.gate is not None]
            )
            index = self.directory / "units.json"
            _write_private(
                index,
                json.dumps(
                    [entry.model_dump(mode="json") for entry in entries]
                ).encode(),
            )
            environment = self.profile.environment(
                self.directory / "launcher", self.runtime_env
            )
            command = environment.wrap_command(
                [
                    "python",
                    "-I",
                    "-m",
                    __name__,
                    str(index),
                ]
            )
            variables = environment.prepare_env()
            if self._stop.is_set():
                raise CancelledError()
            process = ManagedCommand(
                self.owner.attachment,
                command,
                variables,
                str(self.directory),
                merged=False,
                external=False,
            )
            _stdout, stderr = process.communicate(
                on_line=self.collect, decode_errors="replace"
            )
            self.collect()
            assert process.returncode is not None
            if not all(reply.done() for _directory, reply in self.ready.values()):
                self.owner.request_close(time.monotonic() + CLEANUP_SECONDS)
                self.fail_lost_units(process.returncode, stderr)
        except BaseException as error:
            self.owner.request_close(time.monotonic() + CLEANUP_SECONDS)
            if process is not None:
                process.interrupt(error)
            self.fail_pending(error)
        finally:
            try:
                try:
                    if gates is not None:
                        gates.close()
                finally:
                    self.stop_timer()
                    self.finish_transport(process)
            finally:
                self.fail_pending(
                    CommandOwnershipError("Packed worker did not complete this unit")
                )
                self._finished.set()

    def finish_transport(self, process: ManagedCommand | None) -> None:
        """Publish closure only after transport collection and scratch removal."""
        failed = False
        try:
            if process is not None:
                process.dispose()
        except BaseException:
            failed = True
        try:
            outcome = self.owner.finish(time.monotonic() + CLEANUP_SECONDS)
            with self.condition:
                if outcome.state == "closed" and (
                    self.outcome is None or self.outcome.state != "unknown"
                ):
                    self.remove_directory()
        except BaseException:
            failed = True
        if failed:
            outcome = OwnershipOutcome(
                "unknown", reason="Pack transport cleanup failed"
            )
        self.record_outcome(outcome)


def _exit_cause(returncode: int) -> str:
    """Name how a worker ended, including a signal that a launcher reports as a code."""
    number = -returncode if returncode < 0 else returncode - 128
    name = signal.Signals(number).name if number in set(signal.Signals) else None
    if returncode < 0:
        return f"worker killed by {name or f'signal {number}'}"
    return f"worker exited with code {returncode}" + (f" ({name})" if name else "")


def launch_local_assignments(
    requests: Sequence[LocalAssignmentRequest],
    *,
    working_root: Path,
    units_per_worker: int,
) -> tuple[LocalAssignmentHandle, ...]:
    """Launch real sequential process packs while retaining separate unit handles.

    Each pack requires identical worker and transport profiles; tool targets may
    differ. A running native Python phase cannot be forcibly cancelled alone in
    a shared interpreter. Its cancellation remains unresolved until it returns.
    A unit that runs past its bindings' time limit closes its whole worker.
    """
    reject_nested_native_scope()
    if units_per_worker < 1 or not working_root.is_absolute():
        msg = "Packing requires a positive size and absolute owned working root"
        raise ValueError(msg)
    if not requests:
        return ()
    groups = [
        requests[index : index + units_per_worker]
        for index in range(0, len(requests), units_per_worker)
    ]
    for group in groups:
        first = group[0].bindings
        if any(
            item.bindings.worker.digest != first.worker.digest
            or item.bindings.compatibility != first.compatibility
            or item.bindings.launcher != first.launcher
            or item.bindings.native_gpu != first.native_gpu
            for item in group
        ):
            msg = "A process pack requires one worker, transport profile and GPU allocation"
            raise ValueError(msg)
    factories: list[
        tuple[LocalWorkerProfile, tuple[_CallFactory[SealedDelivery], ...]]
    ] = []
    for group in groups:
        factories.append(
            (
                group[0].bindings.worker_profile,
                tuple(
                    partial(
                        LocalAssignmentHandle,
                        request,
                        working_root=working_root,
                    )
                    for request in group
                ),
            )
        )
    return cast(
        tuple[LocalAssignmentHandle, ...],
        _launch_packs(
            factories,
            working_root,
            time_limit_seconds=requests[0].bindings.time_limit_seconds,
        ),
    )


def launch_inert_calls(
    calls: Sequence[InertWorkerCall],
    profile: LocalWorkerProfile,
    *,
    working_root: Path,
    runtime_env: Mapping[str, str] | None = None,
    public_runtime_env: tuple[str, ...] = (),
    preserve_working: bool = False,
) -> tuple[InertLocalCallHandle, ...]:
    """Run one ordered pack of inert calls under independent unit owners.

    The profile selects node-local activation. Each trusted call must separately
    verify its admitted provider/scientific software. No installation or live
    payload decoding happens in this launcher. Native Python cannot be forcibly
    cancelled per unit while sharing an interpreter; whole-worker closure is
    available through each handle's retained worker owner.

    Providers may supply selected literal allocation variables. These are launch
    observations, not software identity; import/loader/ownership overrides reject
    before any owner starts. Every value is redacted from replies unless
    ``public_runtime_env`` names it.
    """
    reject_nested_native_scope()
    injections = freeze_runtime_injections(runtime_env or {})
    validate_public_env(injections, public_runtime_env)
    if not working_root.is_absolute():
        msg = "Inert packing requires an absolute owned working root"
        raise ValueError(msg)
    if any(call.header.compatibility != profile.worker.compatibility for call in calls):
        msg = "An inert process pack requires the exact qualified worker compatibility"
        raise ValueError(msg)
    if not calls:
        return ()
    factories: tuple[_CallFactory[bytes], ...] = tuple(
        partial(
            InertLocalCallHandle,
            call,
            profile,
            working_root=working_root,
            runtime_env=injections,
            public_runtime_env=public_runtime_env,
            preserve_working=preserve_working,
        )
        for call in calls
    )
    return cast(
        tuple[InertLocalCallHandle, ...],
        _launch_packs(((profile, factories),), working_root, runtime_env=injections),
    )


def _launch_packs[ResultT](
    groups: Sequence[tuple[LocalWorkerProfile, Sequence[_CallFactory[ResultT]]]],
    working_root: Path,
    *,
    runtime_env: Mapping[str, str] | None = None,
    time_limit_seconds: int | None = None,
) -> tuple[LocalCallHandle[ResultT], ...]:
    working_root.mkdir(parents=True, exist_ok=True)
    packs: list[_LocalPack[ResultT]] = []
    try:
        for profile, factories in groups:
            packs.append(
                _LocalPack(
                    profile,
                    factories,
                    working_root,
                    runtime_env or {},
                    time_limit_seconds,
                )
            )
    except BaseException as error:
        deadline = time.monotonic() + CLEANUP_SECONDS
        outcomes = tuple(pack.abort(error, deadline) for pack in packs)
        handles = tuple(handle for pack in packs for handle in pack.handles)
        owners: tuple[WorkerOwner, ...] = tuple(packs)
        if isinstance(error, LocalPackStartupError):
            outcomes += error.transport_outcomes
            handles += error.handles
            owners += error.worker_owners
        elif isinstance(error, CommandOwnershipError):
            outcomes += (error.cleanup_outcome,)
        raise LocalPackStartupError(handles, outcomes, owners) from error
    return tuple(handle for pack in packs for handle in pack.handles)


def main() -> None:
    """Validate each unit attachment and header before loading its live payload."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("index", type=Path)
    args = parser.parse_args()
    if not all(key in os.environ for key in COMMAND_ATTACHMENT_ENV):
        msg = "Packed worker requires transport ownership"
        raise ValueError(msg)
    validate_worker_attachment()
    entries = [
        _UnitEntry.model_validate(value)
        for value in json.loads(args.index.read_bytes())
    ]
    for entry in entries:
        encoded = execute_call_directory(
            entry.directory, attachment=RemoteUnitGate(entry.attachment)
        )
        temporary = entry.directory / "reply.pending"
        _write_private(temporary, encoded)
        temporary.replace(entry.directory / "reply.json")
        sys.stdout.write("Packed unit completed\n")
        sys.stdout.flush()


if __name__ == "__main__":
    main()
