"""Inert provider calls reuse real packed workers and independent unit ownership."""

from __future__ import annotations

import hashlib
import json
import os
import signal
import sys
import time
from collections.abc import Callable
from concurrent.futures import CancelledError
from contextlib import suppress
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal
from unittest.mock import Mock

import pytest
from fixtures.public_environment import (
    MESSAGE,
    PUBLIC_RUNTIME_ENV,
    REDACTED_MESSAGE,
    RUNTIME_ENV,
)

from artisan.execution.assignment_reply import AssignmentReply, AssignmentReplyContext
from artisan.execution.environments.observed_worker import ObservedWorker
from artisan.execution.exceptions import AssignmentExecutionError
from artisan.execution.local_call import InertLocalCallHandle, InertWorkerCall
from artisan.execution.local_packing import LocalPackStartupError, launch_inert_calls
from artisan.execution.local_profile import LocalWorkerProfile
from artisan.execution.runtime_compatibility import capture_runtime_compatibility
from artisan.execution.worker_bootstrap import serialize_worker_call
from artisan.execution.worker_reply import record_worker_diagnostics
from artisan.schemas.execution.assignment import (
    AssignmentAttempt,
    AssignmentIdentity,
    DeliveryIdentity,
    SealedDelivery,
)
from artisan.schemas.execution.delivery_diagnostics import DeliveryDiagnostics
from artisan.schemas.execution.worker_ownership import OwnershipState
from artisan.schemas.execution.worker_transport import TRANSPORT_PACKAGES
from artisan.schemas.orchestration.step_lifecycle import CancellationStatus
from artisan.utils.command_supervisor import (
    CommandOwnershipError,
    CommandSupervisor,
    strip_internal_attachment,
)
from artisan.utils.configuration_secrets import COMMAND_ATTACHMENT_ENV

type ProbeMode = Literal["success", "science", "native", "command", "public"]


@pytest.fixture
def worker() -> LocalWorkerProfile:
    compatibility = capture_runtime_compatibility(TRANSPORT_PACKAGES)
    executable = Path(sys.executable).absolute()
    with executable.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    observed = ObservedWorker(
        executable,
        Path(sys.prefix),
        Path(sys.base_prefix),
        digest,
        compatibility,
        strip_internal_attachment(os.environ),
    )
    return LocalWorkerProfile(
        observed, Path("/unused/pixi"), Path("/usr/bin/env"), None
    )


def _science_diagnostics(delivery: DeliveryIdentity) -> DeliveryDiagnostics:
    return DeliveryDiagnostics(
        delivery=delivery,
        timestamp_start=datetime.now(UTC),
        seal_digest=None,
        outcome="science",
        cleanup="closed",
        duration_seconds=0.0,
        invocations=(),
        omitted_invocations=0,
        phase="execute",
        call_path=(),
        error="Observed science failure",
    )


def _call(
    worker: LocalWorkerProfile,
    evidence: Path,
    index: int,
    mode: ProbeMode = "success",
) -> InertWorkerCall:
    profile = worker
    attempt = AssignmentAttempt(
        assignment=AssignmentIdentity(step_run_id="a" * 32, unit_index=index),
        attempt=0,
        generation=0,
        recipe_digest="b" * 32,
        software_digest="c" * 64,
        software_cacheable=False,
        input_context_digest="d" * 32,
    )

    failure = _science_diagnostics(DeliveryIdentity.new(attempt))

    def run() -> SealedDelivery:
        from artisan.utils.command_supervisor import managed_invocation
        from artisan.utils.external_tools import run_command

        class ProbeCommandEnvironment:
            cancellation_scope = "process_group"

            def wrap_command(
                self, command: list[str], cwd: str | None = None
            ) -> list[str]:
                return list(command)

            def prepare_env(self) -> dict[str, str]:
                return {"PATH": os.defpath}

        with managed_invocation():
            evidence.mkdir(parents=True, exist_ok=True)
            (evidence / f"unit-{index}.json").write_text(
                json.dumps(
                    {
                        "pid": os.getpid(),
                        "cwd": os.getcwd(),
                        "job_id": os.environ.get("SLURM_JOB_ID"),
                        "literal": os.environ.get("SYNTHETIC_ALLOCATION_VALUE"),
                    }
                )
            )
            if mode == "native":
                deadline = time.monotonic() + 20
                while not (evidence / "release").exists():
                    if time.monotonic() >= deadline:
                        msg = "Probe was not released"
                        raise TimeoutError(msg)
                    time.sleep(0.01)
            elif mode == "command":
                child = (
                    "import os,time; from pathlib import Path; os.setsid(); "
                    f"Path({str(evidence / 'detached-pid')!r}).write_text(str(os.getpid())); "
                    "time.sleep(30)"
                )
                spawn = (
                    f"subprocess.Popen([sys.executable,'-c',{child!r}]); "
                    if sys.platform == "linux"
                    else ""
                )
                run_command(
                    ProbeCommandEnvironment(),
                    [
                        sys.executable,
                        "-c",
                        "import os,subprocess,sys,time; from pathlib import Path; "
                        f"{spawn}"
                        f"Path({str(evidence / 'command-started')!r}).write_text(str(os.getpid())); "
                        "time.sleep(20)",
                    ],
                )
        if mode == "public":
            msg = f"{MESSAGE} and {os.environ[COMMAND_ATTACHMENT_ENV[1]]}"
            raise AssignmentExecutionError(
                msg, phase="execute", delivery=failure.delivery
            )
        if mode == "science":
            msg = f"Expected science failure: {os.environ.get('SYNTHETIC_ALLOCATION_VALUE')}"
            record_worker_diagnostics(failure)
            raise AssignmentExecutionError(
                msg, phase="execute", delivery=failure.delivery
            )
        return SealedDelivery(
            delivery=DeliveryIdentity.new(attempt),
            seal_uri=f"memory://transport-probe/{index}",
            seal_digest="e" * 32,
        )

    assert profile.worker.compatibility is not None
    prepared = serialize_worker_call(run, compatibility=profile.worker.compatibility)
    context = AssignmentReplyContext(
        attempt=attempt,
        payload_sha256=prepared.header.payload_sha256,
        sensitive_values=(),
    )
    return InertWorkerCall(
        prepared.header, prepared.payload, context.model_dump_json().encode()
    )


def _wait_for(predicate: Callable[[], bool]) -> None:
    deadline = time.monotonic() + 15
    while not predicate():
        if time.monotonic() >= deadline:
            pytest.fail("Worker observation did not settle")
        time.sleep(0.01)


def _close(handles: tuple[InertLocalCallHandle, ...], evidence: Path) -> None:
    evidence.mkdir(parents=True, exist_ok=True)
    (evidence / "release").touch()
    owner = handles[0].worker_owner
    assert owner is not None
    owner.request_close(time.monotonic() + 5)
    _wait_for(lambda: owner.ownership_state() != OwnershipState.PENDING)
    for handle in handles:
        with suppress(Exception):
            handle.result(timeout=5)


def test_packed_native_calls_start_only_the_transport_supervisor(
    worker: LocalWorkerProfile, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    owners: list[CommandSupervisor] = []
    start = CommandSupervisor.start

    def counted(*, secret: str | None = None) -> CommandSupervisor:
        owner = start(secret=secret)
        owners.append(owner)
        return owner

    monkeypatch.setattr(CommandSupervisor, "start", counted)
    evidence = tmp_path / "evidence"
    calls = tuple(_call(worker, evidence, index) for index in range(10))
    handles = launch_inert_calls(calls, worker, working_root=tmp_path / "workers")
    try:
        for handle in handles:
            assert AssignmentReply.model_validate_json(
                handle.result(timeout=20)
            ).receipt
        assert len(owners) == 1
        assert (
            len(
                {
                    json.loads(path.read_text())["pid"]
                    for path in evidence.glob("unit-*.json")
                }
            )
            == 1
        )
    finally:
        _close(handles, evidence)


@pytest.mark.parametrize("second", ["success", "science"])
def test_inert_pack_preserves_order_fresh_deliveries_and_one_actual_process(
    worker: LocalWorkerProfile,
    tmp_path: Path,
    second: ProbeMode,
) -> None:
    evidence, scratch = tmp_path / "evidence", tmp_path / "workers"
    calls = (_call(worker, evidence, 0), _call(worker, evidence, 1, second))
    identity = worker.worker.digest
    literal = "literal $HOME ; $(not-executed)"
    handles = launch_inert_calls(
        calls,
        worker,
        working_root=scratch,
        runtime_env={"SLURM_JOB_ID": "12345", "SYNTHETIC_ALLOCATION_VALUE": literal},
    )
    try:
        first = AssignmentReply.model_validate_json(handles[0].result(timeout=15))
        assert first.receipt is not None
        assert first.attempt.assignment.unit_index == 0
        if second == "science":
            with pytest.raises(
                AssignmentExecutionError, match="Expected science"
            ) as error:
                handles[1].result(timeout=15)
            assert literal not in str(error.value)
            assert error.value.delivery is not None
            assert error.value.delivery.attempt.assignment.unit_index == 1
            assert error.value.delivery != first.receipt.delivery
            diagnostics = handles[1].delivery_diagnostics()
            assert diagnostics is not None
            assert diagnostics.delivery == error.value.delivery
            assert diagnostics.error == "Observed science failure"
        else:
            last = AssignmentReply.model_validate_json(handles[1].result(timeout=15))
            assert last.receipt is not None
            assert last.attempt.assignment.unit_index == 1
            assert (
                first.receipt.delivery.delivery_id != last.receipt.delivery.delivery_id
            )
        _wait_for(lambda: handles[0].ownership_state() == OwnershipState.CLOSED)
        records = [
            json.loads((evidence / f"unit-{index}.json").read_text())
            for index in (0, 1)
        ]
        assert records[0]["pid"] == records[1]["pid"] != os.getpid()
        assert all(record["job_id"] == "12345" for record in records)
        assert all(record["literal"] == literal for record in records)
        assert worker.worker.digest == identity
        assert handles[0]._owner is not handles[1]._owner
        assert handles[0].worker_owner is handles[1].worker_owner
        assert not list(scratch.iterdir())
    finally:
        _close(handles, evidence)


@pytest.mark.parametrize("count", [1, 2])
def test_public_variables_stay_readable_in_worker_errors(
    worker: LocalWorkerProfile, tmp_path: Path, count: int
) -> None:
    calls = tuple(
        _call(worker, tmp_path / "evidence", index, "public") for index in range(count)
    )
    handles = launch_inert_calls(
        calls,
        worker,
        working_root=tmp_path / "workers",
        runtime_env=RUNTIME_ENV,
        public_runtime_env=PUBLIC_RUNTIME_ENV,
    )
    try:
        for handle in handles:
            with pytest.raises(AssignmentExecutionError) as error:
                handle.result(timeout=15)
            assert str(error.value) == f"{REDACTED_MESSAGE} and <redacted>"
    finally:
        _close(handles, tmp_path / "evidence")


@pytest.mark.parametrize("names", [("API_TOKEN",), ("MISSING",)])
def test_credential_and_unknown_names_cannot_be_public(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, names: tuple[str, ...]
) -> None:
    monkeypatch.setattr(
        CommandSupervisor, "start", lambda: pytest.fail("Created owner")
    )
    with pytest.raises(ValueError, match="public_env") as error:
        launch_inert_calls(
            (),
            Mock(spec=LocalWorkerProfile),
            working_root=tmp_path,
            runtime_env={"API_TOKEN": "xyz"},
            public_runtime_env=names,
        )
    assert "xyz" not in str(error.value)


def test_inert_call_drops_diagnostics_from_another_attempt(
    worker: LocalWorkerProfile, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    call = _call(worker, tmp_path, 0)
    attempt = AssignmentReplyContext.model_validate_json(call.reply_context).attempt
    other = attempt.model_copy(update={"attempt": 1})
    delivery = DeliveryIdentity.new(other)
    reply = AssignmentReply.failed(
        other,
        AssignmentExecutionError("Other failure", phase="execute", delivery=delivery),
        diagnostics=_science_diagnostics(delivery),
    )
    monkeypatch.setattr(
        InertLocalCallHandle,
        "_launch_worker",
        lambda handle, _: handle._decode_reply(reply.model_dump_json().encode()),
    )
    handle = InertLocalCallHandle(
        call, worker, working_root=tmp_path / "workers", runtime_env={}
    )
    with pytest.raises(ValueError, match="different admitted attempt"):
        handle.result(timeout=15)
    assert handle.delivery_diagnostics() is None


@pytest.mark.parametrize("mode", ["command", "native"])
def test_inert_unit_cancel_keeps_sibling_and_native_unknown(
    worker: LocalWorkerProfile,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    mode: ProbeMode,
) -> None:
    evidence = tmp_path / "evidence"
    handles = launch_inert_calls(
        (_call(worker, evidence, 0, mode), _call(worker, evidence, 1)),
        worker,
        working_root=tmp_path / "workers",
    )
    try:
        marker = evidence / ("command-started" if mode == "command" else "unit-0.json")
        _wait_for(marker.exists)
        child = evidence / "detached-pid"
        if mode == "command" and sys.platform == "linux":
            _wait_for(lambda: child.exists() and bool(child.read_text()))
        if mode == "native":
            monkeypatch.setattr("artisan.execution.local_call.CLEANUP_SECONDS", 0.1)
        assert handles[0].cancel().status == CancellationStatus.REQUESTED
        if mode == "native":
            time.sleep(0.15)
            assert handles[0].cancel().status == CancellationStatus.UNKNOWN
            assert not handles[0].done()
            assert not handles[1].done()
            (evidence / "release").touch()
        with pytest.raises(
            CommandOwnershipError if mode == "native" else CancelledError
        ):
            handles[0].result(timeout=15)
        assert AssignmentReply.model_validate_json(
            handles[1].result(timeout=15)
        ).receipt
        if mode == "native":
            assert handles[0].ownership_state() == OwnershipState.UNKNOWN
        elif sys.platform == "linux":
            with pytest.raises(ProcessLookupError):
                os.kill(int(child.read_text()), 0)
    finally:
        _close(handles, evidence)


def test_worker_death_during_lazy_command_cleans_up_owned_processes(
    worker: LocalWorkerProfile, tmp_path: Path
) -> None:
    evidence = tmp_path / "evidence"
    calls = tuple(
        _call(worker, evidence, i, mode)
        for i, mode in enumerate(("success", "command", "success"))
    )
    handles = launch_inert_calls(calls, worker, working_root=tmp_path / "workers")
    try:
        assert AssignmentReply.model_validate_json(
            handles[0].result(timeout=15)
        ).receipt
        command = evidence / "command-started"
        _wait_for(lambda: command.exists() and bool(command.read_text()))
        command_pid = int(command.read_text())
        if sys.platform == "linux":
            child = evidence / "detached-pid"
            _wait_for(lambda: child.exists() and bool(child.read_text()))
        worker_pid = json.loads((evidence / "unit-1.json").read_text())["pid"]
        os.kill(worker_pid, signal.SIGKILL)
        for handle in handles[1:]:
            with pytest.raises((CommandOwnershipError, RuntimeError)):
                handle.result(timeout=15)
        owner = handles[0].worker_owner
        assert owner is not None
        _wait_for(lambda: owner.ownership_state() != OwnershipState.PENDING)
        assert owner.ownership_state() == OwnershipState.CLOSED
        assert not (evidence / "unit-2.json").exists()
        with pytest.raises(ProcessLookupError):
            os.kill(command_pid, 0)
        if sys.platform == "linux":
            with pytest.raises(ProcessLookupError):
                os.kill(int(child.read_text()), 0)
    finally:
        _close(handles, evidence)


def test_inert_pack_rejects_mismatched_header_before_allocating_owners(
    worker: LocalWorkerProfile,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    call = _call(worker, tmp_path, 0)
    changed = call.header.compatibility.model_copy(update={"python_version": "3.12.99"})
    call = InertWorkerCall(
        call.header.model_copy(update={"compatibility": changed}),
        call.payload,
        call.reply_context,
    )
    monkeypatch.setattr(
        CommandSupervisor, "start", lambda: pytest.fail("Created owner")
    )
    with pytest.raises(ValueError, match="exact qualified worker"):
        launch_inert_calls((call,), worker, working_root=tmp_path)


def test_inert_pack_retains_zero_handle_transport_owner_on_startup_failure(
    worker: LocalWorkerProfile,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    call = _call(worker, tmp_path, 0)

    def fail(*args: object, **kwargs: object) -> InertLocalCallHandle:
        msg = "Unit constructor failed"
        raise RuntimeError(msg)

    monkeypatch.setattr("artisan.execution.local_packing.InertLocalCallHandle", fail)
    scratch = tmp_path / "workers"
    with pytest.raises(LocalPackStartupError) as caught:
        launch_inert_calls((call,), worker, working_root=scratch)
    assert caught.value.handles == ()
    assert len(caught.value.worker_owners) == 1
    assert caught.value.worker_owners[0].ownership_state() == OwnershipState.CLOSED
    assert not list(scratch.iterdir())


@pytest.mark.parametrize(
    "injections",
    [
        {"PATH": "/unqualified"},
        {"PYTHONPATH": "/unqualified"},
        {"LD_PRELOAD": "/unqualified.so"},
        {COMMAND_ATTACHMENT_ENV[0]: "foreign-owner"},
        {"SLURM_JOB_ID": "invalid\0value"},
    ],
)
def test_inert_allocation_injections_reject_controls_before_starting_owners(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, injections: dict[str, str]
) -> None:
    monkeypatch.setattr(
        CommandSupervisor, "start", lambda: pytest.fail("Created owner")
    )
    with pytest.raises(ValueError, match="Runtime injections"):
        launch_inert_calls(
            (),
            Mock(spec=LocalWorkerProfile),
            working_root=tmp_path,
            runtime_env=injections,
        )
