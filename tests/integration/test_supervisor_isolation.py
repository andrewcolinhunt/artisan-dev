"""End-to-end supervision isolation: nested Docker teardown and packed handshakes."""

from __future__ import annotations

import hashlib
import json
import os
import signal
import subprocess
import sys
import time
from collections.abc import Callable
from concurrent.futures import CancelledError
from contextlib import suppress
from functools import partial
from pathlib import Path
from typing import Literal

import pytest

from artisan.execution.assignment_reply import AssignmentReply, AssignmentReplyContext
from artisan.execution.environments.observed_worker import ObservedWorker
from artisan.execution.exceptions import WorkerExitError
from artisan.execution.local_call import InertLocalCallHandle, InertWorkerCall
from artisan.execution.local_packing import _launch_packs, launch_inert_calls
from artisan.execution.local_profile import LocalWorkerProfile
from artisan.execution.runtime_compatibility import capture_runtime_compatibility
from artisan.execution.worker_bootstrap import serialize_worker_call
from artisan.schemas.execution.assignment import (
    AssignmentAttempt,
    AssignmentIdentity,
    DeliveryIdentity,
    SealedDelivery,
)
from artisan.schemas.execution.worker_ownership import OwnershipState
from artisan.schemas.execution.worker_transport import TRANSPORT_PACKAGES
from artisan.schemas.orchestration.step_lifecycle import CancellationStatus

pytestmark = pytest.mark.integration

_CONTAINER_TREE = """
trap '' TERM
(trap '' TERM; while :; do echo tick >> /evidence/writes; sleep 0.05; done) &
hostname > /evidence/identity
while :; do sleep 1; done
"""

_NESTED_DOCKER_WORKER = r"""
import os, sys
from pathlib import Path
from artisan.utils.external_tools import run_command


class _DockerProbe:
    cancellation_scope = "external"
    env: dict[str, str] = {}
    public_env: tuple[str, ...] = ()

    def __init__(self, image: str, root: str) -> None:
        self.image = image
        self.root = root

    def prepare_env(self) -> dict[str, str]:
        return {
            key: value
            for key, value in os.environ.items()
            if key in {"PATH", "HOME"} or key.startswith("DOCKER_")
        }

    def wrap_command(self, command: list[str], cwd: str | None = None) -> list[str]:
        argv, _ = self.prepare_container_argv(command, cwd)
        return argv

    def prepare_container_argv(
        self, command: list[str], cwd: str | None = None
    ) -> tuple[list[str], list[str]]:
        payload = [
            "--pull=never",
            "--network=none",
            "--mount",
            f"type=bind,source={self.root},target=/evidence",
            self.image,
            *command,
        ]
        return ["docker", "run", "--rm", *payload], ["docker", "create", *payload]


image, root, tree = sys.argv[1], sys.argv[2], sys.argv[3]
run_command(_DockerProbe(image, root), ["sh", "-c", tree])
"""

_NESTED_DOCKER_CONTROLLER = r"""
import os, sys
from artisan.utils.external_tools import run_command


class _WorkerEnv:
    cancellation_scope = "process_group"
    env: dict[str, str] = {}
    public_env: tuple[str, ...] = ()

    def wrap_command(self, command: list[str], cwd: str | None = None) -> list[str]:
        return list(command)

    def prepare_env(self) -> dict[str, str]:
        return dict(os.environ)


worker_code, image, root, tree = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4]
run_command(
    _WorkerEnv(),
    [sys.executable, "-c", worker_code, image, root, tree],
)
"""


def _docker_env() -> dict[str, str]:
    return {
        key: value
        for key, value in os.environ.items()
        if key in {"PATH", "HOME"} or key.startswith("DOCKER_")
    }


def _docker(*args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["docker", *args],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
        env=_docker_env(),
    )


def _wait_for(predicate: Callable[[], bool], *, timeout: float = 15.0) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() >= deadline:
            pytest.fail("Condition did not settle before timeout")
        time.sleep(0.02)


@pytest.mark.skipif(
    sys.platform != "linux", reason="Linux nested controller SIGKILL Docker teardown"
)
def test_controller_sigkill_removes_nested_docker_container(
    docker_image: str, tmp_path: Path
) -> None:
    """SIGKILLing a controller terminates and removes a worker's Docker container."""
    evidence = tmp_path / "evidence"
    evidence.mkdir()
    evidence.chmod(0o777)

    controller = subprocess.Popen(
        [
            sys.executable,
            "-c",
            _NESTED_DOCKER_CONTROLLER,
            _NESTED_DOCKER_WORKER,
            docker_image,
            str(evidence),
            _CONTAINER_TREE,
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=dict(os.environ),
    )
    container_id: str | None = None
    try:
        marker = evidence / "identity"
        _wait_for(lambda: marker.exists() and bool(marker.read_text().strip()))
        inspected = _docker("inspect", marker.read_text().strip())
        assert inspected.returncode == 0, inspected.stderr
        container_id = json.loads(inspected.stdout)[0]["Id"]
        assert len(container_id) == 64

        os.kill(controller.pid, signal.SIGKILL)
        assert controller.wait(timeout=5) == -signal.SIGKILL

        def _container_removed() -> bool:
            check = _docker("inspect", container_id)
            return check.returncode != 0 and "no such object" in check.stderr.lower()

        _wait_for(_container_removed, timeout=15.0)
        writes = (evidence / "writes").read_bytes()
        time.sleep(0.2)
        assert (evidence / "writes").read_bytes() == writes
    finally:
        if controller.returncode is None:
            controller.kill()
            controller.wait(timeout=5)
        for stream in (controller.stdout, controller.stderr):
            if stream is not None:
                stream.close()
        if container_id is not None:
            _docker("rm", "--force", "--volumes", container_id)


@pytest.fixture
def observed_profile() -> LocalWorkerProfile:
    compatibility = capture_runtime_compatibility(TRANSPORT_PACKAGES)
    executable = Path(sys.executable).absolute()
    with executable.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    env = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith("_ARTISAN_COMMAND_")
    }
    observed = ObservedWorker(
        executable,
        Path(sys.prefix),
        Path(sys.base_prefix),
        digest,
        compatibility,
        env,
    )
    return LocalWorkerProfile(
        observed, Path("/unused/pixi"), Path("/usr/bin/env"), None
    )


type UnitAction = Literal["fast", "sleep", "crash", "command"]


def _make_unit_call(
    profile: LocalWorkerProfile,
    evidence: Path,
    index: int,
    action: UnitAction = "fast",
    *,
    seconds: float = 0.0,
) -> InertWorkerCall:
    attempt = AssignmentAttempt(
        assignment=AssignmentIdentity(step_run_id="b" * 32, unit_index=index),
        attempt=0,
        generation=0,
        recipe_digest="c" * 32,
        software_digest="d" * 64,
        software_cacheable=False,
        input_context_digest="e" * 32,
    )

    def run() -> SealedDelivery:
        from artisan.utils.command_supervisor import managed_invocation
        from artisan.utils.external_tools import run_command

        class _DirectEnv:
            cancellation_scope = "process_group"
            public_env: tuple[str, ...] = ()

            def __init__(self) -> None:
                self.env: dict[str, str] = {}

            def wrap_command(
                self, command: list[str], cwd: str | None = None
            ) -> list[str]:
                return list(command)

            def prepare_env(self) -> dict[str, str]:
                return {"PATH": os.defpath}

        with managed_invocation():
            evidence.mkdir(parents=True, exist_ok=True)
            (evidence / f"started-{index}.json").write_text(
                json.dumps({"pid": os.getpid(), "unit": index})
            )
            if action == "sleep":
                time.sleep(seconds)
            elif action == "crash":
                sys.stderr.write(f"fatal crash in unit {index}\n")
                sys.stderr.flush()
                os._exit(9)
            elif action == "command":
                child_code = (
                    "import os, pathlib, signal, time; os.setsid(); "
                    "signal.alarm(30); "
                    f"pathlib.Path({str(evidence / f'detached-{index}.pid')!r}).write_text(str(os.getpid())); "
                    "time.sleep(25)"
                )
                spawn = (
                    f"subprocess.Popen([sys.executable, '-c', {child_code!r}]); "
                    if sys.platform == "linux"
                    else ""
                )
                run_command(
                    _DirectEnv(),
                    [
                        sys.executable,
                        "-c",
                        "import os, pathlib, signal, subprocess, sys, time; "
                        "signal.alarm(30); "
                        f"{spawn}"
                        f"pathlib.Path({str(evidence / f'cmd-{index}.pid')!r}).write_text(str(os.getpid())); "
                        "time.sleep(25)",
                    ],
                )
        return SealedDelivery(
            delivery=DeliveryIdentity.new(attempt),
            seal_uri=f"memory://packed-unit/{index}",
            seal_digest="f" * 32,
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


def _close_pack(handles: tuple[InertLocalCallHandle, ...]) -> None:
    if not handles:
        return
    owner = handles[0].worker_owner
    if owner is not None:
        owner.request_close(time.monotonic() + 5)
        _wait_for(lambda: owner.ownership_state() != OwnershipState.PENDING)
    for handle in handles:
        with suppress(Exception):
            handle.result(timeout=5)


def test_packed_worker_per_unit_time_limit_allows_pack_and_kills_slow_unit(
    observed_profile: LocalWorkerProfile, tmp_path: Path
) -> None:
    """time_limit_seconds resets per unit and attributes timeout only to the started unit."""
    # Case 1: 3 units x 0.9s = 2.7s > 2s limit, each unit < 2s -> all succeed in one PID.
    ev_ok = tmp_path / "ok"
    ok_calls = tuple(
        _make_unit_call(observed_profile, ev_ok, i, "sleep", seconds=0.9)
        for i in range(3)
    )
    ok_factories = tuple(
        partial(
            InertLocalCallHandle,
            call,
            observed_profile,
            working_root=tmp_path / "w_ok",
            runtime_env={},
        )
        for call in ok_calls
    )
    ok_handles = _launch_packs(
        ((observed_profile, ok_factories),),
        tmp_path / "w_ok",
        time_limit_seconds=2,
    )
    try:
        for handle in ok_handles:
            reply = AssignmentReply.model_validate_json(handle.result(timeout=15))
            assert reply.receipt is not None
        pids = {
            json.loads((ev_ok / f"started-{i}.json").read_text())["pid"]
            for i in range(3)
        }
        assert len(pids) == 1
    finally:
        _close_pack(ok_handles)  # type: ignore[arg-type]

    # Case 2: unit 1 exceeds 2s limit -> unit 0 succeeds, unit 1 started=True, unit 2 started=False.
    ev_slow = tmp_path / "slow"
    slow_calls = (
        _make_unit_call(observed_profile, ev_slow, 0, "fast"),
        _make_unit_call(observed_profile, ev_slow, 1, "sleep", seconds=15.0),
        _make_unit_call(observed_profile, ev_slow, 2, "fast"),
    )
    slow_factories = tuple(
        partial(
            InertLocalCallHandle,
            call,
            observed_profile,
            working_root=tmp_path / "w_slow",
            runtime_env={},
        )
        for call in slow_calls
    )
    slow_handles = _launch_packs(
        ((observed_profile, slow_factories),),
        tmp_path / "w_slow",
        time_limit_seconds=2,
    )
    try:
        assert (
            AssignmentReply.model_validate_json(
                slow_handles[0].result(timeout=15)
            ).receipt
            is not None
        )
        with pytest.raises(WorkerExitError) as err1:
            slow_handles[1].result(timeout=15)
        assert err1.value.started is True
        assert "time_limit exceeded" in str(err1.value)

        with pytest.raises(WorkerExitError) as err2:
            slow_handles[2].result(timeout=15)
        assert err2.value.started is False
        assert not (ev_slow / "started-2.json").exists()
    finally:
        _close_pack(slow_handles)  # type: ignore[arg-type]


def test_packed_worker_crash_attributes_started_vs_unstarted_units(
    observed_profile: LocalWorkerProfile, tmp_path: Path
) -> None:
    """Worker crash during unit 1 marks unit 1 started=True and queued unit 2 started=False."""
    evidence = tmp_path / "crash"
    calls = (
        _make_unit_call(observed_profile, evidence, 0, "fast"),
        _make_unit_call(observed_profile, evidence, 1, "crash"),
        _make_unit_call(observed_profile, evidence, 2, "fast"),
    )
    handles = launch_inert_calls(calls, observed_profile, working_root=tmp_path / "w")
    try:
        assert (
            AssignmentReply.model_validate_json(handles[0].result(timeout=15)).receipt
            is not None
        )
        with pytest.raises(WorkerExitError) as err1:
            handles[1].result(timeout=15)
        assert err1.value.started is True
        assert "code 9" in str(err1.value)

        with pytest.raises(WorkerExitError) as err2:
            handles[2].result(timeout=15)
        assert err2.value.started is False
        assert not (evidence / "started-2.json").exists()
    finally:
        _close_pack(handles)


def test_packed_worker_mid_pack_unit_cancellation(
    observed_profile: LocalWorkerProfile, tmp_path: Path
) -> None:
    """Cancelling queued and running units skips/stops them while the remaining unit completes."""
    evidence = tmp_path / "cancel"
    calls = (
        _make_unit_call(observed_profile, evidence, 0, "command"),
        _make_unit_call(observed_profile, evidence, 1, "fast"),
        _make_unit_call(observed_profile, evidence, 2, "fast"),
    )
    handles = launch_inert_calls(calls, observed_profile, working_root=tmp_path / "w")
    try:
        cmd_pid_file = evidence / "cmd-0.pid"
        _wait_for(lambda: cmd_pid_file.exists() and bool(cmd_pid_file.read_text()))
        cmd_pid = int(cmd_pid_file.read_text())
        detached_pid: int | None = None
        if sys.platform == "linux":
            detached_file = evidence / "detached-0.pid"
            _wait_for(
                lambda: detached_file.exists() and bool(detached_file.read_text())
            )
            detached_pid = int(detached_file.read_text())

        # Cancel queued unit 1 before unit 0 finishes, then cancel running unit 0.
        assert handles[1].cancel().status in {
            CancellationStatus.REQUESTED,
            CancellationStatus.CONFIRMED,
        }
        assert handles[0].cancel().status == CancellationStatus.REQUESTED

        with pytest.raises(CancelledError):
            handles[0].result(timeout=15)
        with pytest.raises(CancelledError):
            handles[1].result(timeout=15)
        assert (
            AssignmentReply.model_validate_json(handles[2].result(timeout=15)).receipt
            is not None
        )

        assert not (evidence / "started-1.json").exists()
        pid0 = json.loads((evidence / "started-0.json").read_text())["pid"]
        pid2 = json.loads((evidence / "started-2.json").read_text())["pid"]
        assert pid0 == pid2

        with pytest.raises(ProcessLookupError):
            os.kill(cmd_pid, 0)
        if detached_pid is not None:
            with pytest.raises(ProcessLookupError):
                os.kill(detached_pid, 0)
    finally:
        _close_pack(handles)
