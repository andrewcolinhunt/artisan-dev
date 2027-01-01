"""Ownership transitions used by sequential packed worker units."""

from __future__ import annotations

import os
import socket
import sys
import threading
import time
from concurrent.futures import CancelledError
from pathlib import Path
from unittest.mock import Mock

import pytest

from artisan.execution.environments.observed_worker import observe_current_worker
from artisan.execution.local_assignment import PreparedLocalBindings
from artisan.execution.local_packing import (
    _exit_cause,
    _iter_json_lines,
    _send_json_line,
)
from artisan.execution.local_pool import (
    _close_workers_parallel,
    _LocalWorkerPool,
    _PooledLocalWorker,
    _WorkerPoolKey,
)
from artisan.schemas.execution.gpu import GPUDriverIdentity, NativeGPUAllocation
from artisan.schemas.execution.worker_ownership import OwnershipState
from artisan.schemas.execution.worker_transport import (
    TRANSPORT_PACKAGES,
    DistributionMetadata,
)
from artisan.utils.command_supervisor import (
    CLEANUP_SECONDS,
    CommandOwnershipError,
    CommandScope,
    ManagedProcess,
    OwnershipOutcome,
    attached_worker_unit,
    check_command_scope,
    managed_invocation,
)


def test_attached_units_cover_joined_threads_and_restore_scope() -> None:
    scopes = [CommandScope(), CommandScope()]
    observed: list[CommandScope] = []
    try:
        for scope in scopes:
            with attached_worker_unit(scope):
                with (
                    pytest.raises(CommandOwnershipError, match="already active"),
                    attached_worker_unit(scope),
                ):
                    pytest.fail("Nested packed unit entered")
                with managed_invocation():

                    def joined(selected: CommandScope = scope) -> None:
                        check_command_scope()
                        observed.append(selected)

                    thread = threading.Thread(target=joined)
                    thread.start()
                    thread.join(timeout=5)
                    assert not thread.is_alive()
            assert scope.finish(time.monotonic() + 10).state == "closed"
        assert observed == scopes
        with managed_invocation():
            check_command_scope()
    finally:
        for scope in scopes:
            scope.request_close(time.monotonic() + 10)
            scope.finish(time.monotonic() + 10)


def test_cancelled_and_closed_unit_scope_rejects_before_body() -> None:
    cancelled_scope = CommandScope()
    cancelled_scope.request_close(time.monotonic() + 10)
    with pytest.raises(CancelledError), attached_worker_unit(cancelled_scope):
        pytest.fail("Cancelled unit reached live payload loading")
    assert cancelled_scope.finish(time.monotonic() + 10).state == "closed"

    closed_scope = CommandScope()
    assert closed_scope.finish(time.monotonic() + 10).state == "closed"
    with pytest.raises(CommandOwnershipError), attached_worker_unit(closed_scope):
        pytest.fail("Closed unit reached live payload loading")


@pytest.mark.parametrize(
    ("returncode", "cause"),
    [
        (0, "worker exited with code 0"),
        (7, "worker exited with code 7"),
        (-9, "worker killed by SIGKILL"),
        (-99, "worker killed by signal 99"),
        (139, "worker exited with code 139 (SIGSEGV)"),
        (255, "worker exited with code 255"),
    ],
)
def test_exit_cause_names_the_code_or_signal(returncode: int, cause: str) -> None:
    assert _exit_cause(returncode) == cause


def test_managed_process_communicate_bounds_capture_and_filters_stderr_lines(
    tmp_path: Path,
) -> None:
    stderr_lines: list[str] = []
    script = (
        "import sys; "
        "sys.stdout.write('A' * 140000 + '\\n' + 'B' * 140000); "
        "sys.stdout.flush(); "
        "sys.stderr.write('err-line-1\\n'); "
        "sys.stderr.write('Z' * 140000 + '\\n'); "
        "sys.stderr.write('err-tail\\n'); "
        "sys.stderr.flush()"
    )
    scope = CommandScope()
    process = ManagedProcess(
        [sys.executable, "-I", "-c", script],
        dict(os.environ),
        str(tmp_path),
        merged=False,
        external=False,
        scope=scope,
    )
    try:
        stdout, stderr = process.communicate(
            on_stderr_line=stderr_lines.append,
            decode_errors="replace",
            max_capture_bytes=4096,
        )
    finally:
        process.dispose()
        scope.finish(time.monotonic() + CLEANUP_SECONDS)

    assert len(stdout) == 4096
    assert stdout == "B" * 4096
    assert len(stderr) <= 4096
    assert stderr.endswith("err-tail\n")
    assert all("A" not in line and "B" not in line for line in stderr_lines)
    assert stderr_lines[0] == "err-line-1\n"
    assert stderr_lines[-1] == "err-tail\n"
    assert max(len(line) for line in stderr_lines) <= 4096


def test_pool_key_normalizes_compatibility_packages_but_isolates_profiles(
    tmp_path: Path,
) -> None:
    worker_a = observe_current_worker(TRANSPORT_PACKAGES)
    extra_pkg = DistributionMetadata(name="pytest", version="9.0.0")
    compat_b = worker_a.compatibility.model_copy(
        update={
            "packages": tuple(
                sorted(
                    (*worker_a.compatibility.packages, extra_pkg), key=lambda p: p.name
                )
            )
        }
    )
    worker_b = observe_current_worker(TRANSPORT_PACKAGES)
    worker_b = type(worker_b)(
        worker_b.executable,
        worker_b.prefix,
        worker_b.base_prefix,
        compat_b,
        worker_b.environment,
        extra_sys_path=worker_b.extra_sys_path,
    )
    bindings_a = PreparedLocalBindings(
        worker=worker_a,
        tools=(),
        pixi=Path("/bin/true"),
        system_env=Path("/usr/bin/env"),
        launcher=None,
    )
    bindings_b = PreparedLocalBindings(
        worker=worker_b,
        tools=(),
        pixi=Path("/bin/true"),
        system_env=Path("/usr/bin/env"),
        launcher=None,
    )
    key_a = _WorkerPoolKey.from_bindings(bindings_a, working_root=tmp_path)
    key_b = _WorkerPoolKey.from_bindings(bindings_b, working_root=tmp_path)
    assert key_a == key_b

    bindings_app = PreparedLocalBindings(
        worker=worker_a,
        tools=(),
        pixi=Path("/bin/true"),
        system_env=Path("/usr/bin/env"),
        launcher=None,
        application_modules=("my_app",),
    )
    assert _WorkerPoolKey.from_bindings(bindings_app, working_root=tmp_path) != key_a

    gpu_a = NativeGPUAllocation(
        devices=("GPU-00000000-0000-0000-0000-000000000001",),
        driver=GPUDriverIdentity(
            driver_version="550.0", device_models=("NVIDIA H100",)
        ),
    )
    bindings_gpu = PreparedLocalBindings(
        worker=worker_a,
        tools=(),
        pixi=Path("/bin/true"),
        system_env=Path("/usr/bin/env"),
        launcher=None,
        native_gpu=gpu_a,
    )
    assert _WorkerPoolKey.from_bindings(bindings_gpu, working_root=tmp_path) != key_a


def test_pool_worker_fast_cancel_before_run_skips_execution(tmp_path: Path) -> None:
    ctrl_sock, worker_sock = socket.socketpair()
    os.set_inheritable(worker_sock.fileno(), True)
    scope = CommandScope()
    send_lock = threading.Lock()
    try:
        process = ManagedProcess(
            [
                sys.executable,
                "-I",
                "-m",
                "artisan.execution.local_packing",
                "--pool",
                str(tmp_path),
                "--control-fd",
                str(worker_sock.fileno()),
            ],
            dict(os.environ),
            str(tmp_path),
            merged=False,
            external=False,
            scope=scope,
            extra_fds=(worker_sock.fileno(),),
        )
    finally:
        worker_sock.close()

    try:
        messages = _iter_json_lines(ctrl_sock)
        ready = next(messages)
        assert ready["ready"] is True
        # Cancel sequence 1 BEFORE enqueueing run 1 to exercise cancelled_seqs.
        assert _send_json_line(ctrl_sock, send_lock, {"cancel": 1, "timeout": 5.0})
        # Give control reader a brief moment to record cancelled_seqs before run arrives.
        time.sleep(0.05)
        missing_dir = tmp_path / "never_opened"
        assert _send_json_line(
            ctrl_sock, send_lock, {"run": 1, "directory": str(missing_dir)}
        )
        done = next(messages)
        assert done == {
            "done": 1,
            "state": "closed",
            "cancelled": True,
            "kind": "cancelled",
        }
        process.communicate(decode_errors="replace")
        assert process.returncode == 0
    finally:
        ctrl_sock.close()
        process.dispose()
        assert scope.finish(time.monotonic() + CLEANUP_SECONDS).state == "closed"


def test_pool_gpu_overlap_evicts_idle_worker_synchronously_before_spawn(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    gpu_1 = NativeGPUAllocation(
        devices=("GPU-00000000-0000-0000-0000-000000000001",),
        driver=GPUDriverIdentity(
            driver_version="550.0", device_models=("NVIDIA H100",)
        ),
    )
    gpu_overlap = NativeGPUAllocation(
        devices=(
            "GPU-00000000-0000-0000-0000-000000000001",
            "GPU-00000000-0000-0000-0000-000000000002",
        ),
        driver=GPUDriverIdentity(
            driver_version="550.0", device_models=("NVIDIA H100",)
        ),
    )
    events: list[str] = []

    class _FakeWorker:
        def __init__(self, key: _WorkerPoolKey, *_args: object) -> None:
            events.append(
                f"spawn:{len(key.native_gpu.devices) if key.native_gpu else 0}"
            )
            self.key = key
            self.idle_since = 0.0
            self._proc_done = threading.Event()
            self._alive = True

        def wait_ready(self, stop_event: object = None) -> None:
            return None

        def is_alive(self) -> bool:
            return self._alive

        def mark_idle(self) -> None:
            self.idle_since = time.monotonic()

        def begin_shutdown(self) -> None:
            self._alive = False
            events.append("shutdown_old")
            self._proc_done.set()

        def request_kill(self, deadline: float) -> None:
            self._alive = False

        def finish_close(
            self, deadline: float, *, cancelled: bool = False
        ) -> OwnershipOutcome:
            events.append("closed_old")
            return OwnershipOutcome("closed")

    monkeypatch.setattr("artisan.execution.local_pool._PooledLocalWorker", _FakeWorker)
    pool = _LocalWorkerPool()
    worker = observe_current_worker(TRANSPORT_PACKAGES)
    bindings_1 = PreparedLocalBindings(
        worker=worker,
        tools=(),
        pixi=Path("/bin/true"),
        system_env=Path("/usr/bin/env"),
        launcher=None,
        native_gpu=gpu_1,
    )
    bindings_2 = PreparedLocalBindings(
        worker=worker,
        tools=(),
        pixi=Path("/bin/true"),
        system_env=Path("/usr/bin/env"),
        launcher=None,
        native_gpu=gpu_overlap,
    )
    key_1 = _WorkerPoolKey.from_bindings(bindings_1, working_root=tmp_path)
    key_2 = _WorkerPoolKey.from_bindings(bindings_2, working_root=tmp_path)

    w1, reused = pool.acquire(key_1, bindings_1.worker_profile, tmp_path)
    assert not reused
    pool.release(w1)
    w2, reused = pool.acquire(key_2, bindings_2.worker_profile, tmp_path)
    assert not reused
    assert events == ["spawn:1", "shutdown_old", "closed_old", "spawn:2"]
    pool.release(w2)
    assert pool.close() == OwnershipState.CLOSED


def test_parallel_shutdown_closes_four_slow_workers_concurrently() -> None:
    class _SlowWorker:
        def __init__(self) -> None:
            self._proc_done = threading.Event()
            self._timer: threading.Timer | None = None

        def begin_shutdown(self) -> None:
            self._timer = threading.Timer(1.5, self._proc_done.set)
            self._timer.start()

        def request_kill(self, deadline: float) -> None:
            self._proc_done.set()

        def finish_close(
            self, deadline: float, *, cancelled: bool = False
        ) -> OwnershipOutcome:
            if self._timer is not None:
                self._timer.join(timeout=5.0)
            return OwnershipOutcome("closed")

    workers: list[_PooledLocalWorker] = [Mock(wraps=_SlowWorker()) for _ in range(4)]
    for item in workers:
        item._proc_done = item._mock_wraps._proc_done  # type: ignore[attr-defined]
    started = time.monotonic()
    outcome = _close_workers_parallel(workers, time.monotonic() + CLEANUP_SECONDS)
    elapsed = time.monotonic() - started
    assert outcome.state == "closed"
    assert elapsed < 3.5, f"Expected parallel shutdown < 3.5s, got {elapsed:.2f}s"


def test_pooled_lease_retries_once_when_reused_worker_dies_before_started(
    tmp_path: Path,
) -> None:
    from artisan.execution.local_pool import _PooledPackLease

    class _DyingReusedWorker:
        def __init__(self) -> None:
            self._events: list[dict[str, object]] = []
            self._eof = False
            self._wake = None
            self.returncode = -9

        def set_wake(self, wake: object) -> None:
            self._wake = wake

        def reset_stderr_tail(self) -> None:
            pass

        def next_call_seq(self) -> int:
            return 1

        def send(self, _msg: dict[str, object]) -> bool:
            self._eof = True
            return True

        def pop_events(self) -> list[dict[str, object]]:
            return []

        def is_eof(self) -> bool:
            return self._eof

        def stderr_text(self) -> str:
            return "killed before start"

    class _HealthyFreshWorker:
        def __init__(self) -> None:
            self._events: list[dict[str, object]] = []
            self._eof = False
            self._wake = None
            self.returncode = 0

        def set_wake(self, wake: object) -> None:
            self._wake = wake

        def reset_stderr_tail(self) -> None:
            pass

        def next_call_seq(self) -> int:
            return 1

        def send(self, msg: dict[str, object]) -> bool:
            directory = Path(str(msg["directory"]))
            (directory / "reply.json").write_bytes(b"ok-reply")
            self._events.extend(
                [
                    {"started": 1},
                    {
                        "done": 1,
                        "state": "closed",
                        "cancelled": False,
                        "kind": "success",
                    },
                ]
            )
            return True

        def pop_events(self) -> list[dict[str, object]]:
            items = list(self._events)
            self._events.clear()
            return items

        def is_eof(self) -> bool:
            return self._eof

        def stderr_text(self) -> str:
            return ""

    reused_worker = _DyingReusedWorker()
    fresh_worker = _HealthyFreshWorker()
    acquire_calls = 0
    released: list[object] = []
    evicted: list[object] = []

    class _StubPool:
        def acquire(self, *_args: object, **_kwargs: object) -> tuple[object, bool]:
            nonlocal acquire_calls
            acquire_calls += 1
            if acquire_calls == 1:
                return reused_worker, True
            return fresh_worker, False

        def evict_leased(
            self, worker: object, *_args: object, **_kwargs: object
        ) -> OwnershipOutcome:
            evicted.append(worker)
            return OwnershipOutcome("closed")

        def release(self, worker: object) -> None:
            released.append(worker)

    call_dir = tmp_path / "unit0"
    call_dir.mkdir()
    handle = Mock()
    handle.done.return_value = False
    handle.sensitive_values = ()
    handle._check_cancelled.return_value = None
    handle._decode_reply.side_effect = lambda data: data.decode("utf-8")

    def _factory(*, dispatch, worker_owner, unit_owner):
        handle._owner = unit_owner
        threading.Thread(target=lambda: dispatch(handle, call_dir), daemon=True).start()
        return handle

    lease: _PooledPackLease[str] = _PooledPackLease(
        _StubPool(),  # type: ignore[arg-type]
        Mock(),
        Mock(),
        (_factory,),
        tmp_path,
        None,
    )
    assert lease._finished.wait(timeout=5.0)
    assert acquire_calls == 2
    assert evicted == [reused_worker]
    assert released == [fresh_worker]
    assert lease.ownership_state() == OwnershipState.CLOSED
    assert lease.ready[handle][1].result(timeout=1.0) == "ok-reply"
