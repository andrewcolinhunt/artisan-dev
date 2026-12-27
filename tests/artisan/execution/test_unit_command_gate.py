"""Admission and cleanup under competing first-command requests."""

from __future__ import annotations

import secrets
import threading
import time
from concurrent.futures import CancelledError, ThreadPoolExecutor
from pathlib import Path

import pytest

from artisan.execution.unit_command_gate import (
    PackedUnitGate,
    PackGateServer,
    RemoteUnitGate,
)
from artisan.utils.command_supervisor import CommandOwnershipError, CommandSupervisor


def test_foreign_gate_and_cancelled_unit_cannot_activate_owner(tmp_path: Path) -> None:
    endpoint = str(tmp_path / "u.sock")
    gate = PackedUnitGate(endpoint, lambda _gate: None)
    server = PackGateServer(endpoint, [gate])
    try:
        client = RemoteUnitGate(gate.attachment)
        client.check()
        foreign = RemoteUnitGate({**gate.attachment, "secret": secrets.token_hex(32)})
        with pytest.raises(CommandOwnershipError):
            foreign.check()
        with pytest.raises(CommandOwnershipError):
            foreign.activate()
        gate.request_close(time.monotonic() + 5)
        with pytest.raises(CancelledError):
            client.check()
        with pytest.raises(CancelledError):
            client.activate()
        assert gate.owner is None
        assert gate.finish(time.monotonic() + 5).state == "closed"
    finally:
        server.close()


def test_concurrent_first_command_activates_exactly_one_owner(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    endpoint = str(tmp_path / "u.sock")
    gate = PackedUnitGate(endpoint, lambda _gate: None)
    count = 0
    start = CommandSupervisor.start
    barrier = threading.Barrier(2)

    def counted(*, secret: str) -> CommandSupervisor:
        nonlocal count
        count += 1
        return start(secret=secret)

    def activate() -> dict[str, str]:
        barrier.wait(timeout=5)
        return gate.activate()

    monkeypatch.setattr(CommandSupervisor, "start", counted)
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            first, second = [pool.submit(activate) for _ in range(2)]
            assert first.result(timeout=10) == second.result(timeout=10)
        assert count == 1
    finally:
        assert gate.finish(time.monotonic() + 5).state == "closed"
