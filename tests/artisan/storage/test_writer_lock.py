"""The writer lock keeps a second process out and never outlives its process."""

from __future__ import annotations

import errno
import fcntl
import gc
import json
import logging
import multiprocessing
import os
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager, suppress
from pathlib import Path

import pytest
from fixtures.competing_writer import is_locked
from fsspec.implementations.local import LocalFileSystem

from artisan.errors import (
    IncompatibleStoreError,
    StoreIntegrityError,
    StoreInUseError,
)
from artisan.storage.core.store_format import initialize_retained_store
from artisan.storage.io import retained_store
from artisan.storage.io.retained_store import (
    create_retained_store,
    open_configured_store,
    open_retained_store,
)
from artisan.storage.io.writer_lock import WRITER_LOCK_PATH, open_store_writer

FS = LocalFileSystem()

_HOLD = """
import sys
from fsspec.implementations.local import LocalFileSystem
from artisan.storage.io.writer_lock import open_store_writer
writer = open_store_writer(sys.argv[1], "run 'other'", fs=LocalFileSystem())
print("held", flush=True)
sys.stdin.readline()
writer.release()
print("released", flush=True)
sys.stdin.readline()
"""


@pytest.fixture
def root(tmp_path: Path) -> str:
    store = str(tmp_path / "delta")
    initialize_retained_store(store, FS)
    return store


@contextmanager
def _other_process(root: str) -> Iterator[subprocess.Popen[str]]:
    process = subprocess.Popen(
        [sys.executable, "-c", _HOLD, root],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert process.stdout is not None
        assert process.stdout.readline() == "held\n"
        yield process
    finally:
        process.kill()
        process.communicate()


def _is_locked(root: str) -> bool:
    return is_locked(Path(root).parent)


def _holder(root: str) -> dict:
    return json.loads((Path(root) / WRITER_LOCK_PATH).read_text())


def test_second_process_is_refused_with_the_first_one_named(root: str) -> None:
    with _other_process(root) as other:
        with pytest.raises(StoreInUseError) as refused:
            open_store_writer(root, "run 'mine'", fs=FS)
        assert "run 'other'" in str(refused.value)
        assert f"process {other.pid} on {socket.gethostname()!r}" in str(refused.value)
        assert f"since {_holder(root)['writers'][0]['since'][:10]}" in str(
            refused.value
        )
        assert refused.value.code == "store_in_use"

        other.communicate("\n\n")
        open_store_writer(root, "run 'mine'", fs=FS).release()


def test_lock_of_a_killed_process_needs_no_removal(root: str) -> None:
    with _other_process(root) as other:
        other.send_signal(signal.SIGKILL)
        other.wait()
        assert _holder(root)["process"] == other.pid
        writer = open_store_writer(root, "run 'mine'", fs=FS)
    assert _holder(root)["process"] == os.getpid()
    writer.release()


def test_unreadable_holder_is_still_refused(root: str) -> None:
    with _other_process(root):
        (Path(root) / WRITER_LOCK_PATH).write_text("{")
        with pytest.raises(StoreInUseError, match="by another process"):
            open_store_writer(root, "run 'mine'", fs=FS)


def test_writers_in_one_process_share_the_lock_until_the_last_is_released(
    root: str, tmp_path: Path
) -> None:
    alias = tmp_path / "alias"
    alias.symlink_to(root)
    first = open_store_writer(root, "run 'a'", fs=FS)
    second = open_store_writer(str(alias), "run 'b'", fs=FS)
    assert first.commit_lock is second.commit_lock
    assert first.journal_lock is second.journal_lock

    first.release()
    first.release()
    first.rename("run 'late'")
    second.rename("run 'c'")
    assert [writer["name"] for writer in _holder(root)["writers"]] == ["run 'c'"]
    assert _is_locked(root)

    second.release()
    assert not _is_locked(root)
    assert (Path(root) / WRITER_LOCK_PATH).read_bytes() == b""


def test_collected_writer_releases_the_lock(root: str) -> None:
    committer = open_configured_store(_created(root), writer="run 'a'")
    assert _is_locked(root)
    del committer
    gc.collect()
    assert not _is_locked(root)


def test_store_recreated_at_the_same_path_gets_its_own_lock(root: str) -> None:
    abandoned = open_store_writer(root, "run 'a'", fs=FS)
    shutil.rmtree(root)
    initialize_retained_store(root, FS)
    current = open_store_writer(root, "run 'b'", fs=FS)
    assert _is_locked(root)
    abandoned.release()
    assert _is_locked(root)
    current.release()


@pytest.mark.parametrize("start", ["fork", "spawn", "subprocess", "forkserver"])
def test_children_do_not_keep_the_lock(root: str, start: str) -> None:
    writer = open_store_writer(root, "run 'a'", fs=FS)
    child: subprocess.Popen[bytes] | multiprocessing.process.BaseProcess
    if start == "subprocess":
        child = subprocess.Popen(["sleep", "60"])
    else:
        child = multiprocessing.get_context(start).Process(target=signal.pause)
        child.start()
    try:
        assert _is_locked(root)
        writer.release()
        # A forked child drops its copy as soon as it runs.
        deadline = time.monotonic() + 10
        while _is_locked(root):
            assert time.monotonic() < deadline
            time.sleep(0.01)
    finally:
        child.kill()
        child.wait() if isinstance(child, subprocess.Popen) else child.join()


def test_forked_child_leaves_the_parents_lock_and_name_in_place(root: str) -> None:
    writer = open_store_writer(root, "run 'a'", fs=FS)
    assert writer.lock_held
    child = os.fork()
    if child == 0:
        with suppress(BaseException):
            if writer.lock_held:
                os._exit(2)
            writer.release()
            try:
                open_store_writer(root, "run 'child'", fs=FS)
            except StoreInUseError:
                os._exit(0)
        os._exit(1)
    assert os.waitpid(child, 0)[1] == 0
    assert writer.lock_held
    assert _is_locked(root)
    assert _holder(root)["writers"][0]["name"] == "run 'a'"
    writer.release()


def test_filesystem_without_locks_warns_once_and_continues(
    root: str, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    def reject(*_args: object) -> None:
        raise OSError(errno.ENOLCK, os.strerror(errno.ENOLCK))

    monkeypatch.setattr(fcntl, "flock", reject)
    with caplog.at_level(logging.WARNING, logger="artisan"):
        for name in ("run 'a'", "run 'b'"):
            open_store_writer(root, name, fs=FS).release()
    assert [record.levelname for record in caplog.records] == ["WARNING"]
    assert "does not support file locks" in caplog.text


def test_unexpected_lock_error_is_raised(
    root: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    def fail(*_args: object) -> None:
        raise OSError(errno.EIO, os.strerror(errno.EIO))

    monkeypatch.setattr(fcntl, "flock", fail)
    with pytest.raises(OSError, match=os.strerror(errno.EIO)):
        open_store_writer(root, "run 'a'", fs=FS)


def _created(root: str) -> str:
    create_retained_store(root, f"{root}-files", fs=FS).close()
    return root


def test_readers_ignore_the_lock(root: str) -> None:
    _created(root)
    with _other_process(root):
        before = (Path(root) / WRITER_LOCK_PATH).read_bytes()
        assert open_configured_store(root).writer is None
        assert (Path(root) / WRITER_LOCK_PATH).read_bytes() == before


def test_reader_does_not_create_the_lock_file(root: str) -> None:
    _created(root)
    (Path(root) / WRITER_LOCK_PATH).unlink()
    open_configured_store(root)
    assert not (Path(root) / WRITER_LOCK_PATH).exists()


@pytest.mark.parametrize("opener", [create_retained_store, open_retained_store])
def test_failed_open_releases_the_lock(
    root: str, opener: Callable[..., object], monkeypatch: pytest.MonkeyPatch
) -> None:
    def reject(*_args: object) -> None:
        msg = "damaged table"
        raise StoreIntegrityError(msg)

    _created(root)
    monkeypatch.setattr(retained_store, "_validate_table_schema", reject)
    with pytest.raises(StoreIntegrityError, match="damaged table") as failure:
        opener(root, f"{root}-files", fs=FS, writer="run 'a'")
    assert failure.traceback
    assert not _is_locked(root)


def test_two_processes_create_one_store(tmp_path: Path) -> None:
    """Every process either gets the complete store or is refused by name."""
    script = """
import sys
from pathlib import Path
from fsspec.implementations.local import LocalFileSystem
from artisan.errors import StoreInUseError
from artisan.storage.io.retained_store import create_retained_store
root = sys.argv[1]
print("ready", flush=True)
sys.stdin.readline()
try:
    committer = create_retained_store(
        root, root + "-files", fs=LocalFileSystem(), writer=f"run {sys.argv[2]!r}"
    )
except StoreInUseError as error:
    print(error, flush=True)
else:
    print("created", flush=True)
sys.stdin.readline()
"""
    root = str(tmp_path / "delta")
    processes = [
        subprocess.Popen(
            [sys.executable, "-c", script, root, name],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        for name in ("one", "two", "three")
    ]
    try:
        for process in processes:
            assert process.stdout.readline() == "ready\n"
        for process in processes:
            process.stdin.write("\n")
            process.stdin.flush()
        said = [process.stdout.readline() for process in processes]
    finally:
        errors = [process.communicate()[1] for process in processes]
    assert said.count("created\n") == 1, (said, errors)
    winner = ("one", "two", "three")[said.index("created\n")]
    refusals = [line for line in said if line != "created\n"]
    assert all(f"written by run '{winner}'" in line for line in refusals), said
    open_configured_store(root)


def test_creator_accepts_a_manifest_that_is_still_being_written(
    tmp_path: Path,
) -> None:
    folder = tmp_path / "delta/_artisan"
    folder.mkdir(parents=True)
    (folder / f"store.json.tmp-{'0' * 32}").write_text("{")
    initialize_retained_store(str(tmp_path / "delta"), FS)
    assert (folder / "store.json").exists()


def test_store_that_lost_its_manifest_is_still_rejected(tmp_path: Path) -> None:
    folder = tmp_path / "delta/_artisan"
    (folder / "step-admissions").mkdir(parents=True)
    with pytest.raises(IncompatibleStoreError, match="nonempty"):
        initialize_retained_store(str(tmp_path / "delta"), FS)


def test_threads_open_one_store_at_the_same_time(root: str) -> None:
    committers = []
    failures = []

    def create() -> None:
        try:
            committers.append(create_retained_store(root, f"{root}-files", fs=FS))
        except Exception as error:
            failures.append(error)

    threads = [threading.Thread(target=create) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert failures == []
    assert len({id(committer._lock) for committer in committers}) == 1
    for committer in committers:
        assert committer.holds_writer_lock
        committer.close()
        assert not committer.holds_writer_lock
    assert not _is_locked(root)


def test_lock_held_reports_whether_os_lock_was_acquired(
    root: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    writer = open_store_writer(root, "run 'locked'", fs=FS)
    assert writer.lock_held
    writer.release()
    assert not writer.lock_held

    def reject(*_args: object) -> None:
        raise OSError(errno.ENOLCK, os.strerror(errno.ENOLCK))

    monkeypatch.setattr(fcntl, "flock", reject)
    unlocked = open_store_writer(root, "run 'no-flock'", fs=FS)
    assert not unlocked.lock_held
    unlocked.release()
    assert not unlocked.lock_held
