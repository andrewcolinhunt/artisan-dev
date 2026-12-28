"""Let one process write to a store at a time, and name it to any other."""

from __future__ import annotations

import errno
import fcntl
import json
import logging
import os
import socket
import threading
import time
import weakref
from contextlib import suppress
from datetime import UTC, datetime
from typing import Literal

from fsspec import AbstractFileSystem

from artisan.errors import StoreInUseError

WRITER_LOCK_PATH = "_artisan/writer.lock"
_LOCKING_UNSUPPORTED = {
    errno.EINVAL,
    errno.ENOLCK,
    errno.ENOSYS,
    errno.ENOTSUP,
    errno.EOPNOTSUPP,
}
_NAMING_SECONDS = 0.1

logger = logging.getLogger(__name__)


class StoreWriter:
    """One run's or command's share of this process's access to write a store.

    All writers of one store in a process share its lock file, and share the
    thread locks that keep their commits apart. Another process can write once
    every writer here is released or garbage collected, or this process ends.
    """

    def __init__(self, hold: _StoreHold, name: str) -> None:
        self.commit_lock = hold.commit_lock
        self.journal_lock = hold.journal_lock
        self._hold = weakref.ref(hold)
        hold.name(id(self), name)
        self._release = weakref.finalize(self, hold.remove, id(self))

    def rename(self, name: str) -> None:
        """Change what a refused process is told about this writer."""
        hold = self._hold()
        if hold is not None and not self.released:
            hold.name(id(self), name)

    @property
    def released(self) -> bool:
        """Whether this writer has given up its share."""
        return not self._release.alive

    @property
    def lock_held(self) -> bool:
        """Whether this process holds the OS file lock on the store."""
        hold = self._hold()
        return (
            hold is not None and hold.locked and hold.close.alive and not self.released
        )

    def release(self) -> None:
        """Give up this share. Releasing again has no effect."""
        self._release()


def open_store_writer(
    delta_root: str, name: str, *, fs: AbstractFileSystem
) -> StoreWriter:
    """Take or share this process's access to write an existing local store.

    A filesystem that rejects ``flock`` gives a warning and no protection.

    Args:
        delta_root: Root of a store that already has its manifest.
        name: The run or command, as another process should read it.
        fs: Local filesystem that holds the store.

    Raises:
        StoreInUseError: If another process is writing to the store.
    """
    path = os.path.realpath(str(fs._strip_protocol(delta_root)))
    path = os.path.join(path, *WRITER_LOCK_PATH.split("/"))
    with _GUARD:
        hold = _find_hold(path)
        if hold is None:
            descriptor, locked = _open_locked(path)
            hold = _StoreHold(descriptor, locked=locked)
            _HOLDS[hold.identity] = hold
        return StoreWriter(hold, name)


class _StoreHold:
    """This process's lock on one store, which lasts as long as its writers."""

    def __init__(self, descriptor: int, *, locked: bool) -> None:
        self.commit_lock = threading.RLock()
        self.journal_lock = threading.RLock()
        self.locked = locked
        self._descriptor = descriptor
        self.close = weakref.finalize(self, os.close, descriptor)
        self.identity = _file_identity(os.fstat(descriptor))
        self._writers: dict[int, dict[str, str]] = {}

    def name(self, writer: int, name: str) -> None:
        with _GUARD:
            started = datetime.now(UTC).isoformat(timespec="seconds")
            self._writers.setdefault(writer, {"since": started})["name"] = name
            self._write_holder()

    def remove(self, writer: int) -> None:
        """Forget a writer without waiting, because garbage collection calls this."""
        self._writers.pop(writer)
        if _GUARD.acquire(blocking=False):
            try:
                self._write_holder()
            finally:
                _GUARD.release()

    def _write_holder(self) -> None:
        """Describe the current writers in the lock file's only line.

        The text is only for messages, so a failure to write it changes nothing.
        """
        if not self.close.alive:
            return
        holder = {
            "host": socket.gethostname(),
            "process": os.getpid(),
            "writers": list(self._writers.values()),
        }
        line = json.dumps(holder).encode() + b"\n" if self._writers else b""
        with suppress(OSError):
            os.pwrite(self._descriptor, line, 0)
            os.ftruncate(self._descriptor, len(line))


_GUARD = threading.RLock()
_HOLDS: weakref.WeakValueDictionary[tuple[int, int], _StoreHold] = (
    weakref.WeakValueDictionary()
)
_warned: set[str] = set()


def _find_hold(path: str) -> _StoreHold | None:
    """Find this process's hold by file identity, so a recreated store is new."""
    try:
        return _HOLDS.get(_file_identity(os.stat(path)))
    except FileNotFoundError:
        return None


def _file_identity(status: os.stat_result) -> tuple[int, int]:
    return status.st_dev, status.st_ino


def _open_locked(path: str) -> tuple[int, bool]:
    descriptor = os.open(path, os.O_RDWR | os.O_CREAT, 0o666)
    try:
        outcome = _try_lock(descriptor, path)
        if outcome == "busy":
            # The holder writes its name just after it takes the lock.
            time.sleep(_NAMING_SECONDS)
            outcome = _try_lock(descriptor, path)
            if outcome == "busy":
                raise StoreInUseError(_describe_holder(descriptor))
    except BaseException:
        os.close(descriptor)
        raise
    return descriptor, outcome == "locked"


def _try_lock(descriptor: int, path: str) -> Literal["locked", "busy", "unsupported"]:
    try:
        fcntl.flock(descriptor, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        return "busy"
    except OSError as error:
        if error.errno not in _LOCKING_UNSUPPORTED:
            raise
        if path not in _warned:
            _warned.add(path)
            logger.warning(
                "The filesystem of %s does not support file locks (%s). Artisan "
                "cannot stop a second process from writing to this store, which "
                "can damage it. Make sure that only one process writes at a time.",
                os.path.dirname(os.path.dirname(path)),
                error.strerror,
            )
        return "unsupported"
    return "locked"


def _describe_holder(descriptor: int) -> str:
    advice = "Wait for it to finish, or stop it first."
    try:
        holder = json.loads(os.pread(descriptor, 1 << 20, 0).partition(b"\n")[0])
        names = ", ".join(writer["name"] for writer in holder["writers"])
        since = datetime.fromisoformat(
            min(writer["since"] for writer in holder["writers"])
        )
        process, host = holder["process"], holder["host"]
    except (OSError, ValueError, KeyError, TypeError):
        return f"This store is being written by another process. {advice}"
    return (
        f"This store is being written by {names} (process {process} on {host!r}, "
        f"since {since:%Y-%m-%d %H:%M:%S} UTC). {advice}"
    )


def _drop_parent_holds() -> None:
    """Close a forked child's copies, which would outlive the parent's lock."""
    for hold in list(_HOLDS.values()):
        hold.close()
    _HOLDS.clear()
    _GUARD.release()


os.register_at_fork(
    before=_GUARD.acquire,
    after_in_parent=_GUARD.release,
    after_in_child=_drop_parent_holds,
)
