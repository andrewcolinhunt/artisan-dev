"""Locate managed environment cache entries and keep the ones in use.

An entry is one content-addressed directory. Two files sit beside it:
``.<key>.lock`` serializes preparation, and ``.<key>.used`` records the time of
last use and stays share-locked by every process using the entry. Neither file is
ever deleted, because two processes could then lock different files under one name.
"""

from __future__ import annotations

import errno
import fcntl
import os
import shutil
import threading
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

DEPENDENCY_ENTRIES = "deps"
TARGET_ENTRIES = "targets"
SIF_ENTRIES = "sif-images"
WHEEL_ENTRIES = "wheels"
PACKAGE_STAT_ENTRIES = "package-stat"
TRASH = "trash"

_USED_FORMAT = "{:010d}\n"
_HELD_LOCK = threading.Lock()
_HELD: dict[Path, int] = {}


def use_file(entry: Path) -> Path:
    """Return the file holding one entry's last use and its shared use lock."""
    return entry.with_name(f".{entry.name}.used")


def use_entry(entry: Path) -> None:
    """Record a use and keep cleanup away from an entry until this process exits.

    Take this before checking that an entry is complete. Cleanup could otherwise
    remove the entry between the check and its first use. In a cache this process
    cannot write, the entry is still locked but its use time stays unchanged.
    """
    with _HELD_LOCK:
        descriptor = _HELD.get(entry)
        if descriptor is None:
            descriptor = _open_use_file(use_file(entry))
            if descriptor is None:
                return
            try:
                fcntl.flock(descriptor, fcntl.LOCK_SH)
            except OSError:
                os.close(descriptor)
                raise
            _HELD[entry] = descriptor
        if fcntl.fcntl(descriptor, fcntl.F_GETFL) & os.O_ACCMODE == os.O_RDWR:
            record_use(descriptor)


def record_use(descriptor: int) -> None:
    """Write the current time as text, which survives file timestamp resets."""
    os.pwrite(descriptor, _USED_FORMAT.format(int(time.time())).encode(), 0)


def read_last_use(descriptor: int) -> int | None:
    """Return the recorded use in epoch seconds, or None when it is unreadable."""
    try:
        return int(os.pread(descriptor, 64, 0).decode("ascii"))
    except ValueError:
        return None


@contextmanager
def new_entry(entry: Path) -> Iterator[None]:
    """Build an entry from nothing, replacing what an interrupted attempt left.

    Call this only while holding the entry's preparation lock.
    """
    if entry.exists():
        discard_entry(entry)
    try:
        yield
    except Exception:
        if entry.exists():
            discard_entry(entry)
        raise


def move_to_trash(entry: Path) -> Path:
    """Take an entry out of the cache in one step and return where it went."""
    trash = entry.parent.parent / TRASH
    trash.mkdir(exist_ok=True)
    return entry.rename(trash / f"{entry.name}-{uuid.uuid4().hex}")


def delete_from_trash(path: Path) -> None:
    """Delete a trashed entry, even while another process is deleting it too."""
    shutil.rmtree(path, onexc=_ignore_missing)


def discard_entry(entry: Path) -> None:
    """Remove an entry without ever leaving a partial one under its own name."""
    delete_from_trash(move_to_trash(entry))


def _ignore_missing(_function: object, _path: str, error: BaseException) -> None:
    if not isinstance(error, FileNotFoundError):
        raise error


def _open_use_file(path: Path) -> int | None:
    try:
        return os.open(path, os.O_RDWR | os.O_CREAT, 0o666)
    except FileNotFoundError:
        return None
    except OSError as error:
        if not isinstance(error, PermissionError) and error.errno != errno.EROFS:
            raise
    try:
        return os.open(path, os.O_RDONLY)
    except FileNotFoundError:
        return None
