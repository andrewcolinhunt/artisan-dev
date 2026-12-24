"""Entries in use stay locked, and last use survives file timestamp resets."""

from __future__ import annotations

import errno
import fcntl
import os
import subprocess
import sys
import time
from pathlib import Path
from unittest.mock import patch

import pytest

from artisan.execution.environments.cache_entries import (
    TRASH,
    discard_entry,
    read_last_use,
    use_entry,
    use_file,
)


@pytest.fixture
def entry(tmp_path: Path) -> Path:
    result = tmp_path / "targets" / ("a" * 64)
    result.mkdir(parents=True)
    return result


def _is_held(entry: Path) -> bool:
    with use_file(entry).open("rb") as stream:
        try:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return True
        return False


def _last_use(entry: Path) -> int | None:
    with use_file(entry).open("rb") as stream:
        return read_last_use(stream.fileno())


def test_use_entry_blocks_exclusive_lock_and_records_time(entry: Path) -> None:
    before = int(time.time())
    use_entry(entry)

    assert _is_held(entry)
    recorded = _last_use(entry)
    assert recorded is not None
    assert before <= recorded <= time.time()


def test_use_entry_repeated_updates_time_without_reopening(entry: Path) -> None:
    use_entry(entry)
    use_file(entry).write_text("0000000001\n")
    with patch.object(os, "open", side_effect=AssertionError("reopened")):
        use_entry(entry)

    recorded = _last_use(entry)
    assert recorded is not None
    assert recorded > 1


def test_last_use_ignores_file_timestamps(entry: Path) -> None:
    use_entry(entry)
    os.utime(use_file(entry), (315532800, 315532800))

    recorded = _last_use(entry)
    assert recorded is not None
    assert time.time() - recorded < 60


@pytest.mark.parametrize("content", ["", "soon\n"])
def test_read_last_use_rejects_unreadable_text(entry: Path, content: str) -> None:
    use_file(entry).write_text(content)
    assert _last_use(entry) is None


def test_process_exit_releases_entry(entry: Path) -> None:
    program = (
        "import sys; from pathlib import Path; "
        "from artisan.execution.environments.cache_entries import use_entry; "
        "use_entry(Path(sys.argv[1])); print('held', flush=True); sys.stdin.read()"
    )
    with subprocess.Popen(
        [sys.executable, "-c", program, str(entry)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    ) as process:
        assert process.stdout is not None
        assert process.stdout.readline() == "held\n"
        assert _is_held(entry)
        process.kill()
        process.wait(timeout=10)
    assert not _is_held(entry)


@pytest.mark.parametrize("error", [errno.EROFS, errno.EACCES])
def test_use_entry_locks_a_cache_it_cannot_write(entry: Path, error: int) -> None:
    use_file(entry).write_text("0000000001\n")
    original = os.open

    def read_only(path: Path, flags: int, mode: int = 0o777) -> int:
        if flags & os.O_ACCMODE != os.O_RDONLY:
            raise OSError(error, os.strerror(error), str(path))
        return original(path, flags, mode)

    with patch.object(os, "open", read_only):
        use_entry(entry)

    assert _is_held(entry)
    assert _last_use(entry) == 1


def test_discard_entry_leaves_nothing_under_the_entry_name(entry: Path) -> None:
    (entry / "nested").mkdir()
    (entry / "nested/file").write_text("content")
    discard_entry(entry)

    assert not entry.exists()
    assert list((entry.parent.parent / TRASH).iterdir()) == []


def test_interrupted_discard_keeps_partial_entry_out_of_the_cache(entry: Path) -> None:
    (entry / "file").write_text("content")
    with (
        patch("shutil.rmtree", side_effect=KeyboardInterrupt),
        pytest.raises(KeyboardInterrupt),
    ):
        discard_entry(entry)

    assert not entry.exists()
    assert len(list((entry.parent.parent / TRASH).iterdir())) == 1
