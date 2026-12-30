"""In-memory mock of modal.Volume(version=2) shared by Modal unit tests."""

from __future__ import annotations

import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import BinaryIO


class InMemoryVolume:
    """In-memory mock of modal.Volume(version=2) for deterministic unit tests."""

    def __init__(
        self,
        object_id: str = "vo-ephemeral-test",
        *,
        on_read: Callable[[str], None] | None = None,
        on_upload: Callable[[str], None] | None = None,
    ) -> None:
        self.object_id = object_id
        self.files: dict[str, bytes] = {}
        self.upload_batches: list[list[str]] = []
        self.removed_paths: list[tuple[str, bool]] = []
        self.entered = False
        self.exited = False
        self.removed_before_exit: list[tuple[str, bool]] = []
        self._lock = threading.RLock()
        self._on_read = on_read
        self._on_upload = on_upload

    def __enter__(self) -> InMemoryVolume:
        self.entered = True
        return self

    def __exit__(self, *_exc: object) -> None:
        self.exited = True

    @staticmethod
    def _normalize(path: str) -> str:
        cleaned = "/" + path.lstrip("/")
        if cleaned != "/" and cleaned.endswith("/"):
            cleaned = cleaned.rstrip("/")
        return cleaned

    @contextmanager
    def batch_upload(self, *, force: bool = False) -> Iterator[object]:
        staged: list[tuple[str, bytes]] = []

        class _Batch:
            def put_file(_self, local_path: str, remote_path: str) -> None:
                remote = self._normalize(remote_path)
                if self._on_upload is not None:
                    self._on_upload(remote)
                staged.append((remote, Path(local_path).read_bytes()))

        yield _Batch()
        with self._lock:
            seen_in_batch: set[str] = set()
            for remote, _data in staged:
                if not force and (remote in self.files or remote in seen_in_batch):
                    msg = f"Destination path already exists in volume: {remote}"
                    raise FileExistsError(msg)
                seen_in_batch.add(remote)
            batch_paths: list[str] = []
            for remote, data in staged:
                self.files[remote] = data
                batch_paths.append(remote)
            self.upload_batches.append(batch_paths)

    def read_file_into_fileobj(self, path: str, fileobj: BinaryIO) -> int:
        remote = self._normalize(path)
        if self._on_read is not None:
            self._on_read(remote)
        with self._lock:
            if remote not in self.files:
                raise FileNotFoundError(remote)
            data = self.files[remote]
        fileobj.write(data)
        return len(data)

    def listdir(self, path: str, *, recursive: bool = False) -> list[SimpleNamespace]:
        remote = self._normalize(path)
        prefix = "/" if remote == "/" else remote + "/"
        with self._lock:
            entries: list[SimpleNamespace] = []
            seen_dirs: set[str] = set()
            for key, data in sorted(self.files.items()):
                if not key.startswith(prefix):
                    continue
                rel = key[len(prefix) :]
                if "/" in rel and not recursive:
                    top_dir = prefix + rel.split("/", 1)[0]
                    if top_dir not in seen_dirs:
                        seen_dirs.add(top_dir)
                        entries.append(
                            SimpleNamespace(
                                path=top_dir.lstrip("/"), type=2, mtime=0, size=0
                            )
                        )
                    continue
                entries.append(
                    SimpleNamespace(
                        path=key.lstrip("/"), type=1, mtime=0, size=len(data)
                    )
                )
            return entries

    def remove_file(self, path: str, *, recursive: bool = False) -> None:
        remote = self._normalize(path)
        with self._lock:
            self.removed_paths.append((remote, recursive))
            if not self.exited:
                self.removed_before_exit.append((remote, recursive))
            if remote in self.files:
                del self.files[remote]
                return
            prefix = remote + "/"
            matching = [key for key in self.files if key.startswith(prefix)]
            if not matching:
                raise FileNotFoundError(remote)
            if not recursive:
                msg = f"Cannot remove directory without recursive=True: {remote}"
                raise IsADirectoryError(msg)
            for key in matching:
                del self.files[key]
