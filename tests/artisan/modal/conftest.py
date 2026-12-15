"""Synthetic canonical image bindings and mocked transfer volumes for Modal unit tests."""

from __future__ import annotations

import hashlib
import json
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import BinaryIO

import pytest


@pytest.fixture(autouse=True)
def _isolate_modal_credentials(
    request: pytest.FixtureRequest,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Prevent offline Modal tests from reading live cloud credentials."""
    if request.node.get_closest_marker("modal") is not None:
        return
    monkeypatch.delenv("MODAL_TOKEN_ID", raising=False)
    monkeypatch.delenv("MODAL_TOKEN_SECRET", raising=False)
    monkeypatch.delenv("MODAL_PROFILE", raising=False)
    monkeypatch.setenv("MODAL_CONFIG_PATH", str(tmp_path / "no-modal.toml"))


from artisan.modal import transport, unit_worker
from artisan.modal.bindings import (
    ImageEnvironment,
    ImageLayout,
    ImageStartup,
    ModalFunctionRuntime,
    ModalRuntimePayload,
    PreparedModalImage,
)
from artisan.modal.preparation import BASE_IMAGE
from artisan.modal.transport import ModalCall
from artisan.orchestration.runner_api import (
    AssignmentAttempt,
    AssignmentReplyContext,
    Environment,
    EnvironmentSource,
    LocalLauncherIdentity,
    PreparedCommandWitness,
    PreparedNativeEnvironment,
    RuntimeCompatibility,
    WorkerTransportHeader,
)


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


@pytest.fixture
def prepared(tmp_path: Path) -> tuple[PreparedModalImage, Environment, Environment]:
    manifest = tmp_path / "pixi.toml"
    manifest.write_text(
        '[workspace]\nname="example"\nplatforms=["linux-64"]\n[environments]\nworker=[]\ntool=[]\nother=[]\n'
    )
    lock = tmp_path / "pixi.lock"
    lock.write_text(
        json.dumps(
            {
                "version": 7,
                "environments": {
                    name: {"packages": {"linux-64": []}}
                    for name in ("worker", "tool", "other")
                },
                "packages": [],
            }
        )
    )
    environments = tuple(
        sorted(
            (
                ImageEnvironment(
                    source=EnvironmentSource.model_validate(
                        {
                            "manifest_name": "pixi.toml",
                            "name": name,
                            "files": [
                                {
                                    "path": path.name,
                                    "sha256": hashlib.sha256(
                                        path.read_bytes()
                                    ).hexdigest(),
                                }
                                for path in (lock, manifest)
                            ],
                        }
                    ),
                    is_worker=(name == "worker"),
                )
                for name in ("worker", "tool")
            ),
            key=lambda item: item.source.digest,
        )
    )
    worker = next(item for item in environments if item.source.name == "worker")
    layout = ImageLayout(
        worker_source=worker.source.digest,
        environments=environments,
        pixi_sha256="a" * 64,
        worker_entrypoint_sha256="f" * 64,
        witness=PreparedCommandWitness(
            executable=Path("/opt/artisan/command-witness"),
            architecture="x86_64",
            source_sha256="1" * 64,
            binary_sha256="2" * 64,
            recipe_sha256="3" * 64,
            builder_digest="4" * 64,
            compiler_version="gcc 13.0.0",
            compiler_files=(),
        ),
    )
    compatibility = RuntimeCompatibility.model_validate(
        {
            "python_implementation": "CPython",
            "python_version": "3.12.12",
            "cache_tag": "cpython-312",
            "packages": [
                {
                    "name": name,
                    "version": "1",
                }
                for name in (
                    "cloudpickle",
                    "dexterity-artisan",
                    "pydantic",
                    "pydantic-core",
                )
            ],
        }
    )
    targets = tuple(
        PreparedNativeEnvironment.model_validate(
            {
                "source": item.source,
                "platform": "linux-64",
                "workspace": item.workspace,
                "prefix": item.prefix,
                "compatibility": compatibility if item == worker else None,
            }
        )
        for item in environments
    )
    startup = ImageStartup(
        layout=layout,
        activation_sha256=hashlib.sha256(layout.activation_config()).hexdigest(),
        targets=targets,
        launcher=LocalLauncherIdentity(
            "pixi 0.83.0", "a" * 64, "c" * 64, ("glibc", "2.36")
        ),
        runtime=ModalRuntimePayload(sdk_version="1.4.1"),
    )
    binding = PreparedModalImage(
        image_id="im-example",
        base_image=BASE_IMAGE,
        recipe_sha256="e" * 64,
        startup=startup,
    )
    return (
        binding,
        Environment.from_pixi(manifest, name="worker"),
        Environment.from_pixi(manifest, name="tool"),
    )


@pytest.fixture
def modal_call(
    prepared: tuple[PreparedModalImage, Environment, Environment],
) -> ModalCall:
    image, _, _ = prepared
    payload = b"opaque assignment call"
    header = WorkerTransportHeader(
        compatibility=image.startup.worker.compatibility,
        payload_sha256=hashlib.sha256(payload).hexdigest(),
    )
    attempt = AssignmentAttempt.model_validate(
        {
            "assignment": {"step_run_id": "1" * 32, "unit_index": 0},
            "attempt": 0,
            "generation": 0,
            "recipe_digest": "2" * 32,
            "software_digest": "3" * 64,
            "input_context_digest": "4" * 32,
        }
    )
    context = AssignmentReplyContext(
        attempt=attempt,
        payload_sha256=header.payload_sha256,
        sensitive_values=(),
    )
    return ModalCall(
        function=ModalFunctionRuntime(
            image_id="im-qualified",
            milli_cpu=1000,
            memory_mb=1024,
            gpu_count=0,
            gpu_type="",
            max_inputs=1,
            timeout_seconds=60,
        ),
        runtime=image.startup.runtime,
        header=header,
        payload=payload,
        reply_context=context.model_dump_json().encode(),
    )


@pytest.fixture
def unit_runtime(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> ModuleType:
    monkeypatch.setattr(unit_worker, "_lease", threading.Lock())
    monkeypatch.setattr(transport, "WORKING_ROOT", tmp_path / "modal-calls")
    return unit_worker
