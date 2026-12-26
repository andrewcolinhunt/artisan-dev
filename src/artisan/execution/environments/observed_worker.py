"""Qualify an existing local interpreter without claiming a managed environment."""

from __future__ import annotations

import hashlib
import json
import os
import platform
import shutil
import site
import stat
import subprocess
import sys
import threading
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, ClassVar, Literal

from artisan.execution.runtime_compatibility import (
    capture_runtime_compatibility,
    verify_runtime_compatibility,
)

if TYPE_CHECKING:
    from artisan.execution.environments.command_witness import WitnessInvocation
    from artisan.execution.local_software import LocalSoftware
    from artisan.schemas.execution.gpu import NativeGPUAllocation
    from artisan.schemas.execution.worker_transport import RuntimeCompatibility


def _file_digest(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _require_observed_worker_platform() -> None:
    system = platform.system()
    if system == "Linux" or (system == "Darwin" and platform.machine() == "arm64"):
        return
    msg = "Observed local workers require Linux or Apple Silicon macOS"
    raise ValueError(msg)


@dataclass(frozen=True)
class ObservedWorker:
    """Observed Python and package metadata; ambient software is not cacheable."""

    executable: Path
    prefix: Path
    base_prefix: Path
    executable_sha256: str
    compatibility: RuntimeCompatibility
    environment: Mapping[str, str] = field(repr=False)

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "environment", MappingProxyType(dict(self.environment))
        )

    @property
    def digest(self) -> str:
        """Bind observed execution integrity without claiming a canonical build."""
        from artisan.utils.hashing import canonical_json_bytes

        return hashlib.sha256(
            b"artisan.observed-worker\0"
            + canonical_json_bytes(
                {
                    "executable": str(self.executable),
                    "prefix": str(self.prefix),
                    "base_prefix": str(self.base_prefix),
                    "executable_sha256": self.executable_sha256,
                    "compatibility": self.compatibility.model_dump(mode="json"),
                    "environment_sha256": hashlib.sha256(
                        canonical_json_bytes(dict(self.environment))
                    ).hexdigest(),
                }
            )
        ).hexdigest()

    def verify(self) -> None:
        """Check the selected interpreter and package compatibility before execution."""
        _require_observed_worker_platform()
        if (
            Path(sys.executable).absolute() != self.executable
            or Path(sys.prefix) != self.prefix
            or Path(sys.base_prefix) != self.base_prefix
            or not self.executable.is_file()
            or _file_digest(self.executable) != self.executable_sha256
        ):
            msg = "Observed local interpreter changed"
            raise ValueError(msg)
        verify_runtime_compatibility(self.compatibility)

    @property
    def sensitive_values(self) -> tuple[str, ...]:
        """Keep observed credential values out of command and worker diagnostics."""
        from artisan.utils.configuration_secrets import (
            credential_url,
            guessed_credential,
        )

        return tuple(
            value
            for name, value in self.environment.items()
            if guessed_credential(name, value) or credential_url(value)
        )


def observe_current_worker(names: Sequence[str]) -> ObservedWorker:
    """Measure this interpreter and selected packages without qualifying a child."""
    from artisan.execution.callback_client import CALLBACK_ENV
    from artisan.execution.local_software import LOCAL_SOFTWARE_ENV
    from artisan.execution.progress import PROGRESS_FILE_ENV
    from artisan.utils.command_supervisor import strip_internal_attachment

    _require_observed_worker_platform()
    executable = Path(sys.executable).absolute()
    if not executable.is_file() or not os.access(executable, os.X_OK):
        msg = "The current Python executable is unavailable"
        raise ValueError(msg)
    excluded = {LOCAL_SOFTWARE_ENV, PROGRESS_FILE_ENV, *CALLBACK_ENV}
    worker = ObservedWorker(
        executable,
        Path(sys.prefix),
        Path(sys.base_prefix),
        _file_digest(executable),
        capture_runtime_compatibility(names),
        {
            key: value
            for key, value in strip_internal_attachment(os.environ).items()
            if key not in excluded
        },
    )
    worker.verify()
    return worker


_REAL_SUBPROCESS_RUN = subprocess.run
_QUALIFIED_WORKERS_LOCK = threading.Lock()
_QUALIFIED_WORKERS: dict[
    tuple[str, str, tuple[str, ...], tuple[Any, ...]], dict[str, Any]
] = {}
_MAX_QUALIFIED_WORKERS = 64


def _site_pth_fingerprint() -> tuple[Any, ...]:
    """Snapshot site-packages and sys.path directories and their .pth files."""
    directories: list[str] = []
    seen: set[str] = set()
    user_site = site.getusersitepackages()
    candidates = [
        *site.getsitepackages(),
        *([user_site] if user_site else ()),
        *sys.path,
    ]
    for entry in candidates:
        if entry and entry not in seen:
            seen.add(entry)
            directories.append(entry)
    entries: list[Any] = [tuple(sys.path)]
    for directory in sorted(directories):
        try:
            dir_stat = os.stat(directory)
        except OSError:
            entries.append((directory, None, ()))
            continue
        if not stat.S_ISDIR(dir_stat.st_mode):
            entries.append(
                (
                    directory,
                    (
                        dir_stat.st_dev,
                        dir_stat.st_ino,
                        dir_stat.st_mtime_ns,
                        dir_stat.st_ctime_ns,
                        dir_stat.st_size,
                    ),
                    (),
                )
            )
            continue
        pth_entries: list[tuple[str, tuple[int, int, int, int, int] | None]] = []
        try:
            with os.scandir(directory) as scan:
                for item in scan:
                    if not item.name.endswith(".pth"):
                        continue
                    try:
                        item_stat = item.stat()
                    except OSError:
                        pth_entries.append((item.name, None))
                    else:
                        pth_entries.append(
                            (
                                item.name,
                                (
                                    item_stat.st_dev,
                                    item_stat.st_ino,
                                    item_stat.st_mtime_ns,
                                    item_stat.st_ctime_ns,
                                    item_stat.st_size,
                                ),
                            )
                        )
        except OSError:
            entries.append((directory, None, ()))
            continue
        pth_entries.sort()
        entries.append(
            (
                directory,
                (
                    dir_stat.st_dev,
                    dir_stat.st_ino,
                    dir_stat.st_mtime_ns,
                    dir_stat.st_ctime_ns,
                ),
                tuple(pth_entries),
            )
        )
    return tuple(entries)


def qualify_observed_worker(names: Sequence[str]) -> ObservedWorker:
    """Measure current and child interpreters without installing or building."""
    worker = observe_current_worker(names)
    executable = worker.executable
    expected = {
        "executable": str(worker.executable),
        "prefix": str(worker.prefix),
        "base_prefix": str(worker.base_prefix),
        "executable_sha256": worker.executable_sha256,
        "compatibility": worker.compatibility.model_dump(mode="json"),
    }
    cache_key = (
        (
            str(executable),
            worker.executable_sha256,
            tuple(sorted(names)),
            _site_pth_fingerprint(),
        )
        if subprocess.run is _REAL_SUBPROCESS_RUN
        else None
    )
    if cache_key is not None:
        with _QUALIFIED_WORKERS_LOCK:
            cached = _QUALIFIED_WORKERS.get(cache_key)
        if cached == expected:
            worker.verify()
            return worker
    result = subprocess.run(
        [str(executable), "-I", "-m", __name__, json.dumps(list(names))],
        env=dict(worker.environment),
        check=True,
        capture_output=True,
        text=True,
        timeout=60,
    )
    measured = json.loads(result.stdout)
    if measured != expected:
        msg = "The current interpreter cannot reproduce qualified worker imports"
        raise ValueError(msg)
    worker.verify()
    if cache_key is not None:
        with _QUALIFIED_WORKERS_LOCK:
            if len(_QUALIFIED_WORKERS) >= _MAX_QUALIFIED_WORKERS:
                _QUALIFIED_WORKERS.clear()
            _QUALIFIED_WORKERS[cache_key] = measured
    return worker


@dataclass(frozen=True)
class ObservedCommandEnvironment:
    """Use existing worker software directly, with owned scratch and literal values."""

    target: ObservedWorker
    scratch: Path
    env: Mapping[str, str] = field(default_factory=dict)
    witness: WitnessInvocation | None = None
    gpu: NativeGPUAllocation | None = None
    local_software: LocalSoftware | None = None
    cancellation_scope: ClassVar[Literal["process_group"]] = "process_group"
    public_env: ClassVar[tuple[str, ...]] = ()

    def __post_init__(self) -> None:
        from artisan.execution.compute.prepared import freeze_runtime_injections
        from artisan.execution.environments.native_gpu import native_gpu_environment

        object.__setattr__(self, "env", freeze_runtime_injections(self.env))
        native_gpu_environment(self.gpu, self.env)

    def wrap_command(self, command: list[str], cwd: str | None = None) -> list[str]:
        """Freeze an absolute executable from the captured worker search path."""
        if not command:
            msg = "Observed commands require an executable"
            raise ValueError(msg)
        directory = Path(cwd or Path.cwd()).absolute()
        executable = (
            self.target.executable if command[0] == "python" else Path(command[0])
        )
        if command[0] != "python" and "/" not in command[0]:
            search_path = os.pathsep.join(
                str(Path(part) if Path(part).is_absolute() else directory / part)
                for part in self.target.environment.get("PATH", os.defpath).split(
                    os.pathsep
                )
            )
            selected = shutil.which(command[0], path=search_path)
            if selected is None:
                msg = "Command is not available in the captured worker PATH"
                raise ValueError(msg)
            executable = Path(selected)
        elif not executable.is_absolute():
            executable = directory / executable
        if not executable.is_file() or not os.access(executable, os.X_OK):
            msg = "Observed command executable is unavailable"
            raise ValueError(msg)
        resolved = [str(executable), *command[1:]]
        if self.witness is not None:
            resolved = self.witness.wrap(resolved)
        from artisan.execution.environments.native_gpu import native_gpu_command

        return native_gpu_command(self.gpu, resolved, self.scratch)

    def prepare_env(self) -> dict[str, str]:
        """Preserve observed activation while replacing owned scratch and injections."""
        from artisan.execution.callback_client import CALLBACK_ENV
        from artisan.execution.environments.native_gpu import native_gpu_environment
        from artisan.execution.progress import PROGRESS_FILE_ENV

        home, temporary = self.scratch / "home", self.scratch / "tmp"
        home.mkdir(parents=True, exist_ok=True)
        temporary.mkdir(parents=True, exist_ok=True)
        env = {
            **self.target.environment,
            "HOME": str(home),
            "TMPDIR": str(temporary),
            **self.env,
            **native_gpu_environment(self.gpu, self.env),
            **(self.local_software.environment() if self.local_software else {}),
        }
        for key in (*CALLBACK_ENV, PROGRESS_FILE_ENV):
            env.pop(key, None)
        return env


def main() -> None:
    """Report this process's installed observation for read-only qualification."""
    names = json.loads(sys.argv[1])
    executable = Path(sys.executable).absolute()
    compatibility = capture_runtime_compatibility(names)
    sys.stdout.write(
        json.dumps(
            {
                "executable": str(executable),
                "prefix": sys.prefix,
                "base_prefix": sys.base_prefix,
                "executable_sha256": _file_digest(executable),
                "compatibility": compatibility.model_dump(mode="json"),
            }
        )
        + "\n"
    )


if __name__ == "__main__":
    main()
