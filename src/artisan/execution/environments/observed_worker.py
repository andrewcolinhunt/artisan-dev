"""Qualify an existing local interpreter without claiming a managed environment."""

from __future__ import annotations

import hashlib
import json
import os
import platform
import shutil
import sys
import sysconfig
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, ClassVar, Literal

from artisan.execution.runtime_compatibility import (
    capture_runtime_compatibility,
    verify_runtime_compatibility,
)

if TYPE_CHECKING:
    from artisan.execution.compute.prepared import ExitClass
    from artisan.execution.local_software import LocalSoftware
    from artisan.schemas.execution.gpu import NativeGPUAllocation
    from artisan.schemas.execution.worker_transport import RuntimeCompatibility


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
    compatibility: RuntimeCompatibility
    environment: Mapping[str, str] = field(repr=False)
    extra_sys_path: tuple[Path, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "environment", MappingProxyType(dict(self.environment))
        )
        normalized = tuple(Path(entry) for entry in self.extra_sys_path)
        if any(not path.is_absolute() for path in normalized):
            msg = "Observed worker extra_sys_path entries must be absolute"
            raise ValueError(msg)
        object.__setattr__(self, "extra_sys_path", normalized)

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
                    "compatibility": self.compatibility.model_dump(mode="json"),
                    "environment_sha256": hashlib.sha256(
                        canonical_json_bytes(dict(self.environment))
                    ).hexdigest(),
                    "extra_sys_path": [str(path) for path in self.extra_sys_path],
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


def capture_observed_sys_path(
    extra_roots: Sequence[Path] = (),
) -> tuple[Path, ...]:
    """Capture non-baseline ``sys.path`` directories, excluding ``.pth`` editable roots.

    Baseline paths that ``python -I`` already populates via ``site.py`` (stdlib,
    platstdlib, ``lib-dynload``, ``purelib``, ``platlib``, and literal directory
    entries added by ``.pth`` files inside site-packages) are excluded so packaged
    editable runs keep ``extra_sys_path == ()``.
    """
    baseline = _baseline_isolated_sys_paths()
    captured: list[Path] = []
    seen: set[Path] = set()
    for raw_entry in sys.path:
        candidate = (
            Path.cwd().resolve() if raw_entry == "" else Path(raw_entry).resolve()
        )
        if candidate in baseline or candidate in seen or not candidate.is_dir():
            continue
        seen.add(candidate)
        captured.append(candidate)
    for extra in extra_roots:
        resolved = Path(extra).resolve()
        if resolved in baseline or resolved in seen or not resolved.is_dir():
            continue
        seen.add(resolved)
        captured.append(resolved)
    return tuple(captured)


def _baseline_isolated_sys_paths() -> frozenset[Path]:
    paths: set[Path] = set()
    site_dirs: list[Path] = []
    for key in ("stdlib", "platstdlib", "purelib", "platlib"):
        raw = sysconfig.get_path(key)
        if not raw:
            continue
        resolved = Path(raw).resolve()
        paths.add(resolved)
        if key == "platstdlib":
            paths.add((resolved / "lib-dynload").resolve())
        if key in {"purelib", "platlib"} and resolved.is_dir():
            site_dirs.append(resolved)
    seen_site_dirs: set[Path] = set()
    for site_dir in site_dirs:
        if site_dir in seen_site_dirs:
            continue
        seen_site_dirs.add(site_dir)
        for pth_file in sorted(site_dir.glob("*.pth")):
            try:
                lines = pth_file.read_text(
                    encoding="utf-8", errors="ignore"
                ).splitlines()
            except OSError:
                continue
            for line in lines:
                stripped = line.strip()
                if not stripped or stripped.startswith(("#", "import ", "import\t")):
                    continue
                target = (
                    Path(stripped) if os.path.isabs(stripped) else (site_dir / stripped)
                ).resolve()
                if target.is_dir():
                    paths.add(target)
    return frozenset(paths)


def write_observed_worker_config(directory: Path, worker: object) -> Path | None:
    """Write a private ``0o600`` observed-worker config when ``worker`` is observed."""
    if not isinstance(worker, ObservedWorker):
        return None
    path = directory / "observed-config.json"
    payload = json.dumps(
        {
            "observed": True,
            "extra_sys_path": [str(entry) for entry in worker.extra_sys_path],
        }
    ).encode("utf-8")
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(descriptor, "wb") as stream:
        stream.write(payload)
    return path


def apply_observed_worker_config(config_path: Path | None) -> bool:
    """Apply an observed-worker config file after ``python -I`` startup.

    Appends captured ``extra_sys_path`` entries after stdlib and site-packages so
    unpackaged modules remain importable without shadowing installed distributions.

    Returns:
        ``True`` when observed unpackaged mode is active, ``False`` otherwise.
    """
    if config_path is None:
        return False
    data = json.loads(config_path.read_bytes())
    if not isinstance(data, dict) or data.get("observed") is not True:
        msg = "Observed worker configuration must explicitly enable observed mode"
        raise ValueError(msg)
    raw_paths = data.get("extra_sys_path", [])
    if not isinstance(raw_paths, list) or any(
        not isinstance(item, str) or not os.path.isabs(item) for item in raw_paths
    ):
        msg = "Observed worker extra_sys_path entries must be absolute path strings"
        raise ValueError(msg)
    for entry in raw_paths:
        if entry not in sys.path:
            sys.path.append(entry)
    return True


def observe_current_worker(
    names: Sequence[str], *, extra_roots: Sequence[Path] = ()
) -> ObservedWorker:
    """Measure this interpreter and selected packages without qualifying a child."""
    from artisan.execution.callback_client import CALLBACK_ENV
    from artisan.execution.local_software import LOCAL_SOFTWARE_ENV
    from artisan.execution.progress import PROGRESS_FILE_ENV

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
        capture_runtime_compatibility(names),
        {key: value for key, value in os.environ.items() if key not in excluded},
        extra_sys_path=capture_observed_sys_path(extra_roots),
    )
    worker.verify()
    return worker


def qualify_observed_worker(
    names: Sequence[str], *, extra_roots: Sequence[Path] = ()
) -> ObservedWorker:
    """Measure the current interpreter and selected packages without building."""
    return observe_current_worker(names, extra_roots=extra_roots)


@dataclass(frozen=True)
class ObservedCommandEnvironment:
    """Use existing worker software directly, with owned scratch and literal values."""

    target: ObservedWorker
    scratch: Path
    env: Mapping[str, str] = field(default_factory=dict)
    gpu: NativeGPUAllocation | None = None
    local_software: LocalSoftware | None = None
    public_env: tuple[str, ...] = ()
    cancellation_scope: ClassVar[Literal["process_group"]] = "process_group"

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
        return [str(executable), *command[1:]]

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
        extra_sys_path = getattr(self.target, "extra_sys_path", ())
        if extra_sys_path:
            existing = [
                part for part in env.get("PYTHONPATH", "").split(os.pathsep) if part
            ]
            merged = list(existing)
            for entry in extra_sys_path:
                entry_str = str(entry)
                if entry_str not in merged:
                    merged.append(entry_str)
            env["PYTHONPATH"] = os.pathsep.join(merged)
        return env

    def classify_exit(self, return_code: int) -> ExitClass:
        """Classify a direct execve exit code without an intervening shell."""
        from artisan.execution.compute.prepared import classify_direct_exit

        return classify_direct_exit(return_code)
