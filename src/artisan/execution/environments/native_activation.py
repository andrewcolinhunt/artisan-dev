"""Capture and validate deterministic Pixi activation environments."""

from __future__ import annotations

import hashlib
import os
import re
import stat
import subprocess
import tempfile
import threading
import time
from collections import OrderedDict
from collections.abc import Collection, Mapping
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator

from artisan.execution.environments.native_target import (
    NATIVE_ACTIVATION_FILENAME,
    verify_dependencies,
)
from artisan.execution.environments.pixi import pixi_executable
from artisan.execution.local_software import LOCAL_SOFTWARE_ENV
from artisan.schemas.execution.prepared_environment import PreparedDependencies
from artisan.utils._command_supervisor import FRAME_LIMIT
from artisan.utils.configuration_secrets import COMMAND_ATTACHMENT_ENV
from artisan.utils.hashing import canonical_json_bytes

GPU_PASSTHROUGH_ENVIRONMENT: tuple[str, ...] = (
    "CUDA_VISIBLE_DEVICES",
    "NVIDIA_VISIBLE_DEVICES",
    "NVIDIA_DRIVER_CAPABILITIES",
)

_ENV_NAME_PATTERN = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_STRIPPED_PROBE_KEYS = frozenset(
    {
        "HOME",
        "TMPDIR",
        "PWD",
        "OLDPWD",
        "SHLVL",
        "_",
        "INIT_CWD",
        *COMMAND_ATTACHMENT_ENV,
        LOCAL_SOFTWARE_ENV,
    }
)
_GPU_ENV_KEYS = frozenset(GPU_PASSTHROUGH_ENVIRONMENT)
_MAX_STATIC_ENV_BYTES = FRAME_LIMIT // 2
_MAX_ACTIVATION_FILE_BYTES = FRAME_LIMIT
_RACY_WINDOW_NS = 50_000_000
_MAX_ACTIVATION_CACHE = 256

_StatStamp = tuple[int, int, int, int, int, int]


@dataclass(frozen=True)
class _CachedActivation:
    stamp: _StatStamp
    env: Mapping[str, str] | None


_ACTIVATION_CACHE_LOCK = threading.RLock()
_ACTIVATION_CACHE: OrderedDict[tuple[str, str, str], _CachedActivation] = OrderedDict()


class NativeActivation(BaseModel):
    """Persisted activation sidecar bound to installed dependencies."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    activation_mode: Literal["static", "dynamic_pixi_run"]
    env: dict[str, str] = Field(default_factory=dict, strict=True)
    env_sha256: str = Field(pattern=r"^[0-9a-f]{64}$", strict=True)
    workspace: Path
    prefix: Path
    pixi_version: Literal["0.83.0"]

    @model_validator(mode="after")
    def _validate_record(self) -> NativeActivation:
        if not self.workspace.is_absolute() or not self.prefix.is_absolute():
            msg = "Native activation paths must be absolute"
            raise ValueError(msg)
        if self.env_sha256 != _env_digest(self.env):
            msg = "Native activation environment digest mismatch"
            raise ValueError(msg)
        if self.activation_mode == "dynamic_pixi_run":
            if self.env:
                msg = "Dynamic native activation records must have an empty environment"
                raise ValueError(msg)
            return self
        _validate_static_env(self.env, prefix=self.prefix)
        return self


def _env_digest(env: Mapping[str, str]) -> str:
    return hashlib.sha256(canonical_json_bytes(dict(env))).hexdigest()


def _validate_static_env(env: Mapping[str, str], *, prefix: Path) -> None:
    for key, value in env.items():
        if _ENV_NAME_PATTERN.fullmatch(key) is None:
            msg = f"Invalid native activation environment variable name: {key!r}"
            raise ValueError(msg)
        if key in _STRIPPED_PROBE_KEYS or key in _GPU_ENV_KEYS:
            msg = f"Reserved key not allowed in static native activation: {key!r}"
            raise ValueError(msg)
        if "\0" in value:
            msg = "Native activation values cannot contain null bytes"
            raise ValueError(msg)
        try:
            value.encode("utf-8", errors="strict")
        except UnicodeEncodeError as error:
            msg = "Native activation values must be valid UTF-8"
            raise ValueError(msg) from error
    if env.get("CONDA_PREFIX") != str(prefix):
        msg = "Static native activation CONDA_PREFIX does not match prepared prefix"
        raise ValueError(msg)
    path_entries = env.get("PATH", "").split(os.pathsep)
    if str(prefix / "bin") not in path_entries:
        msg = "Static native activation PATH does not include prepared prefix bin"
        raise ValueError(msg)
    if len(canonical_json_bytes(dict(env))) > _MAX_STATIC_ENV_BYTES:
        msg = "Static native activation environment exceeds command frame budget"
        raise ValueError(msg)


def _stat_stamp(info: os.stat_result) -> _StatStamp:
    return (
        info.st_dev,
        info.st_ino,
        info.st_mtime_ns,
        info.st_ctime_ns,
        info.st_size,
        info.st_mode,
    )


def _resolve_launcher(path: Path | None, *, default: Path) -> Path:
    resolved = default if path is None else path
    if (
        not resolved.is_absolute()
        or not resolved.is_file()
        or not os.access(resolved, os.X_OK)
    ):
        msg = f"Native activation launcher must be an absolute executable: {resolved}"
        raise ValueError(msg)
    return resolved


def _parse_probe_output(raw: bytes) -> dict[str, str]:
    if not raw or not raw.endswith(b"\0"):
        msg = "Native activation probe produced malformed NUL-delimited output"
        raise ValueError(msg)
    parsed: dict[str, str] = {}
    for record in raw[:-1].split(b"\0"):
        try:
            text = record.decode("utf-8", errors="strict")
        except UnicodeDecodeError as error:
            msg = "Native activation probe emitted non-UTF-8 environment bytes"
            raise ValueError(msg) from error
        key, separator, value = text.partition("=")
        if not separator or not key:
            msg = "Native activation probe emitted malformed environment record"
            raise ValueError(msg)
        if _ENV_NAME_PATTERN.fullmatch(key) is None:
            msg = f"Native activation probe emitted invalid variable name: {key!r}"
            raise ValueError(msg)
        if key in parsed:
            msg = f"Native activation probe emitted duplicate variable: {key!r}"
            raise ValueError(msg)
        if key in _STRIPPED_PROBE_KEYS:
            continue
        if key in _GPU_ENV_KEYS:
            msg = f"Native activation cannot inject GPU visibility key {key!r}"
            raise ValueError(msg)
        # Pixi 0.83.0 serializes PIXI_ENVIRONMENT_PLATFORMS from an unordered HashSet.
        if key == "PIXI_ENVIRONMENT_PLATFORMS" and value:
            value = ",".join(sorted(value.split(",")))
        parsed[key] = value
    return parsed


def _run_activation_probe(
    dependencies: PreparedDependencies,
    *,
    pixi: Path,
    system_env: Path,
    probe_dir: Path,
) -> dict[str, str]:
    home = probe_dir / "home"
    tmp = probe_dir / "tmp"
    cwd = probe_dir / "cwd"
    for directory in (home, tmp, cwd):
        directory.mkdir(parents=True, exist_ok=True)
    out_file = probe_dir / "env.bin"
    probe_env = {
        "PATH": os.defpath,
        "HOME": str(home),
        "TMPDIR": str(tmp),
        "LANG": "C.UTF-8",
    }
    subprocess.run(
        [
            str(pixi),
            "run",
            "--no-config",
            "--offline",
            "--as-is",
            "--executable",
            "--manifest-path",
            str(dependencies.workspace / dependencies.manifest_name),
            "-e",
            dependencies.name,
            "/bin/sh",
            "-c",
            'exec "$1" -0 > "$2"',
            "_",
            str(system_env),
            str(out_file),
        ],
        cwd=str(cwd),
        env=probe_env,
        capture_output=True,
        stdin=subprocess.DEVNULL,
        check=True,
        timeout=60,
    )
    return _parse_probe_output(out_file.read_bytes())


def _contains_probe_path(env: Mapping[str, str], needles: tuple[str, ...]) -> bool:
    return any(
        needle in text
        for key, value in env.items()
        for text in (key, value)
        for needle in needles
    )


def _record_payload(
    dependencies: PreparedDependencies,
    *,
    mode: Literal["static", "dynamic_pixi_run"],
    env: dict[str, str],
) -> NativeActivation:
    return NativeActivation(
        activation_mode=mode,
        env=env,
        env_sha256=_env_digest(env),
        workspace=dependencies.workspace,
        prefix=dependencies.prefix,
        pixi_version=dependencies.pixi_version,
    )


def capture_native_activation(
    dependencies: PreparedDependencies,
    *,
    pixi: Path | None = None,
    system_env: Path | None = None,
) -> NativeActivation:
    """Capture activation twice under isolated probe dirs to verify determinism."""
    verify_dependencies(dependencies)
    pixi_path = _resolve_launcher(
        pixi if pixi is not None else Path(pixi_executable()),
        default=Path("/unused"),
    )
    env_path = _resolve_launcher(system_env, default=Path("/usr/bin/env"))
    with tempfile.TemporaryDirectory(prefix="artisan-activation-") as temp_dir:
        probe_root = Path(temp_dir).resolve()
        probe_a = probe_root / "probe_a"
        probe_b = probe_root / "probe_b"
        env_a = _run_activation_probe(
            dependencies, pixi=pixi_path, system_env=env_path, probe_dir=probe_a
        )
        env_b = _run_activation_probe(
            dependencies, pixi=pixi_path, system_env=env_path, probe_dir=probe_b
        )
    needles = (str(probe_a), str(probe_b))
    for captured in (env_a, env_b):
        if captured.get("CONDA_PREFIX") != str(dependencies.prefix) or str(
            dependencies.prefix / "bin"
        ) not in captured.get("PATH", "").split(os.pathsep):
            msg = "Native activation probe did not activate the prepared prefix"
            raise ValueError(msg)
    if (
        env_a != env_b
        or _contains_probe_path(env_a, needles)
        or _contains_probe_path(env_b, needles)
        or len(canonical_json_bytes(env_a)) > _MAX_STATIC_ENV_BYTES
    ):
        return _record_payload(dependencies, mode="dynamic_pixi_run", env={})
    return _record_payload(dependencies, mode="static", env=env_a)


def reject_activation_of_omitted_files(
    dependencies: PreparedDependencies, omitted: Collection[str]
) -> None:
    """Fail when activation refers to project files the dependencies do not include.

    Local package source is installed with each target instead, so such a value
    would silently name a missing path. Only static activation can be checked.
    """
    workspace = str(dependencies.workspace)
    path_in_workspace = re.compile(re.escape(workspace) + r"/[^\s:;,'\"]+")
    activation = load_static_activation_env(dependencies) or {}
    for name, value in activation.items():
        for match in path_in_workspace.findall(value):
            path = os.path.relpath(match, workspace)
            if any(file == path or file.startswith(f"{path}/") for file in omitted):
                msg = (
                    f"Activation variable {name} refers to {path}, which belongs to a "
                    "local package and is not installed with the dependencies. List "
                    "the files it needs in [tool.dexterity-artisan.environment] assets"
                )
                raise ValueError(msg)


def write_native_activation(
    dependencies: PreparedDependencies, activation: NativeActivation
) -> None:
    """Atomically write the verified activation sidecar without following symlinks."""
    path = dependencies.workspace / NATIVE_ACTIVATION_FILENAME
    try:
        info = os.lstat(path)
    except FileNotFoundError:
        pass
    else:
        if stat.S_ISLNK(info.st_mode):
            msg = "Prepared native activation record cannot be a symbolic link"
            raise ValueError(msg)
    encoded = activation.model_dump_json(indent=2)
    temporary = (
        dependencies.workspace / f"{NATIVE_ACTIVATION_FILENAME}.tmp.{os.getpid()}"
    )
    try:
        temporary.write_text(encoded, encoding="utf-8")
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)


def _read_regular_no_follow(path: Path) -> tuple[bytes, _StatStamp]:
    info = os.lstat(path)
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
        msg = "Prepared native activation record must be a regular non-symlink file"
        raise ValueError(msg)
    if info.st_size > _MAX_ACTIVATION_FILE_BYTES:
        msg = "Prepared native activation record exceeds bounded frame size"
        raise ValueError(msg)
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(path, flags)
    try:
        opened_info = os.fstat(fd)
        if _stat_stamp(opened_info) != _stat_stamp(info):
            msg = "Prepared native activation record changed during load"
            raise ValueError(msg)
        with os.fdopen(fd, "rb") as stream:
            fd = -1
            return stream.read(), _stat_stamp(info)
    finally:
        if fd >= 0:
            os.close(fd)


def load_native_activation(
    dependencies: PreparedDependencies,
) -> NativeActivation | None:
    """Load and validate an existing activation sidecar, returning None if absent."""
    path = dependencies.workspace / NATIVE_ACTIVATION_FILENAME
    try:
        raw, _ = _read_regular_no_follow(path)
    except FileNotFoundError:
        return None
    record = NativeActivation.model_validate_json(raw)
    if (
        record.workspace != dependencies.workspace
        or record.prefix != dependencies.prefix
        or record.pixi_version != dependencies.pixi_version
    ):
        msg = (
            "Prepared native activation record does not match the selected dependencies"
        )
        raise ValueError(msg)
    return record


def load_static_activation_env(
    dependencies: PreparedDependencies,
) -> Mapping[str, str] | None:
    """Return frozen static activation env if valid, None when absent or dynamic."""
    path = dependencies.workspace / NATIVE_ACTIVATION_FILENAME
    try:
        info = os.lstat(path)
    except FileNotFoundError:
        return None
    if stat.S_ISLNK(info.st_mode) or not stat.S_ISREG(info.st_mode):
        msg = "Prepared native activation record must be a regular non-symlink file"
        raise ValueError(msg)
    stamp = _stat_stamp(info)
    cache_key = (
        str(dependencies.workspace),
        str(dependencies.prefix),
        dependencies.pixi_version,
    )
    now_ns = time.time_ns()
    with _ACTIVATION_CACHE_LOCK:
        cached = _ACTIVATION_CACHE.get(cache_key)
        if cached is not None and cached.stamp == stamp:
            _ACTIVATION_CACHE.move_to_end(cache_key)
            return cached.env
    record = load_native_activation(dependencies)
    if record is None:
        return None
    env: Mapping[str, str] | None = (
        MappingProxyType(dict(record.env))
        if record.activation_mode == "static"
        else None
    )
    if max(info.st_mtime_ns, info.st_ctime_ns) < now_ns - _RACY_WINDOW_NS:
        with _ACTIVATION_CACHE_LOCK:
            if len(_ACTIVATION_CACHE) >= _MAX_ACTIVATION_CACHE:
                _ACTIVATION_CACHE.popitem(last=False)
            _ACTIVATION_CACHE[cache_key] = _CachedActivation(stamp=stamp, env=env)
    return env
