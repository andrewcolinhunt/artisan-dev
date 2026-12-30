"""Execute admitted native work and commands in verified prepared prefixes."""

from __future__ import annotations

import os
import re
import threading
from collections.abc import Callable, Iterator, Mapping
from contextlib import ExitStack, contextmanager, suppress
from dataclasses import dataclass, field
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, ClassVar, Literal, Protocol
from uuid import uuid4

from artisan.execution.callback_client import CALLBACK_ENV
from artisan.execution.compute.base import ExecuteRouter
from artisan.execution.compute.invoke import tool_command_inputs
from artisan.execution.compute.local import LocalExecuteRouter
from artisan.execution.environments.native_activation import (
    GPU_PASSTHROUGH_ENVIRONMENT as _GPU_ENVIRONMENT,
)
from artisan.execution.environments.native_activation import load_static_activation_env
from artisan.execution.environments.native_gpu import (
    native_gpu_environment,
    native_gpu_library_env,
)
from artisan.execution.environments.native_target import native_executable
from artisan.execution.local_software import (
    LOCAL_SOFTWARE_ENV,
    LocalSoftware,
    local_software_scope,
)
from artisan.execution.progress import (
    MAX_PROGRESS_BYTES,
    PROGRESS_FILE_ENV,
    _atomic_write_bytes,
    active_progress_file,
)
from artisan.execution.recording.commands import invocation_scope, reserve_invocations
from artisan.execution.scientific_failure import scientific_phase
from artisan.operations.base.operation_definition import OperationDefinition
from artisan.schemas.execution.gpu import NativeGPUAllocation
from artisan.schemas.execution.prepared_environment import PreparedNativeEnvironment
from artisan.schemas.specs.input_models import ExecuteInput
from artisan.utils.external_tools import (
    ExternalToolError,
    _ContainerCommandEnvironment,
    run_command,
)

if TYPE_CHECKING:
    from artisan.execution.callback_router import CallbackRouter


type ExitClass = Literal["success", "tool_failure", "infrastructure_failure"]

EXIT_MARKER_SNIPPET = (
    '_s="$1"; shift\n'
    '"$@"; _rc=$?\n'
    'printf \'exit %d\\n\' "$_rc" > "$_s.tmp" && mv "$_s.tmp" "$_s"\n'
    'exit "$_rc"'
)
_EXIT_MARKER_LINE = re.compile(r"exit (0|[1-9][0-9]{0,2})\n?")
_MAX_EXIT_MARKER_BYTES = 32


def read_exit_marker(status_path: Path) -> int | None:
    """Parse an atomic shell exit marker file, returning None if missing or invalid."""
    try:
        fd = os.open(status_path, os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0))
    except OSError:
        return None
    try:
        buf = bytearray()
        while len(buf) <= _MAX_EXIT_MARKER_BYTES:
            chunk = os.read(fd, _MAX_EXIT_MARKER_BYTES + 1 - len(buf))
            if not chunk:
                break
            buf.extend(chunk)
    except OSError:
        return None
    finally:
        os.close(fd)
    if len(buf) > _MAX_EXIT_MARKER_BYTES:
        return None
    try:
        text = buf.decode("ascii")
    except UnicodeDecodeError:
        return None
    match = _EXIT_MARKER_LINE.fullmatch(text)
    if match is None:
        return None
    code = int(match.group(1))
    return code if 0 <= code <= 255 else None


def classify_direct_exit(returncode: int) -> ExitClass:
    """Classify a return code from direct execve without an intervening shell."""
    if returncode == 0:
        return "success"
    if 1 <= returncode <= 255:
        return "tool_failure"
    return "infrastructure_failure"


def classify_shell_exit(status_path: Path, outer_returncode: int) -> ExitClass:
    """Classify a shell-wrapped exit using its atomic exit marker file."""
    recorded = read_exit_marker(status_path)
    if recorded is None or recorded != outer_returncode:
        return "infrastructure_failure"
    if recorded == 0:
        return "success"
    if recorded in (126, 127) or 129 <= recorded <= 192:
        return "infrastructure_failure"
    return "tool_failure"


def classify_container_fallback_exit(returncode: int) -> ExitClass:
    """Classify a raw container exit code when shell exit wrapping is disabled."""
    if returncode == 0:
        return "success"
    if returncode in (125, 126, 127) or 129 <= returncode <= 192:
        return "infrastructure_failure"
    if 1 <= returncode <= 255:
        return "tool_failure"
    return "infrastructure_failure"


@dataclass(frozen=True)
class ShellExitMarker:
    """Atomic POSIX /bin/sh exit-status wrapper for shell-launched commands."""

    status_path: Path

    @classmethod
    def for_scratch(cls, scratch: Path) -> ShellExitMarker:
        """Allocate a fresh marker path inside an owned scratch directory."""
        return cls(scratch / f".artisan_exit.{uuid4().hex}")

    @property
    def tmp_path(self) -> Path:
        return self.status_path.with_name(f"{self.status_path.name}.tmp")

    def wrap(self, command: list[str]) -> list[str]:
        """Wrap command in a POSIX /bin/sh exit-marker shim without pre-creating the marker."""
        self.status_path.parent.mkdir(parents=True, exist_ok=True)
        self.status_path.unlink(missing_ok=True)
        self.tmp_path.unlink(missing_ok=True)
        return [
            "/bin/sh",
            "-c",
            EXIT_MARKER_SNIPPET,
            "artisan-exit",
            str(self.status_path),
            *command,
        ]

    def classify(self, outer_returncode: int) -> ExitClass:
        """Classify the outer process exit code against the recorded marker."""
        return classify_shell_exit(self.status_path, outer_returncode)


class CommandEnvironment(Protocol):
    """A preselected command launcher consumed by the common lifecycle router."""

    def wrap_command(self, command: list[str], cwd: str | None = None) -> list[str]: ...

    def prepare_env(self) -> dict[str, str]: ...


def freeze_runtime_injections(environment: Mapping[str, str]) -> Mapping[str, str]:
    """Copy explicit runtime values after rejecting software/ownership overrides."""
    injections = dict(environment)
    reserved = {
        "PATH",
        "HOME",
        "TMPDIR",
        "VIRTUAL_ENV",
        LOCAL_SOFTWARE_ENV,
        PROGRESS_FILE_ENV,
        *CALLBACK_ENV,
    }
    if reserved & injections.keys() or any(
        key.startswith(("PYTHON", "LD_", "DYLD_", "CONDA_", "PIXI_"))
        for key in injections
    ):
        msg = (
            "Runtime injections cannot replace software, scratch or ownership controls"
        )
        raise ValueError(msg)
    if any(
        re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", key) is None or "\0" in value
        for key, value in injections.items()
    ):
        msg = "Runtime injections must contain valid literal environment entries"
        raise ValueError(msg)
    return MappingProxyType(injections)


@dataclass(frozen=True)
class PreparedCommandEnvironment:
    """Activate an admitted prefix with explicit runtime values applied last.

    Ambient Python, loader, executable and credential paths are never copied.
    """

    target: PreparedNativeEnvironment
    pixi: Path
    system_env: Path
    scratch: Path
    env: Mapping[str, str] = field(default_factory=dict)
    gpu: NativeGPUAllocation | None = None
    local_software: LocalSoftware | None = None
    public_env: tuple[str, ...] = ()
    exit_marker: ShellExitMarker | None = None
    _activation_env: Mapping[str, str] | None = field(
        default=None, init=False, repr=False, compare=False
    )
    cancellation_scope: ClassVar[Literal["process_group"]] = "process_group"

    def __post_init__(self) -> None:
        object.__setattr__(self, "env", freeze_runtime_injections(self.env))
        native_gpu_environment(self.gpu, self.env)
        activation = load_static_activation_env(self.target.dependencies)
        if activation is not None:
            directories = activation["PATH"].split(os.pathsep)
            position = directories.index(str(self.target.prefix / "bin"))
            directories[position:position] = map(str, self._layer_directories)
            activation = {**activation, "PATH": os.pathsep.join(directories)}
        object.__setattr__(self, "_activation_env", activation)

    @property
    def _layer_directories(self) -> tuple[Path, ...]:
        """Program directories that activation of the dependencies does not add."""
        return self.target.executable_directories[:-1]

    def wrap_command(self, command: list[str], _cwd: str | None = None) -> list[str]:
        """Resolve the first executable inside the exact prepared target only."""
        if not command:
            msg = "A prepared command requires an executable"
            raise ValueError(msg)
        executable = native_executable(self.target, command[0])
        resolved = [str(executable), *command[1:]]
        if self._activation_env is not None:
            return resolved
        if self.exit_marker is not None:
            resolved = self.exit_marker.wrap(resolved)
        overrides = {
            "HOME": str(self.scratch / "home"),
            "TMPDIR": str(self.scratch / "tmp"),
            **{key: os.environ[key] for key in _GPU_ENVIRONMENT if key in os.environ},
            **self.env,
            **native_gpu_environment(self.gpu, self.env),
            **(self.local_software.environment() if self.local_software else {}),
        }
        unset_args: list[str] = []
        for key in (*CALLBACK_ENV, PROGRESS_FILE_ENV):
            unset_args.extend(["-u", key])
        return [
            str(self.pixi),
            "run",
            "--no-config",
            "--offline",
            "--as-is",
            "--executable",
            "--manifest-path",
            str(self.target.workspace / self.target.source.manifest_name),
            "-e",
            self.target.source.name,
            str(self.system_env),
            *unset_args,
            *[f"{key}={value}" for key, value in overrides.items()],
            *self._layer_path_wrapper(),
            *resolved,
        ]

    def _layer_path_wrapper(self) -> list[str]:
        """Put layer programs before dependency programs once Pixi has set ``PATH``."""
        if not self._layer_directories:
            return []
        layers = os.pathsep.join(map(str, self._layer_directories))
        program = (
            'before=":$PATH:"; before="${before%%":$2:"*}"; '
            'after=":$PATH:"; after="${after#"$before"}"; after="${after%:}"; '
            'PATH="${before#:}${before:+:}$1$after"; '
            'export PATH; shift 2; exec "$@"'
        )
        return ["/bin/sh", "-c", program, "sh", layers, str(self.target.prefix / "bin")]

    def prepare_env(self) -> dict[str, str]:
        """Build the launcher environment without inheriting worker activation."""
        home, temporary = self.scratch / "home", self.scratch / "tmp"
        home.mkdir(parents=True, exist_ok=True)
        temporary.mkdir(parents=True, exist_ok=True)
        if self._activation_env is not None:
            env = {
                "LANG": "C.UTF-8",
                **self._activation_env,
                "HOME": str(home),
                "TMPDIR": str(temporary),
                **{
                    key: os.environ[key]
                    for key in _GPU_ENVIRONMENT
                    if key in os.environ
                },
                **self.env,
                **native_gpu_environment(self.gpu, self.env),
                **(self.local_software.environment() if self.local_software else {}),
            }
            env.update(
                native_gpu_library_env(
                    self.gpu, self.scratch, env.get("LD_LIBRARY_PATH")
                )
            )
            for key in (*CALLBACK_ENV, PROGRESS_FILE_ENV):
                env.pop(key, None)
            return env
        env = {
            "PATH": os.defpath,
            "HOME": str(home),
            "TMPDIR": str(temporary),
            "LANG": "C.UTF-8",
            **{key: os.environ[key] for key in _GPU_ENVIRONMENT if key in os.environ},
            **native_gpu_environment(self.gpu, self.env),
            **(self.local_software.environment() if self.local_software else {}),
        }
        env.update(native_gpu_library_env(self.gpu, self.scratch))
        return env

    def classify_exit(self, return_code: int) -> ExitClass:
        """Classify tool exit via direct execve (static) or exit marker (dynamic)."""
        if self._activation_env is not None:
            return classify_direct_exit(return_code)
        if self.exit_marker is not None:
            return self.exit_marker.classify(return_code)
        return "success" if return_code == 0 else "infrastructure_failure"


@dataclass(frozen=True)
class CallbackCommandEnvironment:
    """Inject ARTISAN_CALLBACK_* IPC environment variables for a calling command."""

    environment: CommandEnvironment
    callback_env: Mapping[str, str]

    def __getattr__(self, name: str) -> Any:
        return getattr(self.environment, name)

    def wrap_command(self, command: list[str], cwd: str | None = None) -> list[str]:
        wrapped = self.environment.wrap_command(command, cwd)
        # If the inner environment uses `pixi run ... /usr/bin/env -u ...`,
        # drop unsets for overridden keys and insert overrides AFTER all
        # remaining `-u <KEY>` options (GNU env requires options before NAME=VALUE).
        if (
            isinstance(self.environment, PreparedCommandEnvironment)
            and self.environment._activation_env is None
        ):
            system_env = str(self.environment.system_env)
            if system_env in wrapped:
                start = wrapped.index(system_env) + 1
                override_keys = set(self.callback_env)
                remaining_unsets: list[str] = []
                cursor = start
                while cursor + 1 < len(wrapped) and wrapped[cursor] == "-u":
                    key = wrapped[cursor + 1]
                    if key not in override_keys:
                        remaining_unsets.extend(["-u", key])
                    cursor += 2
                injections = [
                    f"{key}={value}" for key, value in self.callback_env.items()
                ]
                return [
                    *wrapped[:start],
                    *remaining_unsets,
                    *injections,
                    *wrapped[cursor:],
                ]
        return wrapped

    def prepare_container_argv(
        self, command: list[str], cwd: str | None
    ) -> tuple[list[str], list[str] | None]:
        if isinstance(self.environment, _ContainerCommandEnvironment):
            return self.environment.prepare_container_argv(command, cwd)
        return self.wrap_command(command, cwd), None

    def prepare_env(self) -> dict[str, str]:
        return {**self.environment.prepare_env(), **self.callback_env}


class PreparedExecuteRouter(ExecuteRouter):
    """Run native phases here; commands use one previously selected target."""

    def __init__(
        self,
        target: PreparedNativeEnvironment | None,
        *,
        pixi: Path,
        system_env: Path,
        runtime_env: Mapping[str, str],
        public_runtime_env: tuple[str, ...] = (),
        command_environment: Callable[[Path], CommandEnvironment] | None = None,
        sensitive_values: tuple[str, ...] = (),
        gpu: NativeGPUAllocation | None = None,
        local_software: LocalSoftware | None = None,
        callback_router: CallbackRouter | None = None,
    ) -> None:
        self.target = target
        self.pixi = pixi
        self.system_env = system_env
        self.runtime_env = freeze_runtime_injections(runtime_env)
        self.public_runtime_env = public_runtime_env
        native_gpu_environment(gpu, self.runtime_env)
        self.gpu = gpu
        self.command_environment = command_environment
        self.sensitive_values = sensitive_values
        self.local_software = local_software
        self.callback_router = callback_router

    @contextmanager
    def context(self) -> Iterator[None]:
        """Expose selected software and callback router during native phases."""
        with ExitStack() as stack:
            if self.local_software is not None:
                stack.enter_context(local_software_scope(self.local_software))
            if self.callback_router is not None:
                from artisan.execution.callback_router import bind_callback_router

                stack.enter_context(bind_callback_router(self.callback_router))
            yield

    def route_execute(
        self,
        operation: OperationDefinition,
        execute_inputs: list[ExecuteInput],
        sandbox_root: str | None,
    ) -> list[Any]:
        if not operation.is_command_op():
            return LocalExecuteRouter().route_execute(
                operation, execute_inputs, sandbox_root
            )
        slots = reserve_invocations(len(execute_inputs))
        results: list[Any] = []
        for slot, inputs in zip(slots, execute_inputs, strict=True):
            with invocation_scope(operation, slot):
                if sandbox_root is None:
                    msg = "Command execution requires a working directory"
                    raise ValueError(msg)
                if self.command_environment is not None:
                    environment: CommandEnvironment = self.command_environment(
                        Path(sandbox_root)
                    )
                else:
                    assert self.target is not None
                    scratch = Path(sandbox_root) / "command-runtime"
                    environment = PreparedCommandEnvironment(
                        self.target,
                        self.pixi,
                        self.system_env,
                        scratch,
                        self.runtime_env,
                        gpu=self.gpu,
                        local_software=self.local_software,
                        public_env=self.public_runtime_env,
                        exit_marker=ShellExitMarker.for_scratch(scratch),
                    )
                prepared = (
                    inputs.inputs
                    if operation.run_function_as_command
                    else tool_command_inputs(inputs.inputs)
                )
                with scientific_phase("execute_command"):
                    command = operation.execute_command(prepared)
                with ExitStack() as launch_stack:
                    launch_env = environment
                    launch_sensitive = self.sensitive_values
                    extra_env: dict[str, str] = {}
                    is_container = isinstance(environment, _ContainerCommandEnvironment)
                    unit_progress = active_progress_file()
                    sandbox_progress = (
                        Path(sandbox_root) / "command-runtime" / "progress.json"
                    )
                    if not is_container and (
                        unit_progress is not None or self.command_environment is None
                    ):
                        target_progress = unit_progress or sandbox_progress
                        target_progress.parent.mkdir(parents=True, exist_ok=True)
                        extra_env[PROGRESS_FILE_ENV] = str(target_progress)
                    elif (
                        unit_progress is not None and unit_progress != sandbox_progress
                    ):
                        launch_stack.enter_context(
                            _mirror_progress_file(sandbox_progress, unit_progress)
                        )
                    if (
                        self.callback_router is not None
                        and self.callback_router.prepared
                        and operation.calls_operations
                    ):
                        from artisan.execution.callback_router import CallbackServer

                        server = launch_stack.enter_context(
                            CallbackServer(
                                self.callback_router,
                                callback_dir=Path(sandbox_root)
                                / "command-runtime"
                                / "callbacks",
                            )
                        )
                        extra_env.update(server.env_vars())
                        launch_sensitive = (*launch_sensitive, server.token)
                    if extra_env:
                        launch_env = CallbackCommandEnvironment(environment, extra_env)
                    try:
                        result = run_command(
                            launch_env,
                            command,
                            cwd=inputs.execute_dir,
                            log_path=inputs.log_path,
                            log_mode="a",
                            sensitive_values=launch_sensitive,
                        )
                    except ExternalToolError as error:
                        classify = getattr(environment, "classify_exit", None)
                        if (
                            classify is not None
                            and classify(error.return_code) == "tool_failure"
                        ):
                            with scientific_phase("execute"):
                                raise
                        raise
                classify = getattr(environment, "classify_exit", None)
                if classify is not None and classify(result.returncode) != "success":
                    msg = "Command launcher did not confirm successful tool exit"
                    raise RuntimeError(msg)
                results.append(None)
        return results


@contextmanager
def _mirror_progress_file(source: Path, target: Path) -> Iterator[None]:
    """Best-effort mirror from container-mounted sandbox progress to the unit path."""
    stop = threading.Event()
    last_stat: tuple[int, int] | None = None

    def _sync_once() -> None:
        nonlocal last_stat
        with suppress(OSError):
            st = source.stat()
            key = (st.st_mtime_ns, st.st_size)
            if key == last_stat:
                return
            with source.open("rb") as stream:
                raw = stream.read(MAX_PROGRESS_BYTES + 1)
            if len(raw) <= MAX_PROGRESS_BYTES:
                _atomic_write_bytes(target, raw)
            last_stat = key

    def _loop() -> None:
        while not stop.wait(1.0):
            _sync_once()

    thread = threading.Thread(target=_loop, name="artisan-progress-mirror", daemon=True)
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join(timeout=0.5)
        _sync_once()
