"""Generate container packaging from captured canonical source and built wheels."""

from __future__ import annotations

import hashlib
import io
import json
import shutil
import tarfile
from dataclasses import dataclass
from pathlib import Path

from artisan.execution.environments.local_packages import (
    build_local_packages,
    source_matches,
)
from artisan.execution.environments.pixi import (
    native_platform,
    pixi_executable,
    pixi_version,
)
from artisan.execution.environments.source import (
    CapturedEnvironment,
    base_dependency_paths,
    capture_environment_source,
    read_environment_inputs,
)
from artisan.execution.environments.wheels import uv_executable
from artisan.schemas.execution.prepared_environment import (
    NATIVE_BINDING_FILENAME,
    NATIVE_PENDING_FILENAME,
    NATIVE_WHEEL_DIRECTORY,
    DerivedWheel,
    EnvironmentSource,
    PreparedNativeEnvironment,
    is_overlay_root,
)
from artisan.schemas.operation_config.environment import Environment

CONTAINER_WORKSPACE = Path("/opt/artisan/environment")
CONTAINER_PIXI = Path("/usr/local/bin/artisan-pixi")
CONTAINER_UV = Path("/usr/local/bin/artisan-uv")


@dataclass(frozen=True)
class ContainerBuildInputs:
    """Captured packaging files and built wheels, never a copied native prefix."""

    captured: CapturedEnvironment
    wheels: tuple[DerivedWheel, ...]
    wheel_paths: tuple[Path, ...]
    pixi_version: str
    base_paths: tuple[str, ...] = ()


def capture_container_inputs(
    declaration: Environment, context: Path, *, cache_root: Path
) -> ContainerBuildInputs:
    """Build local wheels and capture canonical dependency inputs in the context."""
    current_pixi = pixi_version()
    selected_platform = native_platform()
    resolved_cache = cache_root.resolve()
    inputs = read_environment_inputs(declaration, platform=selected_platform)
    wheel_staging = context / "_wheels"
    built = build_local_packages(
        inputs,
        output_dir=wheel_staging,
        cache_root=resolved_cache,
        platform=selected_platform,
    )
    captured = capture_environment_source(inputs, built.sources)
    workspace = context / "workspace"
    captured.write(workspace)
    final_paths: list[Path] = []
    if built.wheel_paths:
        wheel_dir = workspace / NATIVE_WHEEL_DIRECTORY
        wheel_dir.mkdir()
        for src_path in built.wheel_paths:
            dst_path = wheel_dir / src_path.name
            shutil.move(str(src_path), str(dst_path))
            final_paths.append(dst_path)
    shutil.rmtree(wheel_staging, ignore_errors=True)
    pixi = Path(pixi_executable())
    shutil.copyfile(pixi, context / "pixi")
    (context / "pixi").chmod(0o755)
    uv = uv_executable()
    shutil.copyfile(uv, context / "uv")
    (context / "uv").chmod(0o755)
    base_paths = base_dependency_paths(inputs.paths, captured.source)
    return ContainerBuildInputs(
        captured, built.wheels, tuple(final_paths), current_pixi, base_paths
    )


def verify_container_source(
    declaration: Environment,
    expected: EnvironmentSource,
    platform: str | None = None,
    *,
    cache_root: Path | None = None,
) -> None:
    """Check canonical source bytes and local package stat records without building."""
    selected_platform = platform or native_platform()
    if expected.packages and cache_root is None:
        msg = "Verifying container source with local packages requires cache_root"
        raise ValueError(msg)
    inputs = read_environment_inputs(declaration, platform=selected_platform)
    if inputs.packages and cache_root is None:
        msg = "Verifying container source with local packages requires cache_root"
        raise ValueError(msg)
    if not source_matches(
        inputs,
        expected,
        platform=selected_platform,
        cache_root=cache_root.resolve() if cache_root is not None else None,
    ):
        msg = "Environment source changed since preparation"
        raise ValueError(msg)


def _validate_workspace(workspace: Path) -> None:
    if not workspace.is_absolute() or ".." in workspace.parts:
        msg = "Image installation locations must be absolute canonical paths"
        raise ValueError(msg)


def _add_bytes_deterministic(
    archive: tarfile.TarFile, arcname: str, data: bytes, *, mode: int = 0o644
) -> None:
    info = tarfile.TarInfo(name=arcname)
    info.size = len(data)
    info.mode = mode
    info.mtime = 0
    info.uid = 0
    info.gid = 0
    info.uname = ""
    info.gname = ""
    archive.addfile(info, io.BytesIO(data))


def _add_file_deterministic(
    archive: tarfile.TarFile, source: Path, arcname: str
) -> None:
    mode = 0o755 if (source.stat().st_mode & 0o111) else 0o644
    info = tarfile.TarInfo(name=arcname)
    info.size = source.stat().st_size
    info.mode = mode
    info.mtime = 0
    info.uid = 0
    info.gid = 0
    info.uname = ""
    info.gname = ""
    with source.open("rb") as stream:
        archive.addfile(info, stream)


def _add_tree_deterministic(
    archive: tarfile.TarFile, source: Path, arcname: str
) -> None:
    if not source.is_dir():
        _add_file_deterministic(archive, source, arcname)
        return
    info = tarfile.TarInfo(name=arcname)
    info.type = tarfile.DIRTYPE
    info.mode = 0o755
    info.mtime = 0
    info.uid = 0
    info.gid = 0
    info.uname = ""
    info.gname = ""
    archive.addfile(info)
    for child in sorted(source.iterdir(), key=lambda entry: entry.name):
        _add_tree_deterministic(archive, child, f"{arcname}/{child.name}")


def _target_binding_bytes(inputs: ContainerBuildInputs, workspace: Path) -> bytes:
    target = PreparedNativeEnvironment(
        source=inputs.captured.source,
        platform=native_platform(),
        pixi_version=inputs.pixi_version,
        wheels=inputs.wheels,
        workspace=workspace,
        prefix=workspace / ".pixi/envs" / inputs.captured.source.name,
    )
    return target.model_dump_json(indent=2).encode()


def write_container_payload(
    inputs: ContainerBuildInputs,
    context: Path,
    *,
    workspace: Path,
) -> tuple[tuple[str, ...], ...]:
    """Archive canonical build inputs and return exact final-path install commands.

    Provider implementations select these internal locations. No installed prefix
    is copied, and the canonical dependency manifest and lock remain unchanged.
    """
    _validate_workspace(workspace)
    (context / "workspace" / NATIVE_PENDING_FILENAME).write_bytes(
        _target_binding_bytes(inputs, workspace)
    )
    with tarfile.open(context / "payload.tar.xz", "w:xz", preset=3) as archive:
        _add_tree_deterministic(
            archive, context / "workspace", str(workspace).lstrip("/")
        )
    return _install_commands(inputs.captured.source, inputs.wheels, workspace)


def write_worker_deps_payload(
    inputs: ContainerBuildInputs,
    context: Path,
    *,
    workspace: Path,
) -> tuple[tuple[str, ...], ...]:
    """Archive worker third-party Pixi inputs without local package source code.

    Args:
        inputs: Captured worker build inputs.
        context: Owned temporary directory where ``worker-deps.tar.xz`` is written.
        workspace: Final absolute worker workspace inside the container.

    Returns:
        Commands that install third-party Pixi dependencies.
    """
    _validate_workspace(workspace)
    source = inputs.captured.source
    base_paths = inputs.base_paths or base_dependency_paths(
        tuple(record.path for record in source.files), source
    )
    with tarfile.open(context / "worker-deps.tar.xz", "w:xz", preset=3) as archive:
        for rel_path in base_paths:
            _add_file_deterministic(
                archive,
                context / "workspace" / rel_path,
                str(workspace / rel_path).lstrip("/"),
            )
        for placeholder in sorted(source.placeholders):
            _add_bytes_deterministic(
                archive, str(workspace / placeholder).lstrip("/"), b""
            )
    return _deps_install_commands(source, inputs.wheels, workspace)


def write_worker_code_payload(
    inputs: ContainerBuildInputs,
    context: Path,
    *,
    workspace: Path,
) -> tuple[tuple[str, ...], ...]:
    """Archive derived worker wheels and completion metadata for the top code layer.

    When no derived wheels exist, writes ``.artisan-native.json`` directly in
    ``context`` and returns an empty command tuple so callers can copy it without
    launching a container build step.
    """
    _validate_workspace(workspace)
    binding_bytes = _target_binding_bytes(inputs, workspace)
    if not inputs.wheels:
        binding_path = context / NATIVE_BINDING_FILENAME
        binding_path.write_bytes(binding_bytes)
        binding_path.chmod(0o644)
        return ()
    with tarfile.open(context / "worker-code.tar.xz", "w:xz", preset=3) as archive:
        for wheel in sorted(inputs.wheels, key=lambda item: item.filename):
            wheel_file = context / "workspace" / NATIVE_WHEEL_DIRECTORY / wheel.filename
            _add_file_deterministic(
                archive,
                wheel_file,
                str(workspace / NATIVE_WHEEL_DIRECTORY / wheel.filename).lstrip("/"),
            )
        _add_bytes_deterministic(
            archive,
            str(workspace / NATIVE_PENDING_FILENAME).lstrip("/"),
            binding_bytes,
        )
    return _code_install_commands(inputs.captured.source, inputs.wheels, workspace)


def _deps_install_commands(
    source: EnvironmentSource,
    wheels: tuple[DerivedWheel, ...],
    workspace: Path,
) -> tuple[tuple[str, ...], ...]:
    base_wheels = [wheel for wheel in wheels if not is_overlay_root(wheel.source_root)]
    return (
        (
            str(CONTAINER_PIXI),
            "install",
            "--no-config",
            "--locked",
            "--manifest-path",
            str(workspace / source.manifest_name),
            "--environment",
            source.name,
            *[item for wheel in base_wheels for item in ("--skip", wheel.name)],
        ),
    )


def _code_install_commands(
    source: EnvironmentSource,
    wheels: tuple[DerivedWheel, ...],
    workspace: Path,
    *,
    force_reinstall: bool = True,
) -> tuple[tuple[str, ...], ...]:
    commands: list[list[str]] = []
    if wheels:
        install = [
            str(CONTAINER_UV),
            "pip",
            "install",
            "--no-deps",
            "--no-index",
            "--offline",
            "--no-cache",
            "--no-config",
            "--link-mode=copy",
            "--python",
            str(workspace / ".pixi/envs" / source.name / "bin/python"),
        ]
        if force_reinstall:
            install.append("--reinstall")
        install.extend(
            str(workspace / NATIVE_WHEEL_DIRECTORY / wheel.filename) for wheel in wheels
        )
        commands.append(install)
    commands.append(
        [
            "/bin/mv",
            str(workspace / NATIVE_PENDING_FILENAME),
            str(workspace / NATIVE_BINDING_FILENAME),
        ]
    )
    return tuple(tuple(command) for command in commands)


def _install_commands(
    source: EnvironmentSource,
    wheels: tuple[DerivedWheel, ...],
    workspace: Path,
) -> tuple[tuple[str, ...], ...]:
    return _deps_install_commands(source, wheels, workspace) + _code_install_commands(
        source, wheels, workspace, force_reinstall=False
    )


def write_container_recipe(
    inputs: ContainerBuildInputs, context: Path, *, base_image: str
) -> str:
    """Emit the OCI recipe from shared canonical final-path installation inputs."""
    write_container_payload(inputs, context, workspace=CONTAINER_WORKSPACE)
    encoded = _container_recipe(inputs.captured.source, inputs.wheels, base_image)
    (context / "Dockerfile").write_bytes(encoded)
    return hashlib.sha256(encoded).hexdigest()


def container_recipe_digest(
    source: EnvironmentSource, wheels: tuple[DerivedWheel, ...], *, base_image: str
) -> str:
    """Identify current build commands without building wheels or writing payloads."""
    return hashlib.sha256(_container_recipe(source, wheels, base_image)).hexdigest()


def _container_recipe(
    source: EnvironmentSource, wheels: tuple[DerivedWheel, ...], base_image: str
) -> bytes:
    commands = _install_commands(source, wheels, CONTAINER_WORKSPACE)
    lines = [
        f"FROM {base_image}",
        "USER 0",
        f"COPY --chmod=755 pixi {CONTAINER_PIXI}",
    ]
    if wheels:
        lines.append(f"COPY --chmod=755 uv {CONTAINER_UV}")
    lines.extend(
        [
            "ADD payload.tar.xz /",
            *["RUN " + json.dumps(command) for command in commands],
            'ENTRYPOINT ["/usr/bin/env"]',
            "CMD []",
        ]
    )
    return ("\n".join(lines) + "\n").encode()
