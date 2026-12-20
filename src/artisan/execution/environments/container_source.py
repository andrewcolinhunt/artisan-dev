"""Generate container packaging from captured canonical source and derived wheels."""

from __future__ import annotations

import hashlib
import io
import json
import shutil
import tarfile
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

from artisan.execution.environments import _wheel_builder
from artisan.execution.environments.pixi import (
    native_platform,
    pixi_executable,
    pixi_version,
)
from artisan.execution.environments.source import (
    CapturedEnvironment,
    read_environment_inputs,
)
from artisan.execution.environments.source_membership import verify_current_source
from artisan.schemas.execution.prepared_environment import (
    NATIVE_BINDING_FILENAME,
    NATIVE_PENDING_FILENAME,
    DerivedWheel,
    EnvironmentSource,
    PreparedNativeEnvironment,
    is_overlay_root,
)
from artisan.schemas.operation_config.environment import Environment

CONTAINER_WORKSPACE = Path("/opt/artisan/environment")
CONTAINER_PIXI = Path("/usr/local/bin/artisan-pixi")


@dataclass(frozen=True)
class ContainerBuildInputs:
    """Captured packaging files, never a copied installed native prefix."""

    captured: CapturedEnvironment
    wheels: tuple[DerivedWheel, ...]
    wheel_paths: tuple[Path, ...]
    builder: PreparedNativeEnvironment | None
    pixi_sha256: str
    base_paths: tuple[str, ...] = ()


def capture_container_inputs(
    declaration: Environment, context: Path, *, cache_root: Path
) -> ContainerBuildInputs:
    """Select static sources once and build ordinary wheels in the owned context."""
    pixi_version()
    selected_platform = native_platform()
    inputs = read_environment_inputs(declaration, platform=selected_platform)
    build_source = _wheel_builder.capture_build_source(
        inputs, cache_root=cache_root, selected_platform=selected_platform
    )
    captured = build_source.captured
    workspace = context / "workspace"
    captured.write(workspace)
    wheels, paths = _wheel_builder.build_wheels(build_source, workspace)
    pixi = Path(pixi_executable())
    shutil.copyfile(pixi, context / "pixi")
    (context / "pixi").chmod(0o755)
    with pixi.open("rb") as stream:
        pixi_digest = hashlib.file_digest(stream, "sha256").hexdigest()
    verify_current_source(declaration, captured.source, selected_platform)
    base_paths = _base_dependency_paths(inputs.paths, captured.source)
    return ContainerBuildInputs(
        captured, wheels, paths, build_source.builder, pixi_digest, base_paths
    )


def _base_dependency_paths(
    input_paths: tuple[str, ...], source: EnvironmentSource
) -> tuple[str, ...]:
    """Select manifest, lock, assets, and base package metadata without local code."""
    source_paths = {record.path for record in source.files}
    selected = {source.manifest_name, "pixi.lock", *input_paths}
    for package in source.packages:
        if is_overlay_root(package.root):
            continue
        manifest = (
            "pyproject.toml"
            if package.root == "."
            else str(PurePosixPath(package.root) / "pyproject.toml")
        )
        if manifest in source_paths or manifest == source.manifest_name:
            selected.add(manifest)
    return tuple(sorted(selected))


def verify_container_source(
    declaration: Environment, expected: EnvironmentSource, platform: str | None = None
) -> None:
    """Check canonical source bytes and membership without building or installing."""
    verify_current_source(declaration, expected, platform or native_platform())


def _validate_workspaces(workspace: Path, builder_workspace: Path) -> None:
    for location in (workspace, builder_workspace):
        if not location.is_absolute() or ".." in location.parts:
            msg = "Image installation locations must be absolute canonical paths"
            raise ValueError(msg)
    if workspace.is_relative_to(builder_workspace) or builder_workspace.is_relative_to(
        workspace
    ):
        msg = "Worker/tool and builder workspaces must be disjoint"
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


def _add_builder_files(
    archive: tarfile.TarFile,
    builder: PreparedNativeEnvironment | None,
    builder_workspace: Path,
) -> None:
    if builder is None:
        return
    builder_paths = sorted(
        {
            builder.source.manifest_name,
            "pixi.lock",
            *(record.path for record in builder.source.files),
        }
    )
    for rel_path in builder_paths:
        _add_file_deterministic(
            archive,
            builder.workspace / rel_path,
            str(builder_workspace / rel_path).lstrip("/"),
        )


def _target_binding_bytes(inputs: ContainerBuildInputs, workspace: Path) -> bytes:
    target = PreparedNativeEnvironment(
        source=inputs.captured.source,
        platform=native_platform(),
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
    builder_workspace: Path = Path("/opt/artisan/builder"),
) -> tuple[tuple[str, ...], ...]:
    """Archive canonical build inputs and return exact final-path install commands.

    Provider implementations select these internal locations. No installed prefix
    is copied, and the canonical dependency manifest and lock remain unchanged.
    """
    _validate_workspaces(workspace, builder_workspace)
    (context / "workspace" / NATIVE_PENDING_FILENAME).write_bytes(
        _target_binding_bytes(inputs, workspace)
    )
    with tarfile.open(context / "payload.tar.xz", "w:xz", preset=3) as archive:
        _add_tree_deterministic(
            archive, context / "workspace", str(workspace).lstrip("/")
        )
        _add_builder_files(archive, inputs.builder, builder_workspace)
    return _install_commands(
        inputs.captured.source, inputs.wheels, workspace, builder_workspace
    )


def write_worker_deps_payload(
    inputs: ContainerBuildInputs,
    context: Path,
    *,
    workspace: Path,
    builder_workspace: Path = Path("/opt/artisan/builder"),
) -> tuple[tuple[str, ...], ...]:
    """Archive worker third-party Pixi inputs without local package source code.

    Args:
        inputs: Captured worker build inputs.
        context: Owned temporary directory where ``worker-deps.tar.xz`` is written.
        workspace: Final absolute worker workspace inside the container.
        builder_workspace: Final absolute wheel-builder workspace inside the container.

    Returns:
        Commands that install third-party Pixi dependencies and any wheel builder.
    """
    _validate_workspaces(workspace, builder_workspace)
    source = inputs.captured.source
    if inputs.base_paths:
        base_paths = inputs.base_paths
    else:
        package_files = {
            name if pkg.root == "." else str(PurePosixPath(pkg.root) / name)
            for pkg in source.packages
            for name in pkg.files
        }
        inferred = tuple(
            record.path for record in source.files if record.path not in package_files
        )
        base_paths = _base_dependency_paths(inferred, source)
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
        _add_builder_files(archive, inputs.builder, builder_workspace)
    return _deps_install_commands(source, inputs.wheels, workspace, builder_workspace)


def write_worker_code_payload(
    inputs: ContainerBuildInputs,
    context: Path,
    *,
    workspace: Path,
    builder_workspace: Path = Path("/opt/artisan/builder"),
) -> tuple[tuple[str, ...], ...]:
    """Archive derived worker wheels and completion metadata for the top code layer.

    When no derived wheels exist, writes ``.artisan-native.json`` directly in
    ``context`` and returns an empty command tuple so callers can copy it without
    launching a container build step.

    Args:
        inputs: Captured worker build inputs.
        context: Owned temporary directory for staged code-layer outputs.
        workspace: Final absolute worker workspace inside the container.
        builder_workspace: Final absolute wheel-builder workspace inside the container.

    Returns:
        Commands that install derived wheels and publish ``.artisan-native.json``,
        or an empty tuple when no derived wheels are present.
    """
    _validate_workspaces(workspace, builder_workspace)
    binding_bytes = _target_binding_bytes(inputs, workspace)
    if not inputs.wheels:
        binding_path = context / NATIVE_BINDING_FILENAME
        binding_path.write_bytes(binding_bytes)
        binding_path.chmod(0o644)
        return ()
    with tarfile.open(context / "worker-code.tar.xz", "w:xz", preset=3) as archive:
        for wheel in sorted(inputs.wheels, key=lambda item: item.filename):
            wheel_file = context / "workspace" / ".artisan-wheels" / wheel.filename
            _add_file_deterministic(
                archive,
                wheel_file,
                str(workspace / ".artisan-wheels" / wheel.filename).lstrip("/"),
            )
        _add_bytes_deterministic(
            archive,
            str(workspace / NATIVE_PENDING_FILENAME).lstrip("/"),
            binding_bytes,
        )
    return _code_install_commands(
        inputs.captured.source, inputs.wheels, workspace, builder_workspace
    )


def _deps_install_commands(
    source: EnvironmentSource,
    wheels: tuple[DerivedWheel, ...],
    workspace: Path,
    builder_workspace: Path,
) -> tuple[tuple[str, ...], ...]:
    base_wheels = [
        wheel for wheel in wheels if not is_overlay_root(wheel.source_root)
    ]
    commands = [
        [
            str(CONTAINER_PIXI),
            "install",
            "--no-config",
            "--locked",
            "--manifest-path",
            str(workspace / source.manifest_name),
            "--environment",
            source.name,
            *[item for wheel in base_wheels for item in ("--skip", wheel.name)],
        ]
    ]
    if wheels:
        commands.append(
            [
                str(CONTAINER_PIXI),
                "install",
                "--no-config",
                "--locked",
                "--manifest-path",
                str(builder_workspace / "pixi.toml"),
            ]
        )
    return tuple(tuple(command) for command in commands)


def _code_install_commands(
    source: EnvironmentSource,
    wheels: tuple[DerivedWheel, ...],
    workspace: Path,
    builder_workspace: Path,
    *,
    force_reinstall: bool = True,
) -> tuple[tuple[str, ...], ...]:
    commands: list[list[str]] = []
    if wheels:
        install = [
            "/usr/bin/env",
            "PIP_CONFIG_FILE=/dev/null",
            str(builder_workspace / ".pixi/envs/default/bin/python"),
            "-I",
            "-m",
            "pip",
            "--isolated",
            "--python",
            str(workspace / ".pixi/envs" / source.name / "bin/python"),
            "install",
            "--no-index",
            "--no-deps",
            "--no-compile",
        ]
        if force_reinstall:
            install.append("--force-reinstall")
        install.extend(
            str(workspace / ".artisan-wheels" / wheel.filename) for wheel in wheels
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
    builder_workspace: Path,
) -> tuple[tuple[str, ...], ...]:
    return _deps_install_commands(
        source, wheels, workspace, builder_workspace
    ) + _code_install_commands(
        source, wheels, workspace, builder_workspace, force_reinstall=False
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
    commands = _install_commands(
        source, wheels, CONTAINER_WORKSPACE, Path("/opt/artisan/builder")
    )
    lines = [
        f"FROM {base_image}",
        "USER 0",
        f"COPY --chmod=755 pixi {CONTAINER_PIXI}",
        "ADD payload.tar.xz /",
        *["RUN " + json.dumps(command) for command in commands],
        'ENTRYPOINT ["/usr/bin/env"]',
        "CMD []",
    ]
    return ("\n".join(lines) + "\n").encode()
