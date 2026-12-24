"""Use completed managed native installations without auditing installed bytes."""

from __future__ import annotations

import stat
from pathlib import Path

from artisan.execution.environments.cache_entries import use_entry
from artisan.schemas.execution.prepared_environment import (
    NATIVE_ACTIVATION_FILENAME,
    NATIVE_BINDING_FILENAME,
    NATIVE_DEPENDENCIES_FILENAME,
    EnvironmentSource,
    PreparedDependencies,
    PreparedNativeEnvironment,
)

__all__ = [
    "NATIVE_ACTIVATION_FILENAME",
    "native_executable",
    "publish_dependencies",
    "publish_native_environment",
    "read_native_binding",
    "use_native_environment",
    "verify_dependencies",
    "verify_native_environment",
]


def use_native_environment(target: PreparedNativeEnvironment) -> None:
    """Keep a locally prepared target from cleanup until this process exits.

    Dependencies come first, in the order preparation takes them.
    """
    if target.code is not None:
        use_entry(target.workspace)
        use_entry(target.code)


def verify_dependencies(dependencies: PreparedDependencies) -> None:
    """Require the completion record and paths of installed dependencies."""
    record = dependencies.workspace / NATIVE_DEPENDENCIES_FILENAME
    if record.is_symlink() or not record.is_file():
        msg = "Prepared native dependencies are missing; prepare explicitly"
        raise ValueError(msg)
    completed = PreparedDependencies.model_validate_json(record.read_bytes())
    if completed != dependencies:
        msg = "Prepared native dependencies differ from the selected target"
        raise ValueError(msg)
    _verify_installation(dependencies)


def verify_native_environment(target: PreparedNativeEnvironment) -> None:
    """Require the admitted completion record and usable installation paths.

    A locally prepared target is also kept from cleanup until this process exits.
    """
    use_native_environment(target)
    record = _binding_path(target)
    if record.is_symlink() or not record.is_file():
        msg = "Prepared native completion record is missing; prepare explicitly"
        raise ValueError(msg)
    completed = PreparedNativeEnvironment.model_validate_json(record.read_bytes())
    if (
        completed.digest != target.digest
        or completed.workspace != target.workspace
        or completed.prefix != target.prefix
        or completed.code != target.code
    ):
        msg = "Prepared native completion record differs from the selected target"
        raise ValueError(msg)
    if target.code is None:
        _verify_installation(target.dependencies)
    else:
        verify_dependencies(target.dependencies)


def _verify_installation(dependencies: PreparedDependencies) -> None:
    prefix = dependencies.prefix
    if (
        not prefix.is_dir()
        or prefix.resolve() != prefix
        or not (dependencies.workspace / dependencies.manifest_name).is_file()
    ):
        msg = "Prepared native installation is unavailable; prepare explicitly"
        raise ValueError(msg)


def native_executable(target: PreparedNativeEnvironment, name: str) -> Path:
    """Resolve one existing executable within the selected prepared target.

    Programs from local packages come before those from dependencies, so
    ``python`` is the interpreter that can import both.

    Raises:
        FileNotFoundError: When no such program was prepared.
        ValueError: When the program is not an executable inside the target.
    """
    candidate = Path(name)
    if not candidate.is_absolute():
        candidates = [path / name for path in target.executable_directories]
        candidate = next((path for path in candidates if path.exists()), candidates[-1])
    resolved = candidate.resolve(strict=True)
    roots = [path.parent for path in target.executable_directories]
    if (
        not any(resolved.is_relative_to(root) for root in roots)
        or not resolved.is_file()
        or not stat.S_IMODE(resolved.stat().st_mode) & 0o111
    ):
        msg = "Command is not executable inside the prepared native prefix"
        raise ValueError(msg)
    return candidate


def publish_native_environment(target: PreparedNativeEnvironment) -> None:
    """Publish completion after explicit installation and preparation checks."""
    _publish(target, _binding_path(target))


def publish_dependencies(dependencies: PreparedDependencies) -> None:
    """Publish completion of a finished dependency installation."""
    _publish(dependencies, dependencies.workspace / NATIVE_DEPENDENCIES_FILENAME)


def _publish(
    completed: PreparedNativeEnvironment | PreparedDependencies, record: Path
) -> None:
    temporary = record.with_name(f"{record.name}.tmp")
    temporary.write_text(completed.model_dump_json(indent=2))
    temporary.replace(record)


def read_native_binding(
    directory: Path, source: EnvironmentSource, selected_platform: str
) -> PreparedNativeEnvironment:
    """Read a native completion record bound to the expected preparation inputs."""
    target = PreparedNativeEnvironment.model_validate_json(
        (directory / NATIVE_BINDING_FILENAME).read_bytes()
    )
    if (
        _binding_path(target).parent != directory
        or target.source != source
        or target.platform != selected_platform
    ):
        msg = "Prepared native binding does not match its source or final location"
        raise ValueError(msg)
    return target


def _binding_path(target: PreparedNativeEnvironment) -> Path:
    return (target.code or target.workspace) / NATIVE_BINDING_FILENAME
