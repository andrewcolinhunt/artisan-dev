"""Write completed cache entries as preparation would, without installing anything."""

from __future__ import annotations

from pathlib import Path

from artisan.execution.environments.native import _dependency_key, _target_entry
from artisan.execution.environments.native_target import (
    publish_dependencies,
    publish_native_environment,
)
from artisan.execution.environments.source import (
    CapturedEnvironment,
    EnvironmentInputs,
    base_dependency_paths,
)
from artisan.schemas.execution.prepared_environment import (
    DerivedWheel,
    PreparedNativeEnvironment,
)


def write_prepared_environment(
    cache_root: Path,
    inputs: EnvironmentInputs,
    captured: CapturedEnvironment,
    *,
    wheels: tuple[DerivedWheel, ...] = (),
    platform: str = "linux-64",
) -> PreparedNativeEnvironment:
    """Publish an empty dependency prefix and a target entry that refers to it."""
    source = captured.source
    paths = base_dependency_paths(inputs.paths, source)
    skipped = tuple(item.name for item in inputs.packages if not item.is_overlay)
    workspace = cache_root / "deps" / _dependency_key(source, paths, skipped, platform)
    captured.write(workspace, only=paths)
    prefix = workspace / ".pixi/envs" / source.name
    (prefix / "bin").mkdir(parents=True)
    code = _target_entry(cache_root, source, platform)
    code.mkdir(parents=True)
    target = PreparedNativeEnvironment(
        source=source,
        platform=platform,
        wheels=wheels,
        workspace=workspace,
        prefix=prefix,
        code=code,
    )
    publish_dependencies(target.dependencies)
    publish_native_environment(target)
    return target
