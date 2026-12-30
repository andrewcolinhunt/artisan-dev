"""Write completed cache entries as preparation would, without installing anything."""

from __future__ import annotations

from pathlib import Path

from artisan.execution.environments.native import (
    _dependency_key,
    _select_dependency_inputs,
    _target_entry,
)
from artisan.execution.environments.native_target import (
    publish_dependencies,
    publish_native_environment,
)
from artisan.execution.environments.source import (
    CapturedEnvironment,
    EnvironmentInputs,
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
    pixi_version: str = "unknown",
) -> PreparedNativeEnvironment:
    """Publish an empty dependency prefix and a target entry that refers to it."""
    source = captured.source
    selected = _select_dependency_inputs(inputs, source)
    workspace = (
        cache_root / "deps" / _dependency_key(source, selected, platform, pixi_version)
    )
    captured.write(workspace, only=selected.paths, placeholders=selected.placeholders)
    prefix = workspace / ".pixi/envs" / source.name
    (prefix / "bin").mkdir(parents=True)
    code = _target_entry(cache_root, source, platform)
    code.mkdir(parents=True)
    target = PreparedNativeEnvironment(
        source=source,
        platform=platform,
        pixi_version=pixi_version,
        wheels=wheels,
        workspace=workspace,
        prefix=prefix,
        code=code,
    )
    publish_dependencies(target.dependencies)
    publish_native_environment(target)
    return target
