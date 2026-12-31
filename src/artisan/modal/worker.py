"""Fixed image startup entry, independent of scientific payload deserialization."""

from __future__ import annotations

import hashlib
import sys
from pathlib import Path

from artisan.modal.bindings import LAYOUT_FILE, PIXI, ImageLayout, ImageStartup
from artisan.modal.runtime import capture_modal_runtime
from artisan.orchestration.runner_api import (
    LocalLauncherIdentity,
    PreparedNativeEnvironment,
    capture_runtime_compatibility,
    select_runtime_compatibility,
    verify_native_environment,
)


def startup(package_names: tuple[str, ...] = ()) -> str:
    """Record completed image targets and environment-wide worker metadata."""
    layout = ImageLayout.model_validate_json(LAYOUT_FILE.read_bytes())
    if not Path(sys.executable).resolve().is_relative_to(layout.worker.prefix):
        message = "Modal did not start the prepared worker interpreter"
        raise ValueError(message)
    launcher = LocalLauncherIdentity.capture(PIXI, Path("/usr/bin/env"))
    pixi_ver = launcher.pixi_version.removeprefix("pixi ").split()[0]
    targets = []
    for environment in layout.environments:
        target = PreparedNativeEnvironment(
            source=environment.source,
            wheels=environment.wheels,
            platform="linux-64",
            pixi_version=pixi_ver,
            workspace=environment.workspace,
            prefix=environment.prefix,
        )
        verify_native_environment(target)
        if target.source.digest == layout.worker_source:
            compatibility = capture_runtime_compatibility()
            if package_names:
                select_runtime_compatibility(compatibility, package_names)
            target = target.model_copy(update={"compatibility": compatibility})
        targets.append(target)
    return ImageStartup(
        layout=layout,
        targets=tuple(targets),
        launcher=launcher,
        runtime=capture_modal_runtime(),
        activation_sha256=hashlib.sha256(layout.activation_config()).hexdigest(),
    ).model_dump_json()
