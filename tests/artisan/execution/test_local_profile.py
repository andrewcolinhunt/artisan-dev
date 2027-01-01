"""Launch profiles cross provider boundaries as closed JSON, never live objects."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from artisan.execution.environments.observed_worker import ObservedWorker
from artisan.execution.local_profile import LocalLauncherIdentity, LocalWorkerProfile
from artisan.schemas.execution.gpu import (
    GPUDriverIdentity,
    NativeGPUAllocation,
)
from artisan.schemas.execution.prepared_environment import (
    EnvironmentSource,
    PreparedNativeEnvironment,
)
from artisan.schemas.execution.worker_transport import (
    TRANSPORT_PACKAGES,
    DistributionMetadata,
    RuntimeCompatibility,
)


@pytest.fixture(params=["observed", "prepared"])
def profile(request: pytest.FixtureRequest, tmp_path: Path) -> LocalWorkerProfile:
    compatibility = RuntimeCompatibility(
        python_implementation="CPython",
        python_version="3.12.12",
        cache_tag="cpython-312",
        packages=tuple(
            DistributionMetadata(
                name=name,
                version="1",
            )
            for name in sorted(TRANSPORT_PACKAGES)
        ),
    )
    launcher = None
    worker: ObservedWorker | PreparedNativeEnvironment
    if request.param == "observed":
        worker = ObservedWorker(
            tmp_path / "bin/python",
            tmp_path,
            tmp_path,
            compatibility,
            {"ACTIVATION": "literal $HOME ; value", "TOKEN": "synthetic-secret"},
        )
    else:
        worker = PreparedNativeEnvironment(
            source=EnvironmentSource(
                manifest_name="pixi.toml",
                name="worker",
                selected_manifest_sha256="b" * 64,
                selected_lock_sha256="b" * 64,
            ),
            platform="linux-64",
            compatibility=compatibility,
            workspace=tmp_path,
            prefix=tmp_path / ".pixi/envs/worker",
        )
        launcher = LocalLauncherIdentity("pixi 0.83.0", ("glibc", "2.36"))
    gpu = NativeGPUAllocation(
        devices=("GPU-00000000-0000-0000-0000-000000000001",),
        driver=GPUDriverIdentity(
            driver_version="synthetic-driver",
            device_models=("synthetic-gpu",),
        ),
    )
    return LocalWorkerProfile(
        worker, tmp_path / "pixi", Path("/usr/bin/env"), launcher, gpu
    )


def test_profile_json_preserves_exact_activation_without_running_or_importing_code(
    profile: LocalWorkerProfile, monkeypatch: pytest.MonkeyPatch
) -> None:
    encoded = profile.to_json()
    for function in ("importlib.import_module", "subprocess.Popen"):
        monkeypatch.setattr(
            function, lambda *a, **kw: pytest.fail("Inert profile executed code")
        )
    decoded = LocalWorkerProfile.from_json(encoded)
    assert decoded == profile
    assert decoded.worker.digest == profile.worker.digest
    assert decoded.to_json() == encoded
    if isinstance(decoded.worker, ObservedWorker):
        assert decoded.sensitive_values == ("synthetic-secret",)
        with pytest.raises(TypeError):
            decoded.worker.environment["TOKEN"] = "changed"  # type: ignore[index]


@pytest.mark.parametrize(
    ("path", "value"),
    [
        (("domain",), "arbitrary.import.name"),
        (("worker_kind",), "container"),
        (("module",), "arbitrary.import.name"),
        (("pixi",), "relative/pixi"),
        (("worker", "factory"), "arbitrary.import.name"),
        (("worker", "compatibility"), None),
        (("native_gpu", "driver", "driver_version"), ""),
        (("native_gpu", "devices"), []),
    ],
)
def test_profile_rejects_unknown_or_unqualified_wire_values(
    profile: LocalWorkerProfile, path: tuple[str | int, ...], value: object
) -> None:
    payload: Any = json.loads(profile.to_json())
    selected = payload
    for key in path[:-1]:
        selected = selected[key]
    selected[path[-1]] = value
    with pytest.raises(ValueError):
        LocalWorkerProfile.from_json(json.dumps(payload))


def test_profile_rejects_mismatched_variant_and_launcher(
    profile: LocalWorkerProfile,
) -> None:
    payload = json.loads(profile.to_json())
    payload["worker_kind"] = "prepared" if profile.observed else "observed"
    with pytest.raises(ValueError, match="exact qualified activation"):
        LocalWorkerProfile.from_json(json.dumps(payload))
    payload = json.loads(profile.to_json())
    payload["launcher"] = (
        {
            "pixi_version": "pixi 0.83.0",
            "libc": ["glibc", "2.36"],
        }
        if profile.observed
        else None
    )
    with pytest.raises(ValueError, match="exact qualified activation"):
        LocalWorkerProfile.from_json(json.dumps(payload))


def test_profile_requires_explicit_wire_domain(
    profile: LocalWorkerProfile,
) -> None:
    payload = json.loads(profile.to_json())
    del payload["domain"]
    with pytest.raises(ValueError, match="Field required"):
        LocalWorkerProfile.from_json(json.dumps(payload))


def test_launcher_identity_caches_by_stat_and_validates_guards_outside_cache(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import sys

    if sys.platform != "linux":
        pytest.skip("Prepared local launchers require Linux")

    counter = tmp_path / "calls.txt"
    pixi = tmp_path / "pixi"
    pixi.write_text(
        f'#!/bin/sh\necho x >> "{counter}"\necho "pixi 0.83.0"\n',
        encoding="utf-8",
    )
    pixi.chmod(0o755)
    system_env = tmp_path / "env"
    system_env.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    system_env.chmod(0o755)

    first = LocalLauncherIdentity.capture(pixi, system_env)
    second = LocalLauncherIdentity.capture(pixi, system_env)
    assert second == first
    assert len(counter.read_text(encoding="utf-8").splitlines()) == 1

    # Editing the binary invalidates the stat-keyed cache and re-reads version.
    pixi.write_text(
        f'#!/bin/sh\n# updated\necho x >> "{counter}"\necho "pixi 0.84.0"\n',
        encoding="utf-8",
    )
    pixi.chmod(0o755)
    updated = LocalLauncherIdentity.capture(pixi, system_env)
    assert updated.pixi_version == "pixi 0.84.0"
    assert updated != first
    assert len(counter.read_text(encoding="utf-8").splitlines()) == 2

    # Platform and executable guards run outside the cache.
    pixi.chmod(0o644)
    with pytest.raises(ValueError, match="explicit executable paths"):
        LocalLauncherIdentity.capture(pixi, system_env)
    pixi.chmod(0o755)

    monkeypatch.setattr(
        "artisan.execution.local_profile.platform.system", lambda: "Darwin"
    )
    with pytest.raises(ValueError, match="require Linux"):
        LocalLauncherIdentity.capture(pixi, system_env)


def test_observed_profile_round_trips_extra_sys_path_and_rejects_relative(
    tmp_path: Path,
) -> None:
    import sys

    from artisan.execution.environments.observed_worker import ObservedWorker
    from artisan.schemas.execution.worker_transport import (
        TRANSPORT_PACKAGES,
        DistributionMetadata,
        RuntimeCompatibility,
    )

    extra = (tmp_path / "proto_a", tmp_path / "proto_b")
    compat = RuntimeCompatibility(
        python_implementation="CPython",
        python_version="3.12.12",
        cache_tag="cpython-312",
        packages=tuple(
            DistributionMetadata(name=name, version="1.0")
            for name in sorted(TRANSPORT_PACKAGES)
        ),
    )
    observed = ObservedWorker(
        Path(sys.executable).absolute(),
        Path(sys.prefix),
        Path(sys.base_prefix),
        compat,
        {"PATH": "/usr/bin"},
        extra_sys_path=extra,
    )
    prof = LocalWorkerProfile(
        observed,
        tmp_path / "pixi",
        tmp_path / "env",
        None,
    )
    restored = LocalWorkerProfile.from_json(prof.to_json())
    assert isinstance(restored.worker, ObservedWorker)
    assert restored.worker.extra_sys_path == extra

    payload = json.loads(prof.to_json())
    payload["worker"]["extra_sys_path"] = ["relative/path"]
    with pytest.raises(ValueError, match="must be absolute"):
        LocalWorkerProfile.from_json(json.dumps(payload))
