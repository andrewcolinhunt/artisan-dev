"""Thin hashed code overlays layer pure-Python packages onto a locked base env."""

from __future__ import annotations

import importlib
import json
import platform
import sys
import tarfile
from pathlib import Path
from unittest.mock import patch

import pytest
from fixtures.prepared_layout import write_prepared_environment

from artisan.execution.environments import _wheel_builder, container_source, native
from artisan.execution.environments.native import (
    _NATIVE_LOOKUP_CACHE,
    lookup_native_environment,
)
from artisan.execution.environments.observed_sources import observed_editable_sources
from artisan.execution.environments.pixi import native_platform
from artisan.execution.environments.source import (
    read_environment_inputs,
    relative_path,
)
from artisan.execution.environments.source_membership import (
    package_root,
    source_matches,
    verify_current_source,
)
from artisan.execution.runtime_compatibility import (
    capture_runtime_compatibility,
    overlay_package_versions,
    verify_runtime_compatibility,
)
from artisan.execution.worker_requirements import (
    collect_definition_packages,
    observed_controller_sources,
    qualified_controller_sources,
)
from artisan.modal import resolution as modal_resolution
from artisan.modal.runner import ModalRunner
from artisan.operations.base import OperationDefinition
from artisan.orchestration.runner_api import compile_definition
from artisan.orchestration.runners import LocalRunner
from artisan.schemas.execution.prepared_environment import (
    NATIVE_OVERLAY_DIRECTORY,
    LocalPackageSource,
    PreparedNativeEnvironment,
    SourcePayload,
    is_overlay_root,
    overlay_root_for,
)
from artisan.schemas.execution.worker_transport import DistributionMetadata
from artisan.schemas.operation_config.environment import Environment


def _write_base_env(root: Path, *, with_local_pkg: bool = True) -> Path:
    root.mkdir(parents=True, exist_ok=True)
    if with_local_pkg:
        (root / "pyproject.toml").write_text(
            '[project]\nname="base-app"\nversion="0.2.0"\nrequires-python=">=3.12"\n'
            '[build-system]\nrequires=["hatchling==1.31.0"]\nbuild-backend="hatchling.build"\n'
            '[tool.hatch.build.targets.wheel]\npackages=["src/base_app"]\n'
            '[tool.pixi.workspace]\nname="base-app"\nplatforms=["linux-64"]\n'
        )
        (root / "src/base_app").mkdir(parents=True)
        (root / "src/base_app/__init__.py").write_text("BASE = 1\n")
        (root / ".gitignore").write_text("*.pyc\n")
        manifest = root / "pyproject.toml"
        pypi_refs = [
            {"pypi": "./"},
            {"pypi": "https://example.invalid/httpx-0.28.1-py3-none-any.whl"},
        ]
        pypi_packages: list[dict[str, object]] = [
            {"pypi": "./", "name": "base-app", "requires_python": ">=3.12"},
            {
                "pypi": "https://example.invalid/httpx-0.28.1-py3-none-any.whl",
                "name": "httpx",
                "version": "0.28.1",
            },
        ]
    else:
        (root / "pixi.toml").write_text(
            '[workspace]\nname="base-only"\nchannels=["conda-forge"]\nplatforms=["linux-64"]\n'
        )
        manifest = root / "pixi.toml"
        pypi_refs = [
            {"pypi": "https://example.invalid/httpx-0.28.1-py3-none-any.whl"},
        ]
        pypi_packages = [
            {
                "pypi": "https://example.invalid/httpx-0.28.1-py3-none-any.whl",
                "name": "httpx",
                "version": "0.28.1",
            },
        ]

    conda_refs = [
        {"conda": "https://conda.example/linux-64/python-3.12.12-h0_cpython.conda"},
        {"conda": "https://conda.example/linux-64/numpy-2.4.1-py312h0_0.conda"},
    ]
    conda_packages = [
        {
            "conda": "https://conda.example/linux-64/python-3.12.12-h0_cpython.conda",
            "purls": [],
        },
        {
            "conda": "https://conda.example/linux-64/numpy-2.4.1-py312h0_0.conda",
            "purls": ["pkg:pypi/numpy?source=hash-mapping"],
        },
    ]
    (root / "pixi.lock").write_text(
        json.dumps(
            {
                "version": 7,
                "environments": {
                    "default": {"packages": {"linux-64": [*conda_refs, *pypi_refs]}}
                },
                "packages": [*conda_packages, *pypi_packages],
            }
        )
    )
    return manifest


def _write_overlay(
    root: Path,
    *,
    dist_name: str = "my-experiment",
    module_name: str = "my_experiment",
    version: str = "0.1.0",
    dependencies: list[str] | None = None,
    requires_python: str = ">=3.12",
    body: str = "VALUE = 1\n",
    extra_pyproject: str = "",
) -> Path:
    (root / module_name).mkdir(parents=True, exist_ok=True)
    deps_toml = json.dumps(dependencies or [])
    (root / "pyproject.toml").write_text(
        '[build-system]\nrequires=["hatchling==1.31.0"]\nbuild-backend="hatchling.build"\n'
        f'[project]\nname="{dist_name}"\nversion="{version}"\n'
        f'requires-python="{requires_python}"\ndependencies={deps_toml}\n'
        f"{extra_pyproject}"
        f'[tool.hatch.build.targets.wheel]\npackages=["{module_name}"]\n'
    )
    (root / ".gitignore").write_text("__pycache__/\n")
    (root / module_name / "__init__.py").write_text(body)
    return root


def test_environment_extra_packages_validation_and_deterministic_ordering(
    tmp_path: Path,
) -> None:
    manifest = tmp_path / "pixi.toml"
    pkg_a = tmp_path / "alpha"
    pkg_b = tmp_path / "beta"

    env_ab = Environment.from_pixi(manifest, extra_packages=[str(pkg_b), pkg_a])
    env_ba = Environment.from_pixi(manifest, extra_packages=(pkg_a, pkg_b))
    assert env_ab == env_ba
    assert hash(env_ab) == hash(env_ba)
    assert env_ab.extra_packages == (pkg_a, pkg_b)
    assert "extra_packages" not in env_ab.model_dump()
    assert "alpha" not in repr(env_ab)

    with pytest.raises(ValueError, match="sequence"):
        Environment.from_pixi(manifest, extra_packages=pkg_a)  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="sequence"):
        Environment.from_pixi(manifest, extra_packages=str(pkg_a))  # type: ignore[arg-type]
    with pytest.raises(ValueError, match="explicit absolute path"):
        Environment.from_pixi(manifest, extra_packages=["relative/pkg"])
    with pytest.raises(ValueError, match="explicit absolute path"):
        Environment.from_pixi(manifest, extra_packages=[tmp_path / "a/../b"])
    with pytest.raises(ValueError, match="Duplicate"):
        Environment.from_pixi(manifest, extra_packages=[pkg_a, str(pkg_a)])


def test_reserved_overlay_directory_cannot_be_used_as_ordinary_input() -> None:
    assert is_overlay_root(overlay_root_for("my-exp"))
    assert not is_overlay_root("packages/my-exp")
    with pytest.raises(ValueError, match="canonical relative paths"):
        relative_path(f"{NATIVE_OVERLAY_DIRECTORY}/my-exp/file.py")
    with pytest.raises(ValueError, match="canonical distribution name"):
        LocalPackageSource(
            root=f"{NATIVE_OVERLAY_DIRECTORY}/wrong-name",
            name="my-exp",
            version="0.1.0",
            files=("pyproject.toml",),
            payloads=(SourcePayload(path="a.py", source="pyproject.toml"),),
            scan_roots=("my_exp",),
            membership_sha256="a" * 64,
        )


def test_overlay_dependency_and_collision_validation(tmp_path: Path) -> None:
    base_manifest = _write_base_env(tmp_path / "base", with_local_pkg=True)

    # Valid dependencies: base local package, base PyPI dep, base conda purl dep, sibling overlay.
    ov_a = _write_overlay(
        tmp_path / "ov_a",
        dist_name="exp-core",
        module_name="exp_core",
        dependencies=["base-app>=0.2", "httpx>=0.28", "numpy>=2.0"],
    )
    ov_b = _write_overlay(
        tmp_path / "ov_b",
        dist_name="exp-plugin",
        module_name="exp_plugin",
        dependencies=["exp-core==0.1.0"],
    )
    decl = Environment.from_pixi(base_manifest, extra_packages=(ov_a, ov_b))
    inputs = read_environment_inputs(decl, platform="linux-64")
    roots = {pkg.root: pkg for pkg in inputs.packages}
    assert set(roots) == {
        ".",
        ".artisan-overlays/exp-core",
        ".artisan-overlays/exp-plugin",
    }
    assert roots[".artisan-overlays/exp-core"].is_overlay
    assert not roots["."].is_overlay
    assert package_root(inputs, ".artisan-overlays/exp-core") == ov_a
    assert package_root(inputs, ".artisan-overlays/exp-plugin") == ov_b

    # Missing third-party dependency fails fast with actionable message.
    ov_missing_dep = _write_overlay(
        tmp_path / "ov_missing",
        dist_name="exp-missing",
        module_name="exp_missing",
        dependencies=["scipy>=1.14"],
    )
    with pytest.raises(ValueError, match=r"scipy>=1\.14.*not in the base.*pixi\.lock"):
        read_environment_inputs(
            Environment.from_pixi(base_manifest, extra_packages=(ov_missing_dep,)),
            platform="linux-64",
        )

    # Version mismatch against base lock fails fast.
    ov_bad_ver = _write_overlay(
        tmp_path / "ov_bad_ver",
        dist_name="exp-bad-ver",
        module_name="exp_bad_ver",
        dependencies=["numpy>=99.0"],
    )
    with pytest.raises(ValueError, match=r"numpy>=99\.0.*not satisfied.*2\.4\.1"):
        read_environment_inputs(
            Environment.from_pixi(base_manifest, extra_packages=(ov_bad_ver,)),
            platform="linux-64",
        )

    # Incompatible requires-python fails fast.
    ov_bad_py = _write_overlay(
        tmp_path / "ov_bad_py",
        dist_name="exp-bad-py",
        module_name="exp_bad_py",
        requires_python=">=3.14",
    )
    with pytest.raises(ValueError, match=r"requires Python.*3\.12\.12"):
        read_environment_inputs(
            Environment.from_pixi(base_manifest, extra_packages=(ov_bad_py,)),
            platform="linux-64",
        )

    # Direct URL dependency rejected.
    ov_url_dep = _write_overlay(
        tmp_path / "ov_url",
        dist_name="exp-url",
        module_name="exp_url",
        dependencies=["httpx @ https://example.invalid/httpx.whl"],
    )
    with pytest.raises(ValueError, match="URL dependency"):
        read_environment_inputs(
            Environment.from_pixi(base_manifest, extra_packages=(ov_url_dep,)),
            platform="linux-64",
        )

    # optional-dependencies rejected.
    ov_opt = _write_overlay(
        tmp_path / "ov_opt",
        dist_name="exp-opt",
        module_name="exp_opt",
        extra_pyproject='[project.optional-dependencies]\nextra=["httpx"]\n',
    )
    with pytest.raises(ValueError, match="optional-dependencies"):
        read_environment_inputs(
            Environment.from_pixi(base_manifest, extra_packages=(ov_opt,)),
            platform="linux-64",
        )

    # Collision with base local package, base PyPI package, base conda package, or sibling overlay.
    for collision_name in ("base_app", "httpx", "numpy"):
        ov_col = _write_overlay(
            tmp_path / f"col_{collision_name}",
            dist_name=collision_name,
            module_name="unique_mod",
        )
        with pytest.raises(ValueError, match="collides with a package already"):
            read_environment_inputs(
                Environment.from_pixi(base_manifest, extra_packages=(ov_col,)),
                platform="linux-64",
            )

    ov_dup_1 = _write_overlay(
        tmp_path / "dup1", dist_name="Same_Name", module_name="dup_a"
    )
    ov_dup_2 = _write_overlay(
        tmp_path / "dup2", dist_name="same-name", module_name="dup_b"
    )
    with pytest.raises(ValueError, match="Duplicate overlay package name"):
        read_environment_inputs(
            Environment.from_pixi(base_manifest, extra_packages=(ov_dup_1, ov_dup_2)),
            platform="linux-64",
        )

    # Symlinked overlay root rejected.
    symlink_root = tmp_path / "linked_overlay"
    symlink_root.symlink_to(ov_a)
    with pytest.raises(ValueError, match="symbolic links"):
        read_environment_inputs(
            Environment.from_pixi(base_manifest, extra_packages=(symlink_root,)),
            platform="linux-64",
        )


def test_real_hatchling_overlay_zero_host_paths_invalidation_and_modal_layer_stability(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if sys.platform != "linux" or platform.machine() != "x86_64":
        pytest.skip("Real Hatchling builder check requires Linux x86-64")

    cache_root = LocalRunner().cache_root
    base_manifest = _write_base_env(tmp_path / "base_project", with_local_pkg=True)
    overlay_dir_1 = _write_overlay(
        tmp_path / "location_one" / "my_exp",
        dist_name="my-exp",
        module_name="my_exp",
        dependencies=["base-app", "numpy>=2.0"],
        body="FACTOR = 2\n",
    )
    overlay_dir_2 = _write_overlay(
        tmp_path / "completely_different_host_dir" / "copy_exp",
        dist_name="my-exp",
        module_name="my_exp",
        dependencies=["base-app", "numpy>=2.0"],
        body="FACTOR = 2\n",
    )

    pixi_stub = tmp_path / "pixi-bin"
    pixi_stub.write_bytes(b"pixi-stub")
    pixi_stub.chmod(0o755)
    monkeypatch.setattr(container_source, "pixi_version", lambda: "0.83.0")
    monkeypatch.setattr(container_source, "pixi_executable", lambda: str(pixi_stub))

    # 1. Capture base with NO overlay.
    ctx_base = tmp_path / "ctx_base"
    ctx_base.mkdir()
    decl_base = Environment.from_pixi(base_manifest)
    base_inputs = container_source.capture_container_inputs(
        decl_base, ctx_base, cache_root=cache_root
    )
    base_deps_cmds = container_source.write_worker_deps_payload(
        base_inputs, ctx_base, workspace=Path("/opt/artisan/worker")
    )
    base_deps_bytes = (ctx_base / "worker-deps.tar.xz").read_bytes()

    # 2. Capture base + overlay v1 at location_one.
    ctx_v1 = tmp_path / "ctx_v1"
    ctx_v1.mkdir()
    decl_v1 = Environment.from_pixi(base_manifest, extra_packages=(overlay_dir_1,))
    v1_inputs = container_source.capture_container_inputs(
        decl_v1, ctx_v1, cache_root=cache_root
    )
    v1_source = v1_inputs.captured.source

    # Zero host paths anywhere in EnvironmentSource JSON.
    source_json = v1_source.model_dump_json()
    assert str(tmp_path) not in source_json
    assert "location_one" not in source_json
    assert ".artisan-overlays/my-exp" in source_json

    # Identical overlay at a different host path yields identical EnvironmentSource.digest.
    ctx_same = tmp_path / "ctx_same"
    ctx_same.mkdir()
    decl_same = Environment.from_pixi(base_manifest, extra_packages=(overlay_dir_2,))
    same_inputs = container_source.capture_container_inputs(
        decl_same, ctx_same, cache_root=cache_root
    )
    assert same_inputs.captured.source == v1_source
    assert same_inputs.captured.source.digest == v1_source.digest

    # worker-deps.tar.xz and deps commands are byte-for-byte identical between NO overlay and overlay v1!
    v1_deps_cmds = container_source.write_worker_deps_payload(
        v1_inputs, ctx_v1, workspace=Path("/opt/artisan/worker")
    )
    v1_deps_bytes = (ctx_v1 / "worker-deps.tar.xz").read_bytes()
    assert v1_deps_cmds == base_deps_cmds
    assert v1_deps_bytes == base_deps_bytes
    with tarfile.open(ctx_v1 / "worker-deps.tar.xz") as archive:
        assert not any(
            NATIVE_OVERLAY_DIRECTORY in member.name for member in archive.getmembers()
        )

    # worker-code.tar.xz packs both base-app and my-exp wheels.
    v1_code_cmds = container_source.write_worker_code_payload(
        v1_inputs, ctx_v1, workspace=Path("/opt/artisan/worker")
    )
    v1_code_bytes = (ctx_v1 / "worker-code.tar.xz").read_bytes()
    assert {w.name for w in v1_inputs.wheels} == {"base-app", "my-exp"}
    assert any("my_exp-0.1.0-py3-none-any.whl" in arg for arg in v1_code_cmds[0])

    # 3. Edit overlay .py file -> EnvironmentSource.digest changes, source_matches fails,
    #    worker-code changes, yet worker-deps.tar.xz remains byte-for-byte identical!
    (overlay_dir_1 / "my_exp/__init__.py").write_text("FACTOR = 99\n")
    refreshed_inputs = read_environment_inputs(decl_v1, platform=native_platform())
    assert not source_matches(refreshed_inputs, v1_source)
    with pytest.raises(ValueError, match="changed during preparation"):
        verify_current_source(decl_v1, v1_source, native_platform())

    ctx_v2 = tmp_path / "ctx_v2"
    ctx_v2.mkdir()
    v2_inputs = container_source.capture_container_inputs(
        decl_v1, ctx_v2, cache_root=cache_root
    )
    assert v2_inputs.captured.source.digest != v1_source.digest
    v2_deps_cmds = container_source.write_worker_deps_payload(
        v2_inputs, ctx_v2, workspace=Path("/opt/artisan/worker")
    )
    v2_deps_bytes = (ctx_v2 / "worker-deps.tar.xz").read_bytes()
    assert v2_deps_cmds == base_deps_cmds
    assert v2_deps_bytes == base_deps_bytes
    container_source.write_worker_code_payload(
        v2_inputs, ctx_v2, workspace=Path("/opt/artisan/worker")
    )
    assert (ctx_v2 / "worker-code.tar.xz").read_bytes() != v1_code_bytes


def test_native_lookup_cache_tracks_overlay_edits_and_separates_cache_keys(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if sys.platform != "linux" or platform.machine() != "x86_64":
        pytest.skip("Real Hatchling builder check requires Linux x86-64")

    _NATIVE_LOOKUP_CACHE.clear()
    platform_name = native_platform()
    builder_cache = LocalRunner().cache_root
    base_manifest = _write_base_env(tmp_path / "base", with_local_pkg=False)
    overlay_dir = _write_overlay(
        tmp_path / "exp_cache_test",
        dist_name="exp-cache-test",
        module_name="exp_cache_test",
        body="VALUE = 1\n",
    )
    decl_plain = Environment.from_pixi(base_manifest)
    decl_overlay = Environment.from_pixi(base_manifest, extra_packages=(overlay_dir,))
    env_cache = tmp_path / "env_cache"

    # Populate synthetic completed native binding for the overlay environment.
    inputs = read_environment_inputs(decl_overlay, platform=platform_name)
    build_source = _wheel_builder.capture_build_source(
        inputs, cache_root=builder_cache, selected_platform=platform_name
    )
    build_workspace = tmp_path / "build"
    build_source.captured.write(build_workspace)
    wheels, _ = _wheel_builder.build_wheels(build_source, build_workspace)
    target = write_prepared_environment(
        env_cache,
        inputs,
        build_source.captured,
        wheels=wheels,
        platform=platform_name,
    )

    monkeypatch.setattr(native, "native_platform", lambda: platform_name)
    with (
        patch("subprocess.run", side_effect=AssertionError("subprocess")),
        patch("subprocess.Popen", side_effect=AssertionError("subprocess")),
    ):
        assert lookup_native_environment(decl_overlay, cache_root=env_cache) == target
        # Second lookup hits the in-process stat snapshot cache.
        assert lookup_native_environment(decl_overlay, cache_root=env_cache) == target
        # Base declaration without extra_packages does NOT match the overlay target.
        with pytest.raises(ValueError, match="prepare explicitly"):
            lookup_native_environment(decl_plain, cache_root=env_cache)
        # Editing a file inside the overlay invalidates the cached snapshot and lookup.
        (overlay_dir / "exp_cache_test/__init__.py").write_text("VALUE = 2\n")
        with pytest.raises(ValueError, match="prepare explicitly"):
            lookup_native_environment(decl_overlay, cache_root=env_cache)


def test_driver_ownership_and_modal_compatibility_without_installing_overlay(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if sys.platform != "linux" or platform.machine() != "x86_64":
        pytest.skip("Real Hatchling builder check requires Linux x86-64")

    platform_name = native_platform()
    builder_cache = LocalRunner().cache_root
    base_manifest = _write_base_env(tmp_path / "base", with_local_pkg=False)
    overlay_dir = _write_overlay(
        tmp_path / "uninstalled_exp",
        dist_name="uninstalled-overlay",
        module_name="uninstalled_overlay",
        version="0.3.0",
        body=(
            "from artisan.operations.examples.data_generator import DataGenerator\n"
            "class UninstalledOverlayOp(DataGenerator):\n"
            "    name = 'uninstalled_overlay_unit_op'\n"
        ),
    )
    decl = Environment.from_pixi(base_manifest, extra_packages=(overlay_dir,))
    inputs = read_environment_inputs(decl, platform=platform_name)
    build_source = _wheel_builder.capture_build_source(
        inputs, cache_root=builder_cache, selected_platform=platform_name
    )
    workspace = tmp_path / "prepared_workspace"
    build_source.captured.write(workspace)
    wheels, _ = _wheel_builder.build_wheels(build_source, workspace)
    base_compat = capture_runtime_compatibility()
    worker_compat = base_compat.model_copy(
        update={
            "packages": tuple(
                sorted(
                    (
                        *base_compat.packages,
                        DistributionMetadata(
                            name="uninstalled-overlay", version="0.3.0"
                        ),
                    ),
                    key=lambda pkg: pkg.name,
                )
            )
        }
    )
    target = PreparedNativeEnvironment(
        source=build_source.captured.source,
        platform=platform_name,
        wheels=wheels,
        compatibility=worker_compat,
        workspace=workspace,
        prefix=workspace / ".pixi/envs/default",
    )

    monkeypatch.syspath_prepend(str(overlay_dir))
    module = importlib.import_module("uninstalled_overlay")
    try:
        # 1. qualified_controller_sources maps the overlay without pip install.
        sources = qualified_controller_sources(decl, target)
        assert sources == {
            "uninstalled-overlay": {
                "uninstalled_overlay/__init__.py": overlay_dir
                / "uninstalled_overlay/__init__.py"
            }
        }
        names = collect_definition_packages(
            (module.UninstalledOverlayOp,),
            (LocalRunner,),
            editable_sources={
                **observed_editable_sources(("dexterity-artisan",)),
                **sources,
            },
            application_modules=("uninstalled_overlay",),
        )
        assert "uninstalled-overlay" in names

        # 2. observed_controller_sources (used by ModalRunner.requirements) recognizes overlay.
        plan = compile_definition(module.UninstalledOverlayOp)
        observed_names, _ = observed_controller_sources(
            plan,
            (ModalRunner,),
            application_modules=("uninstalled_overlay",),
            worker_environment=decl,
        )
        assert "uninstalled-overlay" in observed_names
        modal_names, modal_tools = modal_resolution.requirements(
            plan,
            (ModalRunner,),
            ("uninstalled_overlay",),
            worker_environment=decl,
        )
        assert "uninstalled-overlay" in modal_names
        assert modal_tools == ()

        # 3. Controller runtime compatibility accepts prepared overlay version, while
        #    worker-side strict verification (overlay_packages=None) still requires installation.
        selected_compat = base_compat.model_copy(
            update={
                "packages": tuple(
                    pkg for pkg in worker_compat.packages if pkg.name in names
                )
            }
        )
        overlay_versions = overlay_package_versions(target)
        assert overlay_versions == {"uninstalled-overlay": "0.3.0"}
        verify_runtime_compatibility(selected_compat, overlay_packages=overlay_versions)
        with pytest.raises(ValueError, match="not installed"):
            verify_runtime_compatibility(selected_compat)
        with pytest.raises(ValueError, match="differs from prepared metadata"):
            verify_runtime_compatibility(
                selected_compat,
                overlay_packages={"uninstalled-overlay": "0.9.9"},
            )
    finally:
        sys.modules.pop("uninstalled_overlay", None)
        OperationDefinition._registry.pop("uninstalled_overlay_unit_op", None)


def test_overlay_with_readme_preserves_digest_worker_deps_and_dependency_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    if sys.platform != "linux" or platform.machine() != "x86_64":
        pytest.skip("Real Hatchling builder check requires Linux x86-64")

    from artisan.execution.environments.native import (
        _dependency_key,
        _select_dependency_inputs,
    )

    cache_root = LocalRunner().cache_root
    platform_name = native_platform()
    base_dir = tmp_path / "base_project"
    base_manifest = _write_base_env(base_dir, with_local_pkg=True)
    # Add a README to the base package as well.
    (base_dir / "README.md").write_text("# Base README v1\n")
    base_manifest.write_text(
        base_manifest.read_text().replace(
            'version="0.2.0"', 'version="0.2.0"\nreadme="README.md"'
        )
    )

    overlay_dir = _write_overlay(
        tmp_path / "overlay_with_readme",
        dist_name="exp-readme",
        module_name="exp_readme",
        dependencies=["base-app", "numpy>=2.0"],
        extra_pyproject='readme="README.md"\n',
    )
    (overlay_dir / "README.md").write_text("# Overlay README v1\n")

    pixi_stub = tmp_path / "pixi-bin"
    pixi_stub.write_bytes(b"pixi-stub")
    pixi_stub.chmod(0o755)
    monkeypatch.setattr(container_source, "pixi_version", lambda: "0.83.0")
    monkeypatch.setattr(container_source, "pixi_executable", lambda: str(pixi_stub))

    # 1. Base without overlay.
    ctx_base = tmp_path / "ctx_base"
    ctx_base.mkdir()
    decl_base = Environment.from_pixi(base_manifest)
    base_inputs = container_source.capture_container_inputs(
        decl_base, ctx_base, cache_root=cache_root
    )
    base_deps_cmds = container_source.write_worker_deps_payload(
        base_inputs, ctx_base, workspace=Path("/opt/artisan/worker")
    )
    base_deps_bytes = (ctx_base / "worker-deps.tar.xz").read_bytes()
    base_env_inputs = read_environment_inputs(decl_base, platform=platform_name)
    base_dep_key = _dependency_key(
        base_inputs.captured.source,
        _select_dependency_inputs(base_env_inputs, base_inputs.captured.source),
        platform_name,
    )

    # 2. Base + overlay with README.
    ctx_v1 = tmp_path / "ctx_v1"
    ctx_v1.mkdir()
    decl_overlay = Environment.from_pixi(base_manifest, extra_packages=(overlay_dir,))
    v1_inputs = container_source.capture_container_inputs(
        decl_overlay, ctx_v1, cache_root=cache_root
    )
    v1_source = v1_inputs.captured.source
    assert v1_source.placeholders == ()
    assert v1_source.readme_placeholders == (
        ".artisan-overlays/exp-readme/README.md",
        "README.md",
    )
    v1_deps_cmds = container_source.write_worker_deps_payload(
        v1_inputs, ctx_v1, workspace=Path("/opt/artisan/worker")
    )
    v1_deps_bytes = (ctx_v1 / "worker-deps.tar.xz").read_bytes()
    assert v1_deps_cmds == base_deps_cmds
    assert v1_deps_bytes == base_deps_bytes
    with tarfile.open(ctx_v1 / "worker-deps.tar.xz") as archive:
        member_names = {m.name for m in archive.getmembers() if m.isfile()}
        assert not any(NATIVE_OVERLAY_DIRECTORY in name for name in member_names)
        assert not any("README.md" in name for name in member_names)
    v1_code_cmds = container_source.write_worker_code_payload(
        v1_inputs, ctx_v1, workspace=Path("/opt/artisan/worker")
    )
    v1_code_bytes = (ctx_v1 / "worker-code.tar.xz").read_bytes()
    v1_env_inputs = read_environment_inputs(decl_overlay, platform=platform_name)
    v1_dep_key = _dependency_key(
        v1_source,
        _select_dependency_inputs(v1_env_inputs, v1_source),
        platform_name,
    )
    assert v1_dep_key == base_dep_key

    # 3. Edit both base and overlay READMEs: digest, lookup, deps, and code tarballs stay identical!
    (base_dir / "README.md").write_text("# Base README v2\n\nExtra docs.\n")
    (overlay_dir / "README.md").write_text("# Overlay README v2\n\nMore prose.\n")
    v2_env_inputs = read_environment_inputs(decl_overlay, platform=platform_name)
    assert source_matches(v2_env_inputs, v1_source)
    verify_current_source(decl_overlay, v1_source, platform_name)

    ctx_v2 = tmp_path / "ctx_v2"
    ctx_v2.mkdir()
    v2_inputs = container_source.capture_container_inputs(
        decl_overlay, ctx_v2, cache_root=cache_root
    )
    assert v2_inputs.captured.source == v1_source
    assert v2_inputs.captured.source.digest == v1_source.digest
    assert v2_inputs.wheels == v1_inputs.wheels
    container_source.write_worker_deps_payload(
        v2_inputs, ctx_v2, workspace=Path("/opt/artisan/worker")
    )
    assert (ctx_v2 / "worker-deps.tar.xz").read_bytes() == base_deps_bytes
    v2_code_cmds = container_source.write_worker_code_payload(
        v2_inputs, ctx_v2, workspace=Path("/opt/artisan/worker")
    )
    assert v2_code_cmds == v1_code_cmds
    assert (ctx_v2 / "worker-code.tar.xz").read_bytes() == v1_code_bytes
    v2_dep_key = _dependency_key(
        v2_inputs.captured.source,
        _select_dependency_inputs(v2_env_inputs, v2_inputs.captured.source),
        platform_name,
    )
    assert v2_dep_key == base_dep_key
