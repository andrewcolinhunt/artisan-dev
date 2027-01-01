"""PEP 517 local wheel builds, semantic hashing, and fast source-tree fingerprinting."""

from __future__ import annotations

import hashlib
import json
import platform
import subprocess
import sys
from email.parser import BytesParser
from pathlib import Path
from unittest.mock import Mock, patch
from zipfile import ZipFile

import pytest
from fixtures.prepared_layout import write_prepared_environment

from artisan.execution.environments import container_source, native
from artisan.execution.environments.local_packages import (
    PackageStatRecord,
    _stage_source_tree,
    build_local_packages,
    build_wheel,
    current_python_tag,
    discover_package_inputs,
    package_stat_path,
    source_matches,
    wheel_cache_entry,
)
from artisan.execution.environments.native import (
    _dependency_key,
    _select_dependency_inputs,
    lookup_native_environment,
    prepare_native_environment,
)
from artisan.execution.environments.native_activation import NativeActivation
from artisan.execution.environments.pixi import native_platform
from artisan.execution.environments.source import (
    capture_environment_source,
    read_environment_inputs,
)
from artisan.execution.environments.wheels import verify_wheel_metadata
from artisan.schemas.execution.prepared_environment import (
    NATIVE_ACTIVATION_FILENAME,
    NATIVE_PENDING_FILENAME,
    DerivedWheel,
    EnvironmentSource,
    PreparedNativeEnvironment,
)
from artisan.schemas.operation_config.environment import Environment


def _write_lock(root: Path, *, package_name: str, rel_path: str = "./") -> None:
    (root / "pixi.lock").write_text(
        json.dumps(
            {
                "version": 7,
                "environments": {
                    "default": {"packages": {"linux-64": [{"pypi": rel_path}]}}
                },
                "packages": [
                    {
                        "pypi": rel_path,
                        "name": package_name,
                        "requires_python": ">=3.12",
                    }
                ],
            }
        )
    )


@pytest.fixture
def local_source(tmp_path: Path) -> Path:
    root = tmp_path / "source"
    root.mkdir()
    (root / "pyproject.toml").write_text(
        '[project]\nname="probe"\nversion="0.1.0"\nrequires-python=">=3.12"\n'
        '[build-system]\nrequires=["hatchling"]\nbuild-backend="hatchling.build"\n'
        '[tool.hatch.build.targets.wheel]\npackages=["src/probe"]\n'
        '[tool.pixi.workspace]\nname="probe"\nplatforms=["linux-64"]\n'
    )
    (root / "src/probe").mkdir(parents=True)
    (root / "src/probe/__init__.py").write_text("value = 1\n")
    _write_lock(root, package_name="probe")
    return root


def _dynamic_activation(
    target: PreparedNativeEnvironment, **_kwargs: object
) -> NativeActivation:
    return NativeActivation(
        activation_mode="dynamic_pixi_run",
        env={},
        env_sha256=hashlib.sha256(b"{}").hexdigest(),
        workspace=target.workspace,
        prefix=target.prefix,
        pixi_version=target.pixi_version,
    )


def test_discover_package_inputs_ignores_build_caches_readme_and_sidecars(
    local_source: Path,
) -> None:
    (local_source / "README.md").write_text("# v1\n")
    before = discover_package_inputs(local_source)

    # Ignored generated directories, non-packaged trees, and sidecar files leave entries unchanged.
    for rel in (
        "src/probe/__pycache__/mod.cpython-312.pyc",
        "build/lib/probe/__init__.py",
        "dist/probe-0.1.0-py3-none-any.whl",
        "probe.egg-info/PKG-INFO",
        ".pytest_cache/v/cache/stepwise",
        ".git/HEAD",
        "runs/exp01/data.parquet",
        "docs/guide.md",
        "tests/test_probe.py",
        ".env",
        NATIVE_ACTIVATION_FILENAME,
    ):
        path = local_source / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("transient")
    (local_source / "README.md").write_text("# v2 completely rewritten\n")
    after = discover_package_inputs(local_source)
    assert after.entries == before.entries
    assert after.packaging_manifest_sha256 == before.packaging_manifest_sha256

    # Editing or adding real source files changes discovered entries.
    (local_source / "src/probe/__init__.py").write_text("value = 222\n")
    assert discover_package_inputs(local_source).entries != before.entries


def test_discover_package_inputs_records_symlinks_without_following(
    local_source: Path,
) -> None:
    link = local_source / "src/probe/alias.py"
    link.symlink_to("__init__.py")
    first = discover_package_inputs(local_source).entries
    link.unlink()
    link.symlink_to("other.py")
    assert discover_package_inputs(local_source).entries != first


def test_lookup_source_package_never_executes_backend_or_installer(
    local_source: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "artisan.execution.environments.native.native_platform", lambda: "linux-64"
    )
    declaration = Environment.from_pixi(local_source / "pyproject.toml")
    inputs = read_environment_inputs(declaration, platform="linux-64")
    cache_root = tmp_path / "cache"
    built = build_local_packages(
        inputs,
        output_dir=tmp_path / "wheels",
        cache_root=cache_root,
        platform="linux-64",
    )
    captured = capture_environment_source(inputs, built.sources)
    target = write_prepared_environment(
        cache_root,
        inputs,
        captured,
        wheels=built.wheels,
        platform="linux-64",
    )

    incomplete = target.model_dump()
    incomplete["wheels"] = ()
    with pytest.raises(ValueError, match="uniquely bind captured"):
        PreparedNativeEnvironment.model_validate(incomplete)

    with (
        patch("subprocess.run", side_effect=AssertionError("subprocess")),
        patch("subprocess.Popen", side_effect=AssertionError("subprocess")),
    ):
        assert lookup_native_environment(declaration, cache_root=cache_root) == target
        cache = local_source / "src/probe/__pycache__"
        cache.mkdir()
        (cache / "generated.pyc").write_bytes(b"generated")
        assert lookup_native_environment(declaration, cache_root=cache_root) == target
        added = local_source / "src/probe/new.py"
        added.write_text("new source")
        with pytest.raises(ValueError, match="prepare explicitly"):
            lookup_native_environment(declaration, cache_root=cache_root)
        added.unlink()
        (local_source / "src/probe/__init__.py").write_text("changed source")
        with pytest.raises(ValueError, match="prepare explicitly"):
            lookup_native_environment(declaration, cache_root=cache_root)


@pytest.mark.parametrize("with_package", [False, True])
def test_native_and_container_preparation_bind_same_source_and_wheels(
    local_source: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    with_package: bool,
) -> None:
    if not with_package:
        lock_path = local_source / "pixi.lock"
        lock = json.loads(lock_path.read_text())
        lock["environments"]["default"]["packages"]["linux-64"] = []
        lock["packages"] = []
        lock_path.write_text(json.dumps(lock))

    def install(
        manifest: Path, name: str, *, skip: tuple[str, ...] = (), **_: object
    ) -> None:
        assert skip == (("probe",) if with_package else ())
        (manifest.parent / ".pixi/envs" / name).mkdir(parents=True)

    pixi = tmp_path / "pixi-executable"
    pixi.write_bytes(b"fixture pixi")
    monkeypatch.setattr(native, "native_platform", lambda: "linux-64")
    monkeypatch.setattr(native, "pixi_version", Mock(return_value="0.83.0"))
    monkeypatch.setattr(native, "_validate_manifest", Mock())
    monkeypatch.setattr(native, "install_locked", install)
    monkeypatch.setattr(native, "capture_native_activation", _dynamic_activation)
    monkeypatch.setattr(native, "create_code_layer", Mock())
    monkeypatch.setattr(container_source, "native_platform", lambda: "linux-64")
    monkeypatch.setattr(container_source, "pixi_version", Mock(return_value="0.83.0"))
    monkeypatch.setattr(
        container_source, "pixi_executable", Mock(return_value=str(pixi))
    )

    declaration = Environment.from_pixi(local_source / "pyproject.toml")
    cache_root = tmp_path / "new-cache"
    native_target = prepare_native_environment(declaration, cache_root=cache_root)
    context = tmp_path / "container"
    container = container_source.capture_container_inputs(
        declaration, context, cache_root=cache_root
    )
    container_source.write_container_payload(
        container, context, workspace=container_source.CONTAINER_WORKSPACE
    )
    container_target = PreparedNativeEnvironment.model_validate_json(
        (context / "workspace" / NATIVE_PENDING_FILENAME).read_text()
    )

    assert container.captured.source == native_target.source == container_target.source
    assert container.wheels == native_target.wheels == container_target.wheels
    assert (context / "uv").is_file()
    if with_package:
        (wheel,) = container.wheels
        (path,) = container.wheel_paths
        assert wheel.name == "probe"
        assert wheel.filename == path.name
        assert native_target.source.packages[0].top_level_modules == ("probe",)
    else:
        assert container.captured.source.packages == container.wheels == ()


@pytest.mark.parametrize(
    ("backend", "pyproject_body"),
    [
        (
            "setuptools",
            '[build-system]\nrequires = ["setuptools"]\nbuild-backend = "setuptools.build_meta"\n'
            '[project]\nname = "nested-exp"\nversion = "0.1.0"\n'
            'readme = "README.md"\nrequires-python = ">=3.12"\n'
            '[tool.setuptools.packages.find]\nwhere = ["src"]\n'
            '[tool.pixi.workspace]\nname = "nested-exp"\nplatforms = ["linux-64"]\n',
        ),
        (
            "flit",
            '[build-system]\nrequires = ["flit_core>=3.2,<4"]\nbuild-backend = "flit_core.buildapi"\n'
            '[project]\nname = "nested-exp"\nversion = "0.1.0"\n'
            'description = "Nested flit test package"\n'
            'readme = "README.md"\nrequires-python = ">=3.12"\n'
            '[tool.flit.module]\nname = "nested_exp"\n'
            '[tool.pixi.workspace]\nname = "nested-exp"\nplatforms = ["linux-64"]\n',
        ),
    ],
)
def test_non_hatchling_pep517_builds_inside_git_repo_with_parent_gitignore(
    tmp_path: Path, backend: str, pyproject_body: str
) -> None:
    """Any PEP 517 backend builds inside a git repo without a local .gitignore."""
    repo = tmp_path / f"repo-{backend}"
    (repo / ".git").mkdir(parents=True)
    (repo / ".gitignore").write_text("*.cif\n*.log\n")
    pkg = repo / "experiments" / "nested_exp"
    module_dir = (
        (pkg / "src/nested_exp") if backend == "setuptools" else (pkg / "nested_exp")
    )
    module_dir.mkdir(parents=True)
    (module_dir / "__init__.py").write_text("VALUE = 7\n")
    (pkg / "README.md").write_text("# Nested README v1\n")
    (pkg / "pyproject.toml").write_text(pyproject_body)
    _write_lock(pkg, package_name="nested-exp")
    assert not (pkg / ".gitignore").exists()

    decl = Environment.from_pixi(pkg / "pyproject.toml")
    cache_root = tmp_path / f"cache-{backend}"
    inputs_v1 = read_environment_inputs(decl, platform="linux-64")
    built_v1 = build_local_packages(
        inputs_v1,
        output_dir=tmp_path / f"whl-{backend}-1",
        cache_root=cache_root,
        platform="linux-64",
    )
    source_v1 = capture_environment_source(inputs_v1, built_v1.sources).source

    assert source_v1.packages[0].top_level_modules == ("nested_exp",)
    assert source_v1.packages[0].wheel_sha256 == built_v1.wheels[0].sha256
    container_source.verify_container_source(
        decl, source_v1, "linux-64", cache_root=cache_root
    )

    # Editing unpackaged README preserves source_matches and semantic wheel digest.
    (pkg / "README.md").write_text("# Nested README v2\n\nExtra prose.\n")
    inputs_v2 = read_environment_inputs(decl, platform="linux-64")
    assert source_matches(
        inputs_v2, source_v1, platform="linux-64", cache_root=cache_root
    )
    built_v2 = build_local_packages(
        inputs_v2,
        output_dir=tmp_path / f"whl-{backend}-2",
        cache_root=cache_root,
        platform="linux-64",
    )
    assert built_v2.wheels == built_v1.wheels
    assert built_v2.sources == built_v1.sources

    # Editing Python code invalidates source_matches and changes the semantic wheel digest.
    (module_dir / "__init__.py").write_text("VALUE = 99\n")
    inputs_v3 = read_environment_inputs(decl, platform="linux-64")
    assert not source_matches(
        inputs_v3, source_v1, platform="linux-64", cache_root=cache_root
    )
    built_v3 = build_local_packages(
        inputs_v3,
        output_dir=tmp_path / f"whl-{backend}-3",
        cache_root=cache_root,
        platform="linux-64",
    )
    assert built_v3.wheels[0].sha256 != built_v1.wheels[0].sha256


@pytest.mark.parametrize(
    ("readme_rel", "readme_text"),
    [
        ("README.md", "# Markdown title\n\nSome prose.\n"),
        ("README.rst", "Title\n=====\n\nRestructuredText body.\n"),
        ("docs/README.md", "# Nested docs README\n\nDetails.\n"),
    ],
)
def test_unpackaged_readme_preserves_real_wheel_metadata_and_semantic_cache_key(
    tmp_path: Path, readme_rel: str, readme_text: str
) -> None:
    if sys.platform != "linux" or platform.machine() != "x86_64":
        pytest.skip("Requires Linux x86-64")

    pkg = tmp_path / "pkg"
    (pkg / "src/demo").mkdir(parents=True)
    (pkg / "src/demo/__init__.py").write_text("VALUE = 42\n")
    readme_file = pkg / readme_rel
    readme_file.parent.mkdir(parents=True, exist_ok=True)
    readme_file.write_text(readme_text)
    (pkg / "pyproject.toml").write_text(
        '[build-system]\nrequires=["hatchling"]\nbuild-backend="hatchling.build"\n'
        f'[project]\nname="demo"\nversion="0.1.0"\nreadme="{readme_rel}"\n'
        'requires-python=">=3.12"\n'
        '[tool.hatch.build.targets.wheel]\npackages=["src/demo"]\n'
        '[tool.pixi.workspace]\nname="demo"\nplatforms=["linux-64"]\n'
    )
    _write_lock(pkg, package_name="demo")

    decl = Environment.from_pixi(pkg / "pyproject.toml")
    cache_root = tmp_path / "cache"
    platform_name = native_platform()
    inputs_v1 = read_environment_inputs(decl, platform=platform_name)
    built_v1 = build_local_packages(
        inputs_v1,
        output_dir=tmp_path / "wheels-1",
        cache_root=cache_root,
        platform=platform_name,
    )
    source_v1 = capture_environment_source(inputs_v1, built_v1.sources).source

    assert source_v1.packages[0].wheel_sha256 == built_v1.wheels[0].sha256
    assert readme_rel not in {item.path for item in source_v1.files}
    (wheel_path,) = built_v1.wheel_paths
    assert verify_wheel_metadata(wheel_path, inputs_v1.packages[0]) == "0.1.0"
    with ZipFile(wheel_path) as archive:
        meta_name = next(
            name for name in archive.namelist() if name.endswith(".dist-info/METADATA")
        )
        metadata = BytesParser().parsebytes(archive.read(meta_name))
    assert readme_text.strip() in str(metadata.get_payload())

    # Editing the README leaves source_matches, EnvironmentSource.digest, and semantic wheel equal.
    readme_file.write_text(readme_text + "\nEdited prose line.\n")
    inputs_v2 = read_environment_inputs(decl, platform=platform_name)
    assert source_matches(
        inputs_v2, source_v1, platform=platform_name, cache_root=cache_root
    )
    built_v2 = build_local_packages(
        inputs_v2,
        output_dir=tmp_path / "wheels-2",
        cache_root=cache_root,
        platform=platform_name,
    )
    source_v2 = capture_environment_source(inputs_v2, built_v2.sources).source
    assert source_v2 == source_v1
    assert source_v2.digest == source_v1.digest
    assert built_v2.wheels == built_v1.wheels


@pytest.mark.parametrize(
    "packaging_mode",
    ["packages", "force-include", "license-files", "assets"],
)
def test_packaged_readme_stays_hashed_and_invalidates_on_edit(
    tmp_path: Path, packaging_mode: str
) -> None:
    if sys.platform != "linux" or platform.machine() != "x86_64":
        pytest.skip("Requires Linux x86-64")

    pkg = tmp_path / f"pkg-{packaging_mode}"
    (pkg / "src/demo").mkdir(parents=True)
    (pkg / "src/demo/__init__.py").write_text("VALUE = 1\n")

    readme_rel = "src/demo/README.md" if packaging_mode == "packages" else "README.md"
    readme_file = pkg / readme_rel
    readme_file.write_text("# Packaged README v1\n")

    license_line = (
        'license-files = ["README.md"]\n' if packaging_mode == "license-files" else ""
    )
    force_include = (
        '\n[tool.hatch.build.targets.wheel.force-include]\n"README.md" = "demo/README.md"\n'
        if packaging_mode == "force-include"
        else ""
    )
    assets_block = (
        '\n[tool.dexterity-artisan.environment]\nassets = ["README.md"]\n'
        if packaging_mode == "assets"
        else ""
    )
    (pkg / "pyproject.toml").write_text(
        '[build-system]\nrequires=["hatchling"]\nbuild-backend="hatchling.build"\n'
        f'[project]\nname="demo"\nversion="0.1.0"\nreadme="{readme_rel}"\n'
        f'{license_line}requires-python=">=3.12"\n'
        '[tool.hatch.build.targets.wheel]\npackages=["src/demo"]\n'
        f"{force_include}"
        '[tool.pixi.workspace]\nname="demo"\nplatforms=["linux-64"]\n'
        f"{assets_block}"
    )
    _write_lock(pkg, package_name="demo")

    decl = Environment.from_pixi(pkg / "pyproject.toml")
    cache_root = tmp_path / f"cache-{packaging_mode}"
    platform_name = native_platform()

    def _capture_and_build(tag: str) -> tuple[EnvironmentSource, DerivedWheel, Path]:
        inputs = read_environment_inputs(decl, platform=platform_name)
        built = build_local_packages(
            inputs,
            output_dir=tmp_path / f"whl-{packaging_mode}-{tag}",
            cache_root=cache_root,
            platform=platform_name,
        )
        captured = capture_environment_source(inputs, built.sources)
        return captured.source, built.wheels[0], built.wheel_paths[0]

    source_v1, derived_v1, wheel_v1 = _capture_and_build("v1")
    if packaging_mode == "assets":
        assert readme_rel in {item.path for item in source_v1.files}

    with ZipFile(wheel_v1) as archive:
        if packaging_mode in {"packages", "force-include"}:
            assert archive.read("demo/README.md") == b"# Packaged README v1\n"
        elif packaging_mode == "license-files":
            lic_name = next(
                name
                for name in archive.namelist()
                if name.endswith(".dist-info/licenses/README.md")
            )
            assert archive.read(lic_name) == b"# Packaged README v1\n"

    # Editing the packaged README invalidates source_matches and changes digests.
    readme_file.write_text("# Packaged README v2\n")
    edited_inputs = read_environment_inputs(decl, platform=platform_name)
    assert not source_matches(
        edited_inputs, source_v1, platform=platform_name, cache_root=cache_root
    )
    source_v2, derived_v2, _ = _capture_and_build("v2")
    assert source_v2.digest != source_v1.digest
    if packaging_mode != "assets":
        assert derived_v2.sha256 != derived_v1.sha256


def test_subdir_local_package_readme_omitted_and_dependency_key_unchanged(
    tmp_path: Path,
) -> None:
    root = tmp_path / "workspace"
    sub = root / "packages/sub"
    (sub / "subpkg").mkdir(parents=True)
    (sub / "subpkg/__init__.py").write_text("X = 1\n")
    (sub / "README.md").write_text("# Subpackage v1\n")
    (sub / "pyproject.toml").write_text(
        '[build-system]\nrequires=["hatchling"]\nbuild-backend="hatchling.build"\n'
        '[project]\nname="sub"\nversion="0.1.0"\nreadme="README.md"\n'
        'requires-python=">=3.12"\n'
        '[tool.hatch.build.targets.wheel]\npackages=["subpkg"]\n'
    )
    (root / "pixi.toml").write_text(
        '[workspace]\nname="monorepo"\nplatforms=["linux-64"]\n'
    )
    _write_lock(root, package_name="sub", rel_path="./packages/sub")

    decl = Environment.from_pixi(root / "pixi.toml")
    cache_root = tmp_path / "cache"
    inputs_v1 = read_environment_inputs(decl, platform="linux-64")
    built_v1 = build_local_packages(
        inputs_v1,
        output_dir=tmp_path / "wheels-1",
        cache_root=cache_root,
        platform="linux-64",
    )
    captured_v1 = capture_environment_source(inputs_v1, built_v1.sources)

    assert "packages/sub/README.md" not in {
        item.path for item in captured_v1.source.files
    }
    dep_sel_v1 = _select_dependency_inputs(inputs_v1, captured_v1.source)
    dep_key_v1 = _dependency_key(captured_v1.source, dep_sel_v1, "linux-64")
    assert "packages/sub/README.md" not in dep_sel_v1.paths

    # Edit subdir README: source_matches hits and dependency key stays identical.
    (sub / "README.md").write_text("# Subpackage v2 with more notes\n")
    inputs_v2 = read_environment_inputs(decl, platform="linux-64")
    assert source_matches(
        inputs_v2, captured_v1.source, platform="linux-64", cache_root=cache_root
    )
    built_v2 = build_local_packages(
        inputs_v2,
        output_dir=tmp_path / "wheels-2",
        cache_root=cache_root,
        platform="linux-64",
    )
    captured_v2 = capture_environment_source(inputs_v2, built_v2.sources)
    assert captured_v2.source == captured_v1.source
    assert captured_v2.source.digest == captured_v1.source.digest
    assert built_v2.wheels == built_v1.wheels
    dep_sel_v2 = _select_dependency_inputs(inputs_v2, captured_v2.source)
    assert _dependency_key(captured_v2.source, dep_sel_v2, "linux-64") == dep_key_v1


def test_build_wheel_stages_clean_source_without_mutating_or_leaking_stale_build(
    tmp_path: Path,
) -> None:
    """build_wheel copies clean sources so setuptools never mutates or leaks stale build/."""
    pkg = tmp_path / "ro_setuptools_pkg"
    (pkg / "src/cleanpkg").mkdir(parents=True)
    (pkg / "src/cleanpkg/__init__.py").write_text("VALUE = 1\n")
    (pkg / "pyproject.toml").write_text(
        '[build-system]\nrequires = ["setuptools"]\nbuild-backend = "setuptools.build_meta"\n'
        '[project]\nname = "cleanpkg"\nversion = "0.1.0"\nrequires-python = ">=3.12"\n'
        '[tool.setuptools.packages.find]\nwhere = ["src"]\n'
    )
    # Seed stale build/ and *.egg-info/ directories in the live source tree.
    stale_file = pkg / "build/lib/cleanpkg/deleted_module.py"
    stale_file.parent.mkdir(parents=True)
    stale_file.write_text("STALE = True\n")
    stale_egg = pkg / "src/cleanpkg.egg-info/PKG-INFO"
    stale_egg.parent.mkdir(parents=True)
    stale_egg.write_text("Name: cleanpkg\n")

    wheel_1 = build_wheel(pkg, output_dir=tmp_path / "out-1")
    with ZipFile(wheel_1) as archive:
        names = set(archive.namelist())
    assert "cleanpkg/__init__.py" in names
    assert "cleanpkg/deleted_module.py" not in names

    # Remove stale artifacts, make the source tree read-only, and verify build succeeds cleanly.
    import shutil

    shutil.rmtree(pkg / "build")
    shutil.rmtree(pkg / "src/cleanpkg.egg-info")
    ro_paths = [
        pkg / "src/cleanpkg/__init__.py",
        pkg / "pyproject.toml",
        pkg / "src/cleanpkg",
        pkg / "src",
        pkg,
    ]
    try:
        for path in ro_paths:
            path.chmod(0o555 if path.is_dir() else 0o444)
        wheel_2 = build_wheel(pkg, output_dir=tmp_path / "out-2")
        assert wheel_2.is_file()
        assert not (pkg / "build").exists()
        assert not list(pkg.rglob("*.egg-info"))
    finally:
        for path in reversed(ro_paths):
            path.chmod(0o755 if path.is_dir() else 0o644)


@pytest.mark.parametrize(
    ("stderr", "stdout", "expected"),
    [
        (
            "setuptools error: bad metadata",
            "ignored stdout",
            "setuptools error: bad metadata",
        ),
        ("", "stdout fallback diagnostic", "stdout fallback diagnostic"),
    ],
)
def test_build_wheel_surfaces_stderr_or_stdout_on_failure(
    local_source: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    stderr: str,
    stdout: str,
    expected: str,
) -> None:
    def _fail(*args: object, **kwargs: object) -> None:
        raise subprocess.CalledProcessError(
            returncode=1, cmd=["uv", "build"], output=stdout, stderr=stderr
        )

    monkeypatch.setattr(subprocess, "run", _fail)
    with pytest.raises(RuntimeError, match=expected) as raised:
        build_wheel(local_source, output_dir=tmp_path / "out")
    assert isinstance(raised.value.__cause__, subprocess.CalledProcessError)


def test_build_wheel_allows_output_dir_inside_source_tree(local_source: Path) -> None:
    wheel = build_wheel(local_source, output_dir=local_source / "wheels")
    assert wheel.is_file()
    assert wheel.parent == (local_source / "wheels").resolve()


def test_scoped_staging_excludes_runs_docs_tests_and_gitignored_files(
    local_source: Path, tmp_path: Path
) -> None:
    (local_source / ".gitignore").write_text("runs/\n*.parquet\nscratch/\n")
    for rel in (
        "runs/big/part0.parquet",
        "docs/index.md",
        "tests/test_a.py",
        ".env",
        "src/probe/temp.parquet",
        "src/probe/scratch/ignored.py",
    ):
        p = local_source / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("ignored")
    (local_source / "LICENSE").write_text("BSD-3-Clause\n")
    (local_source / "README.md").write_text("# Readme\n")
    (local_source / "pyproject.toml").write_text(
        (local_source / "pyproject.toml")
        .read_text()
        .replace('version="0.1.0"', 'version="0.1.0"\nreadme="README.md"')
    )

    staged = tmp_path / "staged"
    _stage_source_tree(local_source, staged)
    staged_rels = {
        p.relative_to(staged).as_posix() for p in staged.rglob("*") if p.is_file()
    }
    assert staged_rels == {
        "pyproject.toml",
        "README.md",
        "LICENSE",
        "src/probe/__init__.py",
    }

    # Stat discovery watches src/probe and LICENSE, but NOT README.md or runs/.
    discovered = discover_package_inputs(local_source)
    discovered_rels = {entry.rel_path for entry in discovered.entries}
    assert discovered_rels == {"LICENSE", "src/probe/__init__.py"}


def test_backend_gitignore_force_include_ignore_vcs_and_fallback_rules(
    tmp_path: Path,
) -> None:
    # 1. Hatchling: gitignored force-include is STILL watched and staged;
    #    include + auto-discovered NOTICE/AUTHORS/COPYING are watched.
    hatch_pkg = tmp_path / "hatch-pkg"
    (hatch_pkg / "src/hpkg").mkdir(parents=True)
    (hatch_pkg / "src/hpkg/__init__.py").write_text("X = 1\n")
    (hatch_pkg / "src/hpkg/ignored.tmp").write_text("drop\n")
    (hatch_pkg / "generated").mkdir()
    (hatch_pkg / "generated/weights.bin").write_bytes(b"bin")
    (hatch_pkg / "extra").mkdir()
    (hatch_pkg / "extra/data.json").write_text("{}\n")
    (hatch_pkg / "NOTICE").write_text("Notice\n")
    (hatch_pkg / "COPYING").write_text("Copy\n")
    (hatch_pkg / "AUTHORS.md").write_text("Author\n")
    (hatch_pkg / ".gitignore").write_text("generated/\n*.tmp\n")
    (hatch_pkg / "pyproject.toml").write_text(
        '[build-system]\nrequires=["hatchling"]\nbuild-backend="hatchling.build"\n'
        '[project]\nname="hpkg"\nversion="0.1.0"\n'
        '[tool.hatch.build.targets.wheel]\npackages=["src/hpkg"]\n'
        'include=["extra/*.json"]\n'
        "[tool.hatch.build.targets.wheel.force-include]\n"
        '"generated/weights.bin"="hpkg/weights.bin"\n'
    )
    rels = {e.rel_path for e in discover_package_inputs(hatch_pkg).entries}
    assert "src/hpkg/__init__.py" in rels
    assert "src/hpkg/ignored.tmp" not in rels
    assert "generated/weights.bin" in rels
    assert "extra/data.json" in rels
    assert {"NOTICE", "COPYING", "AUTHORS.md"} <= rels

    # 2. Hatchling ignore-vcs = true disables .gitignore pruning.
    (hatch_pkg / "pyproject.toml").write_text(
        (hatch_pkg / "pyproject.toml")
        .read_text()
        .replace(
            'packages=["src/hpkg"]\n',
            'packages=["src/hpkg"]\nignore-vcs=true\n',
        )
    )
    rels_no_vcs = {e.rel_path for e in discover_package_inputs(hatch_pkg).entries}
    assert "src/hpkg/ignored.tmp" in rels_no_vcs

    # 3. Setuptools and flit_core declared roots are NOT pruned by .gitignore.
    st_pkg = tmp_path / "st-pkg"
    (st_pkg / "src/stpkg").mkdir(parents=True)
    (st_pkg / "src/stpkg/__init__.py").write_text("X = 1\n")
    (st_pkg / "src/stpkg/generated.py").write_text("Y = 2\n")
    (st_pkg / ".gitignore").write_text("generated.py\n")
    (st_pkg / "pyproject.toml").write_text(
        '[build-system]\nrequires=["setuptools"]\nbuild-backend="setuptools.build_meta"\n'
        '[project]\nname="stpkg"\nversion="0.1.0"\n'
        '[tool.setuptools.packages.find]\nwhere=["src"]\n'
    )
    assert "src/stpkg/generated.py" in {
        e.rel_path for e in discover_package_inputs(st_pkg).entries
    }

    flit_pkg = tmp_path / "flit-pkg"
    (flit_pkg / "flitpkg").mkdir(parents=True)
    (flit_pkg / "flitpkg/__init__.py").write_text("X = 1\n")
    (flit_pkg / "flitpkg/gen.py").write_text("Y = 2\n")
    (flit_pkg / ".gitignore").write_text("gen.py\n")
    (flit_pkg / "pyproject.toml").write_text(
        '[build-system]\nrequires=["flit_core"]\nbuild-backend="flit_core.buildapi"\n'
        '[project]\nname="flitpkg"\nversion="0.1.0"\n'
        '[tool.flit.module]\nname="flitpkg"\n'
    )
    assert "flitpkg/gen.py" in {
        e.rel_path for e in discover_package_inputs(flit_pkg).entries
    }

    # 4. Fallback triggers: MANIFEST.in, setup.py, Hatch hooks, and compiled backend.
    for trigger_name, setup_fn in (
        (
            "manifest-in",
            lambda d: (
                (d / "MANIFEST.in").write_text("include extra.txt\n"),
                (d / "extra.txt").write_text("data\n"),
            ),
        ),
        (
            "setup-py",
            lambda d: (
                (d / "setup.py").write_text("from setuptools import setup; setup()\n"),
                (d / "extra.txt").write_text("data\n"),
            ),
        ),
        (
            "hatch-hooks",
            lambda d: (
                (d / "pyproject.toml").write_text(
                    (d / "pyproject.toml").read_text()
                    + "\n[tool.hatch.build.hooks.custom]\n"
                ),
                (d / "extra.txt").write_text("data\n"),
            ),
        ),
        (
            "compiled-maturin",
            lambda d: (
                (d / "pyproject.toml").write_text(
                    '[build-system]\nrequires=["maturin"]\nbuild-backend="maturin"\n'
                    '[project]\nname="rustpkg"\nversion="0.1.0"\n'
                ),
                (d / "Cargo.toml").write_text('[package]\nname="rustpkg"\n'),
            ),
        ),
    ):
        fb = tmp_path / f"fb-{trigger_name}"
        (fb / "src/pkg").mkdir(parents=True)
        (fb / "src/pkg/__init__.py").write_text("X = 1\n")
        (fb / "runs").mkdir()
        (fb / "runs/big.bin").write_bytes(b"ignore")
        (fb / "docs").mkdir()
        (fb / "docs/readme.md").write_text("ignore")
        (fb / "tests").mkdir()
        (fb / "tests/test_a.py").write_text("ignore")
        (fb / "pyproject.toml").write_text(
            '[build-system]\nrequires=["hatchling"]\nbuild-backend="hatchling.build"\n'
            '[project]\nname="pkg"\nversion="0.1.0"\n'
            '[tool.hatch.build.targets.wheel]\npackages=["src/pkg"]\n'
        )
        setup_fn(fb)
        disc = discover_package_inputs(fb)
        assert disc.used_fallback is True
        disc_rels = {e.rel_path for e in disc.entries}
        assert not any(r.startswith(("runs/", "docs/", "tests/")) for r in disc_rels)
        assert (
            "Cargo.toml" if trigger_name == "compiled-maturin" else "extra.txt"
        ) in disc_rels


def test_comment_and_linter_edits_hit_lookup_and_prepare_without_rebuilding(
    local_source: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def install(
        manifest: Path, name: str, *, skip: tuple[str, ...] = (), **_: object
    ) -> None:
        (manifest.parent / ".pixi/envs" / name).mkdir(parents=True)

    monkeypatch.setattr(native, "native_platform", lambda: "linux-64")
    monkeypatch.setattr(native, "pixi_version", Mock(return_value="0.83.0"))
    monkeypatch.setattr(native, "_validate_manifest", Mock())
    monkeypatch.setattr(native, "install_locked", install)
    monkeypatch.setattr(native, "capture_native_activation", _dynamic_activation)
    monkeypatch.setattr(native, "create_code_layer", Mock())

    decl = Environment.from_pixi(local_source / "pyproject.toml")
    cache_root = tmp_path / "cache"
    target_v1 = prepare_native_environment(decl, cache_root=cache_root)

    # Add comments and non-packaging [tool.ruff] / [tool.pytest] sections.
    manifest = local_source / "pyproject.toml"
    manifest.write_text(
        "# Top-level comment\n"
        + manifest.read_text()
        + '\n[tool.ruff]\nline-length = 100\n[tool.pytest.ini_options]\ntestpaths = ["tests"]\n'
    )
    with (
        patch("subprocess.run", side_effect=AssertionError("unexpected subprocess")),
        patch("subprocess.Popen", side_effect=AssertionError("unexpected subprocess")),
    ):
        assert lookup_native_environment(decl, cache_root=cache_root) == target_v1
        assert prepare_native_environment(decl, cache_root=cache_root) == target_v1

    # Packaging metadata edit invalidates lookup immediately.
    manifest.write_text(
        manifest.read_text().replace('version="0.1.0"', 'version="0.2.0"')
    )
    with pytest.raises(ValueError, match="prepare explicitly"):
        lookup_native_environment(decl, cache_root=cache_root)


def test_wheel_cache_reuses_unchanged_base_and_deduplicates_noop_touch(
    local_source: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    overlay = tmp_path / "overlay"
    (overlay / "ovpkg").mkdir(parents=True)
    (overlay / "ovpkg/__init__.py").write_text("OV = 1\n")
    (overlay / "pyproject.toml").write_text(
        '[build-system]\nrequires=["hatchling"]\nbuild-backend="hatchling.build"\n'
        '[project]\nname="ovpkg"\nversion="0.1.0"\nrequires-python=">=3.12"\n'
        '[tool.hatch.build.targets.wheel]\npackages=["ovpkg"]\n'
    )

    def install(
        manifest: Path, name: str, *, skip: tuple[str, ...] = (), **_: object
    ) -> None:
        (manifest.parent / ".pixi/envs" / name).mkdir(parents=True)

    create_layer = Mock()
    monkeypatch.setattr(native, "native_platform", lambda: "linux-64")
    monkeypatch.setattr(native, "pixi_version", Mock(return_value="0.83.0"))
    monkeypatch.setattr(native, "_validate_manifest", Mock())
    monkeypatch.setattr(native, "install_locked", install)
    monkeypatch.setattr(native, "capture_native_activation", _dynamic_activation)
    monkeypatch.setattr(native, "create_code_layer", create_layer)

    decl = Environment.from_pixi(
        local_source / "pyproject.toml", extra_packages=(overlay,)
    )
    cache_root = tmp_path / "cache"
    built_roots: list[Path] = []
    real_build_wheel = build_wheel

    def spy_build_wheel(root: Path, **kwargs: object) -> Path:
        built_roots.append(root.resolve())
        return real_build_wheel(root, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(
        "artisan.execution.environments.local_packages.build_wheel", spy_build_wheel
    )

    target_1 = prepare_native_environment(decl, cache_root=cache_root)
    assert built_roots == [local_source.resolve(), overlay.resolve()]
    assert create_layer.call_count == 1
    for wheel in target_1.wheels:
        assert (wheel_cache_entry(cache_root, wheel.sha256) / wheel.filename).is_file()

    # Edit only the overlay: base package reuses cache_root/wheels/<sha>, ONLY overlay builds!
    built_roots.clear()
    (overlay / "ovpkg/__init__.py").write_text("OV = 2\n")
    target_2 = prepare_native_environment(decl, cache_root=cache_root)
    assert built_roots == [overlay.resolve()]
    assert target_2.workspace == target_1.workspace
    assert target_2.code != target_1.code
    assert create_layer.call_count == 2

    # Touch overlay file (mtime_ns bump, identical bytes): rebuilds overlay once,
    # produces identical wheel_sha256, reuses target_2 WITHOUT re-running create_code_layer,
    # and refreshes package-stat so subsequent lookup hits!
    built_roots.clear()
    ov_init = overlay / "ovpkg/__init__.py"
    st = ov_init.stat()
    import os as _os

    _os.utime(ov_init, ns=(st.st_atime_ns, st.st_mtime_ns + 2_000_000_000))
    with pytest.raises(ValueError, match="prepare explicitly"):
        lookup_native_environment(decl, cache_root=cache_root)
    target_3 = prepare_native_environment(decl, cache_root=cache_root)
    assert built_roots == [overlay.resolve()]
    assert target_3 == target_2
    assert create_layer.call_count == 2
    assert lookup_native_environment(decl, cache_root=cache_root) == target_2


def test_package_stat_is_root_independent_and_keyed_by_platform_and_python_tag(
    local_source: Path, tmp_path: Path
) -> None:
    cache_root = tmp_path / "cache"
    p_linux = package_stat_path(
        cache_root,
        local_source,
        selected_platform="linux-64",
        python_tag="CPython-3.12-cpython-312",
    )
    p_arm = package_stat_path(
        cache_root,
        local_source,
        selected_platform="linux-aarch64",
        python_tag="CPython-3.12-cpython-312",
    )
    p_py313 = package_stat_path(
        cache_root,
        local_source,
        selected_platform="linux-64",
        python_tag="CPython-3.13-cpython-313",
    )
    assert len({p_linux, p_arm, p_py313}) == 3

    # Build once as root ".", then verify stat record dynamically rejects mismatched locked version.
    decl = Environment.from_pixi(local_source / "pyproject.toml")
    inputs = read_environment_inputs(decl, platform="linux-64")
    built = build_local_packages(
        inputs,
        output_dir=tmp_path / "wheels",
        cache_root=cache_root,
        platform="linux-64",
    )
    stat_file = package_stat_path(
        cache_root, local_source, selected_platform="linux-64"
    )
    record = PackageStatRecord.model_validate_json(stat_file.read_bytes())
    assert record.wheel_sha256 == built.wheels[0].sha256
    assert record.python_tag == current_python_tag()
    assert not hasattr(record, "root")

    # Mutate locked version expectation -> dynamic metadata validation rejects stat hit.
    from dataclasses import replace

    mismatched_inputs = replace(
        inputs,
        packages=(replace(inputs.packages[0], version="9.9.9"),),
    )
    assert not source_matches(
        mismatched_inputs,
        capture_environment_source(inputs, built.sources).source,
        platform="linux-64",
        cache_root=cache_root,
    )


def test_read_only_cache_root_lookup_succeeds(
    local_source: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(native, "native_platform", lambda: "linux-64")
    decl = Environment.from_pixi(local_source / "pyproject.toml")
    inputs = read_environment_inputs(decl, platform="linux-64")
    cache_root = tmp_path / "ro-cache"
    built = build_local_packages(
        inputs,
        output_dir=tmp_path / "wheels",
        cache_root=cache_root,
        platform="linux-64",
    )
    captured = capture_environment_source(inputs, built.sources)
    target = write_prepared_environment(
        cache_root, inputs, captured, wheels=built.wheels, platform="linux-64"
    )
    stat_dir = cache_root / "package-stat"
    stat_files = list(stat_dir.glob("*.json"))
    assert len(stat_files) == 1
    try:
        for f in stat_files:
            f.chmod(0o444)
        stat_dir.chmod(0o555)
        cache_root.chmod(0o555)
        assert lookup_native_environment(decl, cache_root=cache_root) == target
    finally:
        cache_root.chmod(0o755)
        stat_dir.chmod(0o755)
        for f in stat_files:
            f.chmod(0o644)


def test_verify_container_source_requires_cache_root_only_for_local_packages(
    local_source: Path, tmp_path: Path
) -> None:
    decl = Environment.from_pixi(local_source / "pyproject.toml")
    cache_root = tmp_path / "cache"
    inputs = read_environment_inputs(decl, platform="linux-64")
    built = build_local_packages(
        inputs,
        output_dir=tmp_path / "wheels",
        cache_root=cache_root,
        platform="linux-64",
    )
    source_with_pkg = capture_environment_source(inputs, built.sources).source
    with pytest.raises(ValueError, match="requires cache_root"):
        container_source.verify_container_source(
            decl, source_with_pkg, "linux-64", cache_root=None
        )
    container_source.verify_container_source(
        decl, source_with_pkg, "linux-64", cache_root=cache_root
    )

    # Pure third-party environment (packages == ()) works with cache_root=None.
    lock_path = local_source / "pixi.lock"
    lock = json.loads(lock_path.read_text())
    lock["environments"]["default"]["packages"]["linux-64"] = []
    lock["packages"] = []
    lock_path.write_text(json.dumps(lock))
    inputs_empty = read_environment_inputs(decl, platform="linux-64")
    source_empty = capture_environment_source(inputs_empty).source
    container_source.verify_container_source(
        decl, source_empty, "linux-64", cache_root=None
    )


def test_prepare_native_fast_reuse_holds_locks_marks_use_and_ensures_activation(
    local_source: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def install(
        manifest: Path, name: str, *, skip: tuple[str, ...] = (), **_: object
    ) -> None:
        (manifest.parent / ".pixi/envs" / name).mkdir(parents=True)

    monkeypatch.setattr(native, "native_platform", lambda: "linux-64")
    monkeypatch.setattr(native, "pixi_version", Mock(return_value="0.83.0"))
    monkeypatch.setattr(native, "_validate_manifest", Mock())
    monkeypatch.setattr(native, "install_locked", install)
    monkeypatch.setattr(native, "capture_native_activation", _dynamic_activation)
    monkeypatch.setattr(native, "create_code_layer", Mock())

    decl = Environment.from_pixi(local_source / "pyproject.toml")
    cache_root = tmp_path / "cache"
    target = prepare_native_environment(decl, cache_root=cache_root)

    locked_entries: list[Path] = []
    used_entries: list[Path] = []
    activation_calls: list[Path] = []
    real_lock = native.preparation_lock
    real_use = native.use_entry
    real_ensure = native._ensure_native_activation

    from contextlib import contextmanager

    @contextmanager
    def spy_lock(entry: Path):
        locked_entries.append(entry)
        with real_lock(entry) as fd:
            yield fd

    def spy_use(entry: Path) -> None:
        used_entries.append(entry)
        real_use(entry)

    def spy_ensure(dependencies: object, **kwargs: object) -> None:
        activation_calls.append(dependencies.workspace)  # type: ignore[attr-defined]
        real_ensure(dependencies, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(native, "preparation_lock", spy_lock)
    monkeypatch.setattr(native, "use_entry", spy_use)
    monkeypatch.setattr(native, "_ensure_native_activation", spy_ensure)
    monkeypatch.setattr(
        native,
        "build_local_packages",
        lambda *_a, **_kw: pytest.fail("fast reuse should not rebuild packages"),
    )

    reused = prepare_native_environment(decl, cache_root=cache_root)
    assert reused == target
    assert target.code in locked_entries
    assert target.workspace in locked_entries
    assert target.code in used_entries
    assert target.workspace in used_entries
    assert activation_calls == [target.workspace]
