"""Static source selection detects membership drift without rebuilding at lookup."""

from __future__ import annotations

import hashlib
import json
import shutil
from pathlib import Path
from unittest.mock import Mock, patch

import pytest
from fixtures.prepared_layout import write_prepared_environment

from artisan.execution.environments import _wheel_builder, container_source, native
from artisan.execution.environments.local_packages import (
    LocalPackageSelection,
    select_local_package,
    validate_source_profile,
)
from artisan.execution.environments.native import (
    BINDING_FILENAME,
    _target_entry,
    lookup_native_environment,
    prepare_native_environment,
)
from artisan.execution.environments.native_activation import NativeActivation
from artisan.execution.environments.native_target import verify_native_environment
from artisan.execution.environments.source import (
    LocalPackageInput,
    capture_environment_source,
    read_environment_inputs,
)
from artisan.execution.environments.source_membership import source_membership
from artisan.orchestration.runner_api import wheel_builder_digest
from artisan.schemas.execution.prepared_environment import (
    NATIVE_PENDING_FILENAME,
    DerivedWheel,
    PreparedNativeEnvironment,
)
from artisan.schemas.operation_config.environment import Environment


@pytest.fixture
def local_source(tmp_path: Path) -> Path:
    root = tmp_path / "source"
    root.mkdir()
    (root / "pyproject.toml").write_text(
        '[project]\nname="probe"\nversion="0.1.0"\nrequires-python=">=3.12"\n'
        '[build-system]\nrequires=["hatchling==1.31.0"]\nbuild-backend="hatchling.build"\n'
        '[tool.hatch.build.targets.wheel]\npackages=["src/probe"]\n'
        '[tool.pixi.workspace]\nname="probe"\nplatforms=["linux-64"]\n'
    )
    (root / "src/probe").mkdir(parents=True)
    (root / "src/probe/__init__.py").write_text("value = 1\n")
    (root / "src/probe/ignored.txt").write_text("not part of the wheel")
    (root / ".gitignore").write_text("ignored*.txt\n")
    (root / "pixi.lock").write_text(
        json.dumps(
            {
                "version": 7,
                "environments": {
                    "default": {"packages": {"linux-64": [{"pypi": "./"}]}}
                },
                "packages": [
                    {"pypi": "./", "name": "probe", "requires_python": ">=3.12"}
                ],
            }
        )
    )
    return root


@pytest.fixture
def locked() -> LocalPackageInput:
    return LocalPackageInput(
        root=".", name="probe", version=None, requirements=(), requires_python=">=3.12"
    )


@pytest.fixture
def selected(local_source: Path, locked: LocalPackageInput) -> LocalPackageSelection:
    with patch(
        "artisan.execution.environments.local_packages.backend_command",
        return_value={
            "files": [
                {"source": "src/probe/__init__.py", "target": "probe/__init__.py"}
            ],
            "license_files": [],
        },
    ):
        return select_local_package(
            local_source,
            locked,
            builder_python=Path("/unused/python"),
            exclude_root_manifest=True,
        )


@pytest.mark.parametrize(
    ("original", "replacement"),
    [
        ('version="0.1.0"', 'version="0.1.0"\nlicense-files=["licenses/**/*.txt"]'),
        ("hatchling.build", "custom.build"),
        ("hatchling==1.31.0", "hatchling<1.31"),
        ('version="0.1.0"', 'dynamic=["version"]'),
        ('packages=["src/probe"]', 'packages=["."]'),
        ('packages=["src/probe"]', 'packages=["src/probe"]\nsources=["src"]'),
        ('packages=["src/probe"]', 'packages=["src/probe"]\nhooks={custom={}}'),
        ('version="0.1.0"', 'version="0.1.0"\nlicense={file="LICENSE"}'),
    ],
)
def test_local_profile_rejects_unqualified_sources(
    local_source: Path, locked: LocalPackageInput, original: str, replacement: str
) -> None:
    manifest = local_source / "pyproject.toml"
    manifest.write_text(manifest.read_text().replace(original, replacement))
    with pytest.raises(ValueError, match="Unsupported|canonical relative"):
        validate_source_profile(local_source, locked)


def test_local_selection_maps_exact_payload_and_excludes_unselected_contents(
    local_source: Path, selected: LocalPackageSelection
) -> None:
    assert selected.editable_files(local_source) == {
        "probe/__init__.py": local_source / "src/probe/__init__.py"
    }
    assert "src/probe/ignored.txt" not in selected.source.files
    before = selected.source.membership_sha256
    (local_source / "src/probe/ignored.txt").write_text("different excluded bytes")
    assert source_membership(local_source, selected.source.scan_roots) == before
    (local_source / "src/probe/ignored-added.txt").write_text("new excluded filename")
    assert source_membership(local_source, selected.source.scan_roots) != before


def test_local_membership_ignores_python_cache_but_rejects_symlinks(
    local_source: Path, selected: LocalPackageSelection
) -> None:
    cache = local_source / "src/probe/__pycache__"
    cache.mkdir()
    (cache / "generated.pyc").write_bytes(b"generated")
    assert (
        source_membership(local_source, selected.source.scan_roots)
        == selected.source.membership_sha256
    )
    (local_source / "src/probe/linked.py").symlink_to("__init__.py")
    with pytest.raises(ValueError, match="symbolic links"):
        source_membership(local_source, selected.source.scan_roots)


def test_local_membership_detects_ignore_presence_and_type_changes(
    local_source: Path, selected: LocalPackageSelection
) -> None:
    (local_source / ".hgignore").write_text("new metadata")
    assert (
        source_membership(local_source, selected.source.scan_roots)
        != selected.source.membership_sha256
    )
    (local_source / ".hgignore").unlink()
    entry = local_source / "src/probe/ignored.txt"
    entry.unlink()
    entry.mkdir()
    assert (
        source_membership(local_source, selected.source.scan_roots)
        != selected.source.membership_sha256
    )


@pytest.fixture
def prepared_local_target(
    local_source: Path,
    selected: LocalPackageSelection,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> PreparedNativeEnvironment:
    monkeypatch.setattr(
        "artisan.execution.environments.native.native_platform", lambda: "linux-64"
    )
    declaration = Environment.from_pixi(local_source / "pyproject.toml")
    inputs = read_environment_inputs(declaration, platform="linux-64")
    captured = capture_environment_source(inputs, (selected.source,))
    return write_prepared_environment(
        tmp_path / "cache",
        inputs,
        captured,
        wheels=(
            DerivedWheel(
                name="probe",
                version="0.1.0",
                source_root=".",
                source_digest="a" * 64,
                builder_digest=wheel_builder_digest("linux-64"),
                filename="probe.whl",
                sha256=hashlib.sha256(b"synthetic wheel evidence").hexdigest(),
            ),
        ),
    )


def test_lookup_source_package_never_executes_backend_or_installer(
    local_source: Path,
    prepared_local_target: PreparedNativeEnvironment,
    tmp_path: Path,
) -> None:
    target = prepared_local_target
    declaration = Environment.from_pixi(local_source / "pyproject.toml")
    cache_root = tmp_path / "cache"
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


@pytest.mark.parametrize("change", ["backend-bytes", "hatch-version"])
def test_lookup_rejects_changed_builder_without_invalidating_admitted_target(
    local_source: Path,
    prepared_local_target: PreparedNativeEnvironment,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    change: str,
) -> None:
    target = prepared_local_target
    declaration = Environment.from_pixi(local_source / "pyproject.toml")
    cache_root = tmp_path / "cache"
    assert target.code is not None
    record = target.code / BINDING_FILENAME
    completed = record.read_bytes()
    if change == "backend-bytes":
        backend = tmp_path / "changed_backend.py"
        backend.write_text("# changed wheel builder\n")
        monkeypatch.setattr(
            "artisan.execution.environments._wheel_builder.BACKEND_SCRIPT", backend
        )
    else:
        monkeypatch.setattr(
            "artisan.execution.environments._wheel_builder.HATCH_VERSION", "1.31.1"
        )
    assert _target_entry(cache_root, target.source, target.platform) != target.code
    with (
        patch("subprocess.run", side_effect=AssertionError("subprocess")),
        patch("subprocess.Popen", side_effect=AssertionError("subprocess")),
        pytest.raises(ValueError, match="prepare explicitly"),
    ):
        lookup_native_environment(declaration, cache_root=cache_root)
    verify_native_environment(target)
    assert record.read_bytes() == completed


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


def test_explicit_prepare_reuses_local_source_and_dependencies_after_builder_change(
    local_source: Path,
    selected: LocalPackageSelection,
    prepared_local_target: PreparedNativeEnvironment,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    target = prepared_local_target
    declaration = Environment.from_pixi(local_source / "pyproject.toml")
    cache_root = tmp_path / "cache"
    wheel = target.wheels[0]

    def install(
        manifest: Path, name: str, *, skip: tuple[str, ...] = (), **_: object
    ) -> None:
        assert skip == ("probe",)
        (manifest.parent / ".pixi/envs" / name).mkdir(parents=True)

    with (
        patch("artisan.execution.environments.native.pixi_version"),
        patch("artisan.execution.environments.native._validate_manifest"),
        patch(
            "artisan.execution.environments._wheel_builder.prepare_wheel_builder",
            return_value=Mock(),
        ),
        patch.object(native, "native_executable", return_value=Path("/unused/python")),
        patch.object(
            _wheel_builder, "native_executable", return_value=Path("/unused/python")
        ),
        patch(
            "artisan.execution.environments._wheel_builder.select_local_package",
            return_value=selected,
        ),
        patch("artisan.execution.environments._wheel_builder.build_wheels") as build,
        patch(
            "artisan.execution.environments.native.install_locked", side_effect=install
        ) as installer,
        patch("artisan.execution.environments.native.create_code_layer") as layer,
        patch(
            "artisan.execution.environments.native.capture_native_activation",
            side_effect=_dynamic_activation,
        ) as capturer,
    ):
        assert prepare_native_environment(declaration, cache_root=cache_root) == target
        assert prepare_native_environment(declaration, cache_root=cache_root) == target
        build.assert_not_called()
        installer.assert_not_called()
        assert capturer.call_count == 1
        backend = tmp_path / "changed_backend.py"
        backend.write_text("# changed wheel builder\n")
        monkeypatch.setattr(
            "artisan.execution.environments._wheel_builder.BACKEND_SCRIPT", backend
        )
        changed_wheel = wheel.model_copy(
            update={"builder_digest": wheel_builder_digest("linux-64")}
        )
        build.return_value = ((changed_wheel,), (Path("/unused/probe.whl"),))
        changed = prepare_native_environment(declaration, cache_root=cache_root)
        assert changed.code != target.code
        assert changed.workspace == target.workspace
        assert changed.digest != target.digest
        assert changed.source == target.source
        assert prepare_native_environment(declaration, cache_root=cache_root) == changed
        assert build.call_count == layer.call_count == 1
        installer.assert_not_called()
        assert capturer.call_count == 1
    verify_native_environment(target)
    verify_native_environment(changed)


@pytest.mark.parametrize("with_package", [False, True])
def test_native_and_container_preparation_bind_same_source_and_wheels(
    local_source: Path,
    selected: LocalPackageSelection,
    prepared_local_target: PreparedNativeEnvironment,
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

    def build_wheel(
        _python: Path, command: str, root: Path, *, output: Path
    ) -> dict[str, list[str]]:
        assert command == "build"
        assert (root / "src/probe/__init__.py").read_text() == "value = 1\n"
        wheel = output / "probe-0.1.0-py3-none-any.whl"
        wheel.write_bytes(b"wheel from captured source")
        return {"wheels": [str(wheel)]}

    # Builders keep their source and installation in one directory.
    builder_workspace = tmp_path / "builder"
    shutil.copytree(local_source, builder_workspace)
    builder_target = prepared_local_target.model_copy(
        update={
            "workspace": builder_workspace,
            "prefix": builder_workspace / ".pixi/envs/default",
            "code": None,
        }
    )
    builder = Mock(return_value=builder_target)
    select = Mock(return_value=selected)
    pixi = tmp_path / "pixi-executable"
    pixi.write_bytes(b"fixture pixi")
    monkeypatch.setattr(native, "pixi_version", Mock())
    monkeypatch.setattr(_wheel_builder, "prepare_wheel_builder", builder)
    monkeypatch.setattr(_wheel_builder, "select_local_package", select)
    monkeypatch.setattr(native, "native_executable", Mock(return_value=Path("/python")))
    monkeypatch.setattr(
        _wheel_builder, "native_executable", Mock(return_value=Path("/python"))
    )
    monkeypatch.setattr(_wheel_builder, "backend_command", build_wheel)
    monkeypatch.setattr(_wheel_builder, "verify_wheel_metadata", Mock())
    monkeypatch.setattr(native, "_validate_manifest", Mock())
    monkeypatch.setattr(native, "install_locked", install)
    monkeypatch.setattr(native, "capture_native_activation", _dynamic_activation)
    monkeypatch.setattr(native, "create_code_layer", Mock())
    monkeypatch.setattr(container_source, "native_platform", native.native_platform)
    monkeypatch.setattr(container_source, "pixi_version", Mock())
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
    assert container.pixi_sha256 == hashlib.sha256(pixi.read_bytes()).hexdigest()
    if with_package:
        assert container.captured.source == prepared_local_target.source
        assert container.builder == builder_target
        (wheel,) = container.wheels
        (path,) = container.wheel_paths
        assert wheel.name == "probe"
        assert wheel.filename == path.name
        assert wheel.builder_digest == wheel_builder_digest("linux-64")
        assert wheel.sha256 == hashlib.sha256(path.read_bytes()).hexdigest()
        assert builder.call_count == select.call_count == 2
    else:
        assert container.captured.source.packages == container.wheels == ()
        assert container.builder is None
        builder.assert_not_called()
        select.assert_not_called()


def test_membership_detects_new_root_license_without_reading_unrelated_bytes(
    local_source: Path,
    selected: LocalPackageSelection,
) -> None:
    before = selected.source.membership_sha256
    with patch.object(Path, "read_bytes", side_effect=AssertionError("content read")):
        assert source_membership(local_source, selected.source.scan_roots) == before
        # Unrelated root files and directories do NOT change narrowed membership!
        (local_source / "unrelated_scratch.txt").write_text("ignored")
        (local_source / "notes_dir").mkdir()
        assert source_membership(local_source, selected.source.scan_roots) == before
        # Default Hatchling license glob matches LICENSE at root.
        (local_source / "LICENSE").write_text("new license")
        assert source_membership(local_source, selected.source.scan_roots) != before


@pytest.mark.parametrize("ignore_name", [".gitignore", ".hgignore"])
def test_ancestor_ignore_error_reports_root_and_remedies(
    tmp_path: Path, ignore_name: str
) -> None:
    parent = tmp_path / "repo"
    pkg = parent / "experiments" / "nested_exp"
    (pkg / "nested_exp").mkdir(parents=True)
    (parent / ignore_name).write_text("*.cif\n")
    (pkg / "pyproject.toml").write_text(
        '[build-system]\nrequires=["hatchling==1.31.0"]\nbuild-backend="hatchling.build"\n'
        '[project]\nname="nested-exp"\nversion="0.1.0"\nrequires-python=">=3.12"\n'
        '[tool.hatch.build.targets.wheel]\npackages=["nested_exp"]\n'
    )
    (pkg / "nested_exp/__init__.py").write_text("VALUE = 1\n")

    with pytest.raises(ValueError) as membership_err:
        source_membership(pkg, ("nested_exp",))
    message = str(membership_err.value)
    assert ignore_name in message
    assert str(pkg) in message
    assert f"add a local {ignore_name}" in message
    assert ".whl" in message

    locked = LocalPackageInput(
        root=".",
        name="nested-exp",
        version="0.1.0",
        requirements=(),
        requires_python=">=3.12",
    )
    with (
        patch(
            "artisan.execution.environments.local_packages.source_membership",
            return_value="a" * 64,
        ),
        patch(
            "artisan.execution.environments.local_packages.backend_command",
            return_value={
                "files": [
                    {
                        "source": "nested_exp/__init__.py",
                        "target": "nested_exp/__init__.py",
                    }
                ],
                "license_files": [],
            },
        ),
        pytest.raises(ValueError) as select_err,
    ):
        select_local_package(pkg, locked, builder_python=Path("/unused/python"))
    select_message = str(select_err.value)
    assert ignore_name in select_message
    assert str(pkg) in select_message
    assert f"add a local {ignore_name}" in select_message
    assert ".whl" in select_message


def test_real_hatchling_nested_gitignore_matches_isolated_build(
    tmp_path: Path,
) -> None:
    import platform
    import sys
    from zipfile import ZipFile

    from artisan.execution.environments.local_packages import backend_command
    from artisan.execution.environments.native_target import native_executable
    from artisan.execution.environments.pixi import native_platform
    from artisan.orchestration.runners import LocalRunner

    if sys.platform != "linux" or platform.machine() != "x86_64":
        pytest.skip("Real Hatchling builder check requires Linux x86-64")

    builder = _wheel_builder.prepare_wheel_builder(
        LocalRunner().cache_root, native_platform()
    )
    builder_python = native_executable(builder, "python")

    repo = tmp_path / "parent_repo"
    (repo / ".git").mkdir(parents=True)
    (repo / ".gitignore").write_text("*.cif\nparent_ignored.txt\n")
    pkg = repo / "experiments" / "nested_exp"
    (pkg / "nested_exp").mkdir(parents=True)
    (pkg / ".gitignore").write_text("local_ignored.txt\n")
    (pkg / "pyproject.toml").write_text(
        '[build-system]\nrequires=["hatchling==1.31.0"]\nbuild-backend="hatchling.build"\n'
        '[project]\nname="nested-exp"\nversion="0.1.0"\nrequires-python=">=3.12"\n'
        '[tool.hatch.build.targets.wheel]\npackages=["nested_exp"]\n'
    )
    (pkg / "nested_exp/__init__.py").write_text("VALUE = 1\n")
    (pkg / "nested_exp/sample.cif").write_text("data_sample\n")
    (pkg / "nested_exp/parent_ignored.txt").write_text("included\n")
    (pkg / "nested_exp/local_ignored.txt").write_text("ignored\n")

    locked = LocalPackageInput(
        root=".",
        name="nested-exp",
        version="0.1.0",
        requirements=(),
        requires_python=">=3.12",
    )
    selection = select_local_package(pkg, locked, builder_python=builder_python)
    selected_targets = sorted(payload.path for payload in selection.source.payloads)
    assert selected_targets == [
        "nested_exp/__init__.py",
        "nested_exp/parent_ignored.txt",
        "nested_exp/sample.cif",
    ]
    assert ".gitignore" in selection.source.files
    assert "nested_exp/local_ignored.txt" not in selection.source.files

    isolated = tmp_path / "isolated_build"
    for rel in selection.source.files:
        dst = isolated / rel
        dst.parent.mkdir(parents=True, exist_ok=True)
        dst.write_bytes((pkg / rel).read_bytes())

    isolated_select = backend_command(builder_python, "select", isolated)
    assert sorted(item["target"] for item in isolated_select["files"]) == (
        selected_targets
    )
    wheel_out = tmp_path / "wheels"
    wheel_out.mkdir()
    built = backend_command(builder_python, "build", isolated, output=wheel_out)
    (wheel_path,) = built["wheels"]
    with ZipFile(wheel_path) as archive:
        wheel_payloads = sorted(
            name for name in archive.namelist() if ".dist-info/" not in name
        )
    assert wheel_payloads == selected_targets


@pytest.mark.parametrize(
    ("readme_rel", "readme_text"),
    [
        ("README.md", "# Markdown title\n\nSome prose.\n"),
        ("README.rst", "Title\n=====\n\nRestructuredText body.\n"),
        ("docs/README.md", "# Nested docs README\n\nDetails.\n"),
    ],
)
def test_real_hatchling_builds_valid_wheel_from_empty_readme_placeholder(
    tmp_path: Path, readme_rel: str, readme_text: str
) -> None:
    import platform
    import subprocess
    import sys
    import venv
    from email.parser import BytesParser
    from zipfile import ZipFile

    from artisan.execution.environments.native_target import native_executable
    from artisan.execution.environments.pixi import native_platform
    from artisan.execution.environments.source_membership import source_matches
    from artisan.execution.environments.wheels import (
        verify_wheel_installation,
        verify_wheel_metadata,
    )
    from artisan.orchestration.runners import LocalRunner

    if sys.platform != "linux" or platform.machine() != "x86_64":
        pytest.skip("Real Hatchling builder check requires Linux x86-64")

    pkg = tmp_path / "pkg"
    (pkg / "src/demo").mkdir(parents=True)
    (pkg / ".gitignore").write_text("__pycache__/\n")
    (pkg / "src/demo/__init__.py").write_text("VALUE = 42\n")
    readme_file = pkg / readme_rel
    readme_file.parent.mkdir(parents=True, exist_ok=True)
    readme_file.write_text(readme_text)
    (pkg / "pyproject.toml").write_text(
        '[build-system]\nrequires=["hatchling==1.31.0"]\nbuild-backend="hatchling.build"\n'
        f'[project]\nname="demo"\nversion="0.1.0"\nreadme="{readme_rel}"\n'
        'requires-python=">=3.12"\n'
        '[tool.hatch.build.targets.wheel]\npackages=["src/demo"]\n'
        '[tool.pixi.workspace]\nname="demo"\nplatforms=["linux-64"]\n'
    )
    (pkg / "pixi.lock").write_text(
        json.dumps(
            {
                "version": 7,
                "environments": {
                    "default": {"packages": {"linux-64": [{"pypi": "./"}]}}
                },
                "packages": [
                    {"pypi": "./", "name": "demo", "requires_python": ">=3.12"}
                ],
            }
        )
    )

    decl = Environment.from_pixi(pkg / "pyproject.toml")
    platform_name = native_platform()
    inputs = read_environment_inputs(decl, platform=platform_name)
    build_source = _wheel_builder.capture_build_source(
        inputs, cache_root=LocalRunner().cache_root, selected_platform=platform_name
    )
    source = build_source.captured.source
    assert source.packages[0].readme_placeholder == readme_rel
    assert readme_rel not in source.packages[0].files
    assert readme_rel not in {item.path for item in source.files}
    assert source.placeholders == ()

    workspace = tmp_path / "build-workspace"
    build_source.captured.write(workspace)
    assert (workspace / readme_rel).read_bytes() == b""
    wheels, wheel_paths = _wheel_builder.build_wheels(build_source, workspace)
    (wheel_path,) = wheel_paths
    verify_wheel_metadata(wheel_path, inputs.packages[0], source_version="0.1.0")
    with ZipFile(wheel_path) as archive:
        meta_name = next(
            name for name in archive.namelist() if name.endswith(".dist-info/METADATA")
        )
        metadata = BytesParser().parsebytes(archive.read(meta_name))
    assert metadata.get("Description-Content-Type") is None
    assert metadata.get_payload() == ""

    # Install into an isolated venv and confirm verify_wheel_installation passes.
    venv_dir = tmp_path / "venv"
    venv.EnvBuilder(with_pip=False).create(venv_dir)
    venv_python = venv_dir / "bin/python"
    assert build_source.builder is not None
    builder_python = native_executable(build_source.builder, "python")
    subprocess.run(
        [
            str(builder_python),
            "-I",
            "-m",
            "pip",
            "--isolated",
            "--python",
            str(venv_python),
            "install",
            "--no-index",
            "--no-deps",
            "--no-compile",
            str(wheel_path),
        ],
        check=True,
        capture_output=True,
        timeout=60,
    )
    verify_wheel_installation(wheel_paths, interpreter=venv_python)

    # Editing the README leaves EnvironmentSource.digest and built wheel identical.
    readme_file.write_text(readme_text + "\nEdited prose line.\n")
    edited_inputs = read_environment_inputs(decl, platform=platform_name)
    assert source_matches(edited_inputs, source)
    build_source_2 = _wheel_builder.capture_build_source(
        edited_inputs,
        cache_root=LocalRunner().cache_root,
        selected_platform=platform_name,
    )
    assert build_source_2.captured.source == source
    assert build_source_2.captured.source.digest == source.digest
    workspace_2 = tmp_path / "build-workspace-2"
    build_source_2.captured.write(workspace_2)
    wheels_2, _ = _wheel_builder.build_wheels(build_source_2, workspace_2)
    assert wheels_2 == wheels


@pytest.mark.parametrize(
    "packaging_mode",
    ["packages", "force-include", "license-files", "assets"],
)
def test_real_hatchling_packaged_readme_stays_hashed_and_preserves_real_bytes(
    tmp_path: Path, packaging_mode: str
) -> None:
    import platform
    import sys
    from email.parser import BytesParser
    from zipfile import ZipFile

    from artisan.execution.environments.pixi import native_platform
    from artisan.execution.environments.source_membership import source_matches
    from artisan.orchestration.runners import LocalRunner

    if sys.platform != "linux" or platform.machine() != "x86_64":
        pytest.skip("Real Hatchling builder check requires Linux x86-64")

    pkg = tmp_path / f"pkg-{packaging_mode}"
    (pkg / "src/demo").mkdir(parents=True)
    (pkg / ".gitignore").write_text("__pycache__/\n")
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
        '[build-system]\nrequires=["hatchling==1.31.0"]\nbuild-backend="hatchling.build"\n'
        f'[project]\nname="demo"\nversion="0.1.0"\nreadme="{readme_rel}"\n'
        f'{license_line}requires-python=">=3.12"\n'
        '[tool.hatch.build.targets.wheel]\npackages=["src/demo"]\n'
        f"{force_include}"
        '[tool.pixi.workspace]\nname="demo"\nplatforms=["linux-64"]\n'
        f"{assets_block}"
    )
    (pkg / "pixi.lock").write_text(
        json.dumps(
            {
                "version": 7,
                "environments": {
                    "default": {"packages": {"linux-64": [{"pypi": "./"}]}}
                },
                "packages": [
                    {"pypi": "./", "name": "demo", "requires_python": ">=3.12"}
                ],
            }
        )
    )

    decl = Environment.from_pixi(pkg / "pyproject.toml")
    platform_name = native_platform()
    cache_root = LocalRunner().cache_root

    from artisan.schemas.execution.prepared_environment import EnvironmentSource

    def _capture_and_build(tag: str) -> tuple[EnvironmentSource, DerivedWheel, Path]:
        inputs = read_environment_inputs(decl, platform=platform_name)
        build_source = _wheel_builder.capture_build_source(
            inputs, cache_root=cache_root, selected_platform=platform_name
        )
        workspace = tmp_path / f"ws-{packaging_mode}-{tag}"
        build_source.captured.write(workspace)
        wheels, wheel_paths = _wheel_builder.build_wheels(build_source, workspace)
        return build_source.captured.source, wheels[0], wheel_paths[0]

    source_v1, derived_v1, wheel_v1 = _capture_and_build("v1")
    assert source_v1.packages[0].readme_placeholder is None
    assert readme_rel in {item.path for item in source_v1.files}

    with ZipFile(wheel_v1) as archive:
        meta_name = next(
            name for name in archive.namelist() if name.endswith(".dist-info/METADATA")
        )
        metadata = BytesParser().parsebytes(archive.read(meta_name))
        assert "# Packaged README v1" in str(metadata.get_payload())
        if packaging_mode in {"packages", "force-include"}:
            assert archive.read("demo/README.md") == b"# Packaged README v1\n"
        elif packaging_mode == "license-files":
            lic_name = next(
                name
                for name in archive.namelist()
                if name.endswith(".dist-info/licenses/README.md")
            )
            assert archive.read(lic_name) == b"# Packaged README v1\n"

    # Editing the packaged README invalidates lookup and updates captured/built bytes.
    readme_file.write_text("# Packaged README v2\n")
    edited_inputs = read_environment_inputs(decl, platform=platform_name)
    assert not source_matches(edited_inputs, source_v1)
    source_v2, derived_v2, wheel_v2 = _capture_and_build("v2")
    assert source_v2.digest != source_v1.digest
    assert derived_v2.source_digest != derived_v1.source_digest
    assert derived_v2.sha256 != derived_v1.sha256
    assert source_v2.packages[0].readme_placeholder is None
    with ZipFile(wheel_v2) as archive:
        meta_name = next(
            name for name in archive.namelist() if name.endswith(".dist-info/METADATA")
        )
        metadata_v2 = BytesParser().parsebytes(archive.read(meta_name))
        assert "# Packaged README v2" in str(metadata_v2.get_payload())


@pytest.mark.parametrize(
    ("readme_toml", "setup_kind", "match"),
    [
        ('readme = "MISSING.md"', "missing", "non-file source input"),
        ('readme = "readme_dir"', "dir", "non-file source input"),
        ('readme = "README.md"', "symlink", "symbolic links"),
        (
            'readme = {file = "README.md", content-type = "text/markdown"}',
            "file",
            "non-file README metadata",
        ),
        ('readme = "../README.md"', "file", "canonical relative paths"),
        ('readme = "/abs/README.md"', "file", "canonical relative paths"),
        ('readme = ".pixi/README.md"', "file", "canonical relative paths"),
        ('readme = "README*.md"', "file", "canonical relative paths"),
    ],
)
def test_select_local_package_rejects_invalid_missing_or_symlinked_readme(
    local_source: Path,
    locked: LocalPackageInput,
    readme_toml: str,
    setup_kind: str,
    match: str,
) -> None:
    manifest = local_source / "pyproject.toml"
    manifest.write_text(
        manifest.read_text().replace(
            'version="0.1.0"', f'version="0.1.0"\n{readme_toml}'
        )
    )
    if setup_kind == "dir":
        (local_source / "readme_dir").mkdir()
    elif setup_kind == "symlink":
        target = local_source / "real_readme.md"
        target.write_text("# Real\n")
        (local_source / "README.md").symlink_to(target)
    elif setup_kind == "file":
        (local_source / "README.md").write_text("# Real\n")

    with (
        patch(
            "artisan.execution.environments.local_packages.backend_command",
            return_value={
                "files": [
                    {"source": "src/probe/__init__.py", "target": "probe/__init__.py"}
                ],
                "license_files": [],
            },
        ),
        pytest.raises(ValueError, match=match),
    ):
        select_local_package(
            local_source,
            locked,
            builder_python=Path("/unused/python"),
            exclude_root_manifest=True,
        )


def test_subdir_local_package_readme_omitted_and_dependency_key_unchanged(
    tmp_path: Path,
) -> None:
    from artisan.execution.environments.native import (
        _dependency_key,
        _select_dependency_inputs,
    )
    from artisan.execution.environments.source_membership import source_matches

    root = tmp_path / "workspace"
    sub = root / "packages/sub"
    (sub / "subpkg").mkdir(parents=True)
    (sub / ".gitignore").write_text("__pycache__/\n")
    (sub / "subpkg/__init__.py").write_text("X = 1\n")
    (sub / "README.md").write_text("# Subpackage v1\n")
    (sub / "pyproject.toml").write_text(
        '[build-system]\nrequires=["hatchling==1.31.0"]\nbuild-backend="hatchling.build"\n'
        '[project]\nname="sub"\nversion="0.1.0"\nreadme="README.md"\n'
        'requires-python=">=3.12"\n'
        '[tool.hatch.build.targets.wheel]\npackages=["subpkg"]\n'
    )
    (root / "pixi.toml").write_text(
        '[workspace]\nname="monorepo"\nplatforms=["linux-64"]\n'
    )
    (root / "pixi.lock").write_text(
        json.dumps(
            {
                "version": 7,
                "environments": {
                    "default": {"packages": {"linux-64": [{"pypi": "./packages/sub"}]}}
                },
                "packages": [
                    {
                        "pypi": "./packages/sub",
                        "name": "sub",
                        "requires_python": ">=3.12",
                    }
                ],
            }
        )
    )
    decl = Environment.from_pixi(root / "pixi.toml")
    inputs_v1 = read_environment_inputs(decl, platform="linux-64")
    with patch(
        "artisan.execution.environments.local_packages.backend_command",
        return_value={
            "files": [{"source": "subpkg/__init__.py", "target": "subpkg/__init__.py"}],
            "license_files": [],
        },
    ):
        selection = select_local_package(
            sub,
            inputs_v1.packages[0],
            builder_python=Path("/unused/python"),
            exclude_root_manifest=False,
        )
    captured_v1 = capture_environment_source(inputs_v1, (selection.source,))
    assert selection.source.readme_placeholder == "README.md"
    assert captured_v1.source.readme_placeholders == ("packages/sub/README.md",)
    assert captured_v1.source.placeholders == ()
    assert "packages/sub/README.md" not in {
        item.path for item in captured_v1.source.files
    }
    dep_sel_v1 = _select_dependency_inputs(inputs_v1, captured_v1.source)
    dep_key_v1 = _dependency_key(captured_v1.source, dep_sel_v1, "linux-64")
    assert dep_sel_v1.placeholders == ()
    assert "packages/sub/README.md" not in dep_sel_v1.paths

    # Edit subdir README: source_matches hits and dependency key stays identical.
    (sub / "README.md").write_text("# Subpackage v2 with more notes\n")
    inputs_v2 = read_environment_inputs(decl, platform="linux-64")
    assert source_matches(inputs_v2, captured_v1.source)
    captured_v2 = capture_environment_source(inputs_v2, (selection.source,))
    assert captured_v2.source == captured_v1.source
    assert captured_v2.source.digest == captured_v1.source.digest
    dep_sel_v2 = _select_dependency_inputs(inputs_v2, captured_v2.source)
    assert _dependency_key(captured_v2.source, dep_sel_v2, "linux-64") == dep_key_v1
