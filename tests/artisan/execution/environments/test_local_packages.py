"""Static source selection detects membership drift without rebuilding at lookup."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path
from unittest.mock import Mock, patch

import pytest

from artisan.execution.environments import _wheel_builder, container_source, native
from artisan.execution.environments.local_packages import (
    LocalPackageSelection,
    select_local_package,
    validate_source_profile,
)
from artisan.execution.environments.native import (
    BINDING_FILENAME,
    _workspace,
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
    cache_root = tmp_path / "cache"
    workspace = _workspace(cache_root, captured.source, "linux-64")
    captured.write(workspace)
    prefix = workspace / ".pixi/envs/default"
    (prefix / "bin").mkdir(parents=True)
    (prefix / "bin/tool").write_text("qualified payload")
    wheel_content = b"synthetic derived wheel evidence"
    wheel_directory = workspace / ".artisan-wheels"
    wheel_directory.mkdir()
    (wheel_directory / "probe.whl").write_bytes(wheel_content)
    target = PreparedNativeEnvironment(
        source=captured.source,
        platform="linux-64",
        workspace=workspace,
        prefix=prefix,
        wheels=(
            DerivedWheel(
                name="probe",
                version="0.1.0",
                source_root=".",
                source_digest="a" * 64,
                builder_digest=wheel_builder_digest("linux-64"),
                filename="probe.whl",
                sha256=hashlib.sha256(wheel_content).hexdigest(),
            ),
        ),
    )
    (workspace / BINDING_FILENAME).write_text(target.model_dump_json())
    return target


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
    record = target.workspace / BINDING_FILENAME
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
    assert _workspace(cache_root, target.source, target.platform) != target.workspace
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
        target_digest=target.digest,
        workspace=target.workspace,
        prefix=target.prefix,
        pixi_version=target.pixi_version,
    )


def test_explicit_prepare_reuses_local_source_then_prepares_changed_builder(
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

    def install(manifest: Path, name: str, *, skip: tuple[str, ...] = ()) -> None:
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
        patch(
            "artisan.execution.environments.native._install_wheels"
        ) as wheel_installer,
        patch("artisan.execution.environments.native.verify_wheel_installation"),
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
        assert changed.workspace != target.workspace
        assert changed.digest != target.digest
        assert changed.source == target.source
        assert prepare_native_environment(declaration, cache_root=cache_root) == changed
        assert (
            build.call_count == installer.call_count == wheel_installer.call_count == 1
        )
        assert capturer.call_count == 2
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

    def install(manifest: Path, name: str, *, skip: tuple[str, ...] = ()) -> None:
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

    builder = Mock(return_value=prepared_local_target)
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
    monkeypatch.setattr(native, "_install_wheels", Mock())
    monkeypatch.setattr(native, "verify_wheel_installation", Mock())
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
        assert container.builder == prepared_local_target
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
